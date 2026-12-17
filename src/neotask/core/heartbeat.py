"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: heartbeat.py
@Description: 节点心跳管理
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/15
"""

import asyncio
import json
import os
import socket
import time
from typing import (
    TYPE_CHECKING,
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Set,
)

from neotask.utils import redis_compat

if TYPE_CHECKING:
    import redis.asyncio as redis
    from redis.asyncio import ConnectionPool


try:
    import redis.asyncio as redis
    from redis.asyncio import ConnectionPool

    HAS_REDIS = True
except ImportError:  # pragma: no cover
    redis = None  # type: ignore[assignment]
    ConnectionPool = None  # type: ignore[assignment]
    HAS_REDIS = False

from neotask.common.constants import (
    REDIS_KEY_PREFIX,
    RequeueSource,
    SystemPriority,
)
from neotask.common.logger import debug, warning
from neotask.models.config import HeartbeatConfig
from neotask.models.task import Task, TaskStatus
from neotask.queue.queue_scheduler import QueueScheduler
from neotask.storage.base import TaskRepository
from neotask.utils.async_utils import run_uninterruptibly


class HeartbeatManager:
    """节点心跳管理器

    负责：
    - 定期上报本节点心跳
    - 检测其他节点心跳
    - 发现并回收僵尸节点任务

    与 NodeManager 共用同一份节点注册表（``neotask:node:*`` / ``neotask:nodes``），
    因此两个组件互相可见，不会各自维护一套节点视图。
    """

    # 与 NodeManager 保持一致的键布局
    NODE_KEY_PREFIX = f"{REDIS_KEY_PREFIX}node:"
    NODES_SET_KEY = f"{REDIS_KEY_PREFIX}nodes"

    STATUS_ACTIVE = "active"
    STATUS_DRAINING = "draining"
    STATUS_STOPPED = "stopped"
    STATUS_RECLAIMED = "reclaimed"

    #: 心跳摘要生成上限（秒）；超时只跳过本次摘要，不影响心跳
    SUMMARY_TIMEOUT = 1.0

    def __init__(
            self,
            node_id: str,
            redis_url: str,  # 直接接收 Redis URL
            task_repo: TaskRepository,
            config: Optional[HeartbeatConfig] = None,
            queue_scheduler: Optional[QueueScheduler] = None,
            summary_provider: Optional[
                Callable[[], Awaitable[Mapping[str, Any]]]
            ] = None,
    ):
        self._node_id = node_id
        self._redis_url = redis_url
        self._task_repo = task_repo
        self._config = config or HeartbeatConfig()
        self._queue_scheduler = queue_scheduler
        self._summary_provider = summary_provider

        self._running = False
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._monitor_task: Optional[asyncio.Task] = None
        self._client: Optional[Any] = None
        self._lifecycle_lock: Optional[asyncio.Lock] = None

        # 统计
        self._reclaimed_nodes: Set[str] = set()
        self._total_reclaimed_tasks = 0

    async def _get_client(self) -> Any:
        """获取 Redis 客户端（loop 安全，命令在专用事件循环执行）"""
        if not HAS_REDIS:
            raise RuntimeError("redis not installed. Run: pip install neotask[redis]")
        if self._client is None:
            self._client = redis_compat.create_client(self._redis_url, decode_responses=True)
        return self._client

    def _node_key(self, node_id: str) -> str:
        """节点注册信息的键名"""
        return f"{self.NODE_KEY_PREFIX}{node_id}"

    def _get_lifecycle_lock(self) -> asyncio.Lock:
        if self._lifecycle_lock is None:
            self._lifecycle_lock = asyncio.Lock()
        return self._lifecycle_lock

    async def start(self) -> None:
        """启动心跳管理器"""
        async with self._get_lifecycle_lock():
            if self._running:
                return

            self._running = True
            try:
                await self._get_client()  # 确保客户端初始化
                await self._register_node()
            except BaseException:
                self._running = False
                raise

            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
            self._monitor_task = asyncio.create_task(self._monitor_loop())

    async def stop(self) -> None:
        """停止心跳管理器"""
        async with self._get_lifecycle_lock():
            if (
                not self._running
                and self._heartbeat_task is None
                and self._monitor_task is None
                and self._client is None
            ):
                return

            self._running = False

            if self._heartbeat_task:
                self._heartbeat_task.cancel()
            if self._monitor_task:
                self._monitor_task.cancel()
            tasks = [
                task
                for task in (self._heartbeat_task, self._monitor_task)
                if task is not None
            ]
            if tasks:
                await run_uninterruptibly(
                    asyncio.gather(*tasks, return_exceptions=True)
                )
            self._heartbeat_task = None
            self._monitor_task = None

            await self._unregister_node()

            if self._client:
                await self._client.close()
                self._client = None

    async def _register_node(self) -> None:
        """注册节点"""
        client = await self._get_client()
        key = self._node_key(self._node_id)
        await client.hset(key, "node_id", self._node_id)
        await client.hset(key, "hostname", socket.gethostname())
        await client.hset(key, "pid", str(os.getpid()))
        await client.hset(key, "status", self.STATUS_ACTIVE)
        await client.hset(key, "started_at", str(time.time()))
        await client.hset(key, "last_heartbeat", str(time.time()))
        await client.expire(key, int(self._config.timeout * 2))

        # 加入节点集合
        await client.sadd(self.NODES_SET_KEY, self._node_id)

    async def mark_draining(self) -> None:
        """标记节点正在排空；心跳继续刷新，同伴不会判定为死亡。"""
        if not self._client:
            return
        key = self._node_key(self._node_id)
        await self._client.hset(key, "status", self.STATUS_DRAINING)
        await self._client.hset(key, "last_heartbeat", str(time.time()))

    async def _unregister_node(self) -> None:
        """注销节点"""
        if not self._client:
            return
        key = self._node_key(self._node_id)
        await self._client.hset(key, "status", self.STATUS_STOPPED)
        await self._client.expire(key, 60)

        # 从节点集合移除
        await self._client.srem(self.NODES_SET_KEY, self._node_id)

    async def _heartbeat_loop(self) -> None:
        """心跳上报循环"""
        while self._running:
            try:
                if self._client:
                    key = self._node_key(self._node_id)
                    await self._client.hset(key, "last_heartbeat", str(time.time()))
                    await self._client.expire(key, int(self._config.timeout * 2))
                    await self._write_summary()
                await asyncio.sleep(self._config.interval)
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(1)

    async def _write_summary(self) -> None:
        """写入进程摘要；失败只跳过本次摘要，不影响心跳。"""
        if self._client is None or self._summary_provider is None:
            return
        try:
            summary = await asyncio.wait_for(
                self._summary_provider(),
                timeout=self.SUMMARY_TIMEOUT,
            )
            payload = json.dumps(
                dict(summary), ensure_ascii=False, default=str
            )
            key = self._node_key(self._node_id)
            await self._client.hset(key, "summary", payload)
            await self._client.hset(
                key, "summary_updated_at", str(time.time())
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            debug(f"Failed to update heartbeat summary: {exc}")

    async def _monitor_loop(self) -> None:
        """节点监控循环"""
        while self._running:
            try:
                await asyncio.sleep(self._config.cleanup_interval)
                await self._check_and_reclaim_dead_nodes()
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(5)

    async def _check_and_reclaim_dead_nodes(self) -> None:
        """检查并回收死节点的任务"""
        if not self._client:
            return

        # 获取所有活跃节点
        node_ids = await self._client.smembers(self.NODES_SET_KEY)
        now = time.time()

        for node_id in node_ids:
            if node_id == self._node_id:
                continue

            key = self._node_key(node_id)
            data = await self._client.hgetall(key)

            if not data:
                continue

            last_heartbeat = float(data.get("last_heartbeat", 0) or 0)
            status = data.get("status", "")

            # 判断节点是否死亡
            is_dead = (
                    status != self.STATUS_STOPPED and
                    (now - last_heartbeat) > self._config.timeout
            )

            if is_dead and node_id not in self._reclaimed_nodes:
                # 回收该节点的任务
                await self._reclaim_node_tasks(node_id)
                self._reclaimed_nodes.add(node_id)

    async def _reclaim_node_tasks(self, node_id: str) -> None:
        """回收节点任务

        任务状态经由 TaskRepository 读写，不直接操作 Redis 键，
        因此对 memory / sqlite / redis 三种后端都成立。
        """
        if not self._client:
            return

        # 获取该节点正在执行的任务
        try:
            running_tasks = await self._task_repo.list_by_status(
                TaskStatus.RUNNING,
                limit=self._config.max_reclaim_per_cycle
            )
        except Exception as e:
            warning(f"Failed to list running tasks for reclaim: {e}")
            return

        reclaimed_count = 0

        for task in running_tasks:
            if reclaimed_count >= self._config.max_reclaim_per_cycle:
                break

            # 只回收属于该死亡节点的任务
            if task.node_id != node_id:
                continue

            if await self._reclaim_single_task(task):
                reclaimed_count += 1

        self._total_reclaimed_tasks += reclaimed_count

        # 标记节点为已回收
        await self._client.hset(self._node_key(node_id), "status", self.STATUS_RECLAIMED)

    async def _reclaim_single_task(self, task: Task) -> bool:
        """回收单个任务"""
        queue_scheduler = self._queue_scheduler
        if queue_scheduler is None:
            warning(
                f"Cannot reclaim task {task.task_id}: "
                "no queue scheduler configured"
            )
            return False

        async def _transition_and_requeue() -> bool:
            dead_node_id = task.node_id
            original_started_at = task.started_at
            original_error = task.error
            task.status = TaskStatus.PENDING
            task.node_id = ""
            task.started_at = None
            task.error = f"Reclaimed from dead node {dead_node_id}"
            if not await self._task_repo.save_fields_if_status(
                    task,
                    ("status", "node_id", "started_at", "error"),
                    TaskStatus.RUNNING,
            ):
                return False

            try:
                queued = await queue_scheduler.push_internal(
                    task.task_id,
                    SystemPriority.RECOVERY,
                    source=RequeueSource.RECOVERY,
                )
            except BaseException:
                task.status = TaskStatus.RUNNING
                task.node_id = dead_node_id
                task.started_at = original_started_at
                task.error = original_error
                try:
                    await self._task_repo.save_fields_if_status(
                        task,
                        ("status", "node_id", "started_at", "error"),
                        TaskStatus.PENDING,
                    )
                except Exception as rollback_error:
                    warning(
                        f"Failed to restore task {task.task_id} after requeue "
                        f"error: {rollback_error}"
                    )
                raise
            if not queued:
                warning(
                    f"Reclaimed task {task.task_id} could not be requeued "
                    "(queue full or disabled), marking as FAILED"
                )
                task.status = TaskStatus.FAILED
                task.error = "Reclaimed from dead node but requeue failed (queue full/disabled)"
                if not await self._task_repo.save_fields_if_status(
                        task,
                        ("status", "error"),
                        TaskStatus.PENDING,
                ):
                    return False
                return False

            debug(f"Reclaimed task {task.task_id} from dead node {dead_node_id}")
            return True

        try:
            return await run_uninterruptibly(_transition_and_requeue())
        except Exception as e:
            warning(f"Failed to reclaim task {task.task_id}: {e}")
            return False

    async def get_active_nodes(self) -> List[str]:
        """获取活跃节点列表"""
        if not self._client:
            return []
        node_ids = await self._client.smembers(self.NODES_SET_KEY)
        active_nodes = []

        for node_id in node_ids:
            if await self.is_node_alive(node_id):
                active_nodes.append(node_id)

        return active_nodes

    async def is_node_alive(self, node_id: str) -> bool:
        """检查节点是否存活"""
        if not self._client:
            return False
        key = self._node_key(node_id)
        data = await self._client.hgetall(key)

        if not data:
            return False

        last_heartbeat = float(data.get("last_heartbeat", 0) or 0)
        status = data.get("status", "")

        is_alive = (
                status in (self.STATUS_ACTIVE, self.STATUS_DRAINING) and
                (time.time() - last_heartbeat) < self._config.timeout
        )

        return is_alive

    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        return {
            "node_id": self._node_id,
            "is_running": self._running,
            "reclaimed_nodes": list(self._reclaimed_nodes),
            "total_reclaimed_tasks": self._total_reclaimed_tasks,
            "config": {
                "interval": self._config.interval,
                "timeout": self._config.timeout,
                "cleanup_interval": self._config.cleanup_interval
            }
        }
