"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: periodic.py
@Description: 周期任务管理器 - 管理周期任务的完整生命周期
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/21
"""

import asyncio
import threading
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Optional, Dict, List, Any, Union

from neotask.common.exceptions import TaskAlreadyExistsError
from neotask.common.logger import debug, warning
from neotask.models.schedule import PeriodicTaskDefinition, PeriodicTaskInstance, PeriodicTaskStatus, MissedExecutionPolicy, PeriodicExecutionRecord
from neotask.models.task import TaskPriority
from neotask.scheduler.cron_parser import CronParser


class PeriodicTaskManager:
    """周期任务管理器

    负责周期任务的完整生命周期管理：
    - 创建/更新/删除周期任务
    - 暂停/恢复/停止
    - 执行调度
    - 执行历史记录
    - 状态监控

    设计模式：Manager Pattern - 统一管理周期任务

    使用示例：
        >>> manager = PeriodicTaskManager(task_pool)
        >>> await manager.start()
        >>>
        >>> # 创建固定间隔任务
        >>> task_id = await manager.create_interval(
        ...     name="heartbeat",
        ...     interval_seconds=300,
        ...     task_data={"action": "ping"}
        ... )
        >>>
        >>> # 创建Cron任务
        >>> task_id = await manager.create_cron(
        ...     name="daily_report",
        ...     cron_expr="0 9 * * *",
        ...     task_data={"action": "report"}
        ... )
        >>>
        >>> # 暂停/恢复
        >>> await manager.pause(task_id)
        >>> await manager.resume(task_id)
        >>>
        >>> # 获取统计
        >>> stats = await manager.get_stats()
    """

    # CATCH_UP 单轮最多补跑次数，防止长时间停机后一次性灌入过多任务造成雪崩
    MAX_CATCH_UP = 5

    def __init__(self, task_pool, storage=None):
        """初始化周期任务管理器

        Args:
            task_pool: TaskPool实例，用于执行任务
            storage: 持久化存储（可选）
        """
        self._task_pool = task_pool
        self._storage = storage

        # 周期任务存储
        self._tasks: Dict[str, PeriodicTaskInstance] = {}
        self._scheduler_task: Optional[asyncio.Task] = None
        self._running = False
        # 周期任务表可能被调度循环所在线程与调用方线程同时访问，
        # 使用线程锁保证跨事件循环安全；锁内不做 await。
        self._lock = threading.Lock()
        self._persistence_locks_guard = threading.Lock()
        self._persistence_locks: Dict[str, List[Any]] = {}

        # 扫描间隔（秒）
        self._scan_interval = 1.0

        # 统计信息
        self._stats = {
            "total_tasks": 0,
            "active_tasks": 0,
            "paused_tasks": 0,
            "total_executions": 0,
            # 本实例遇到「slot 已被其它实例认领」的次数（去重生效的直接证据）
            "claimed_elsewhere": 0,
            "last_conflict_at": None,
            "last_scan": Optional[str]
        }

    async def start(self) -> None:
        """启动周期任务管理器"""
        if self._running:
            return

        self._running = True

        # 从存储加载周期任务
        await self._load_tasks()

        # 启动调度循环
        self._scheduler_task = asyncio.create_task(self._scheduler_loop())

    async def stop(self, graceful: bool = True) -> None:
        """停止周期任务管理器

        Args:
            graceful: 是否优雅停止（等待当前执行完成）
        """
        self._running = False

        if self._scheduler_task:
            self._scheduler_task.cancel()
            try:
                await self._scheduler_task
            except asyncio.CancelledError:
                pass

        # 保存任务状态
        if graceful:
            await self._save_tasks()

        # 释放周期任务专属存储连接（由 TaskScheduler 在 enable_persistence 时注入）
        if self._storage is not None and hasattr(self._storage, "close"):
            try:
                await self._storage.close()
            except Exception as e:
                debug(f"Failed to close periodic store: {e}")

    # ========== 任务创建 API ==========

    async def create_interval(
            self,
            interval_seconds: float,
            task_data: Dict[str, Any],
            name: str = "",
            description: str = "",
            priority: int = 2,
            max_runs: Optional[int] = None,
            start_at: Optional[datetime] = None,
            end_at: Optional[datetime] = None,
            retry_count: int = 3,
            timeout: Optional[float] = None,
            tags: List[str] = None,
            task_id: Optional[str] = None,
            missed_policy: Optional[Union[MissedExecutionPolicy, str]] = None,
            run_immediately: bool = True,
            group: Optional[str] = None,
    ) -> str:
        """创建固定间隔周期任务

        Args:
            interval_seconds: 执行间隔（秒）
            task_data: 任务数据
            name: 任务名称
            description: 任务描述
            priority: 优先级
            max_runs: 最大执行次数
            start_at: 开始时间
            end_at: 结束时间
            retry_count: 重试次数
            timeout: 单次执行超时
            tags: 标签
            task_id: 任务ID（可选）
            missed_policy: 错过执行策略，默认 SKIP
            run_immediately: 是否立即执行第一次（start_at 为未来时间时以 start_at 为准）
            group: 业务分组，每次执行重新准入

        Returns:
            周期任务ID
        """
        if interval_seconds is None or interval_seconds <= 0:
            # 0/负间隔会让 next_run 永远到期，扫描循环退化为热点循环
            raise ValueError("interval_seconds must be greater than 0")
        priority = TaskPriority.coerce(priority).value

        task_id = task_id or self._generate_task_id()

        definition = PeriodicTaskDefinition(
            task_id=task_id,
            name=name or task_id,
            description=description,
            interval_seconds=interval_seconds,
            priority=priority,
            task_data=task_data,
            max_runs=max_runs,
            start_at=start_at,
            end_at=end_at,
            retry_count=retry_count,
            timeout=timeout,
            tags=tags or [],
            ttl=timeout or 3600,
            missed_policy=self._coerce_policy(missed_policy),
            group=group,
        )

        # 计算下次执行时间
        next_run = self._calculate_next_run(definition, immediately=run_immediately)

        instance = PeriodicTaskInstance(
            task_id=task_id,
            definition=definition,
            next_run=next_run
        )

        with self._lock:
            self._tasks[task_id] = instance
            self._update_stats()

        # 持久化
        await self._save_task(instance)

        return task_id

    async def create_cron(
            self,
            cron_expr: str,
            task_data: Dict[str, Any],
            name: str = "",
            description: str = "",
            priority: int = 2,
            max_runs: Optional[int] = None,
            start_at: Optional[datetime] = None,
            end_at: Optional[datetime] = None,
            retry_count: int = 3,
            timeout: Optional[float] = None,
            tags: List[str] = None,
            task_id: Optional[str] = None,
            missed_policy: Optional[Union[MissedExecutionPolicy, str]] = None,
            run_immediately: bool = False,
            group: Optional[str] = None,
    ) -> str:
        """创建Cron周期任务

        Args:
            cron_expr: Cron表达式
            task_data: 任务数据
            name: 任务名称
            description: 任务描述
            priority: 优先级
            max_runs: 最大执行次数
            start_at: 开始时间
            end_at: 结束时间
            retry_count: 重试次数
            timeout: 单次执行超时
            tags: 标签
            task_id: 任务ID（可选）
            missed_policy: 错过执行策略，默认 SKIP
            run_immediately: 是否立即执行第一次（默认按 Cron 的下一个匹配时刻）
            group: 业务分组，每次执行重新准入

        Returns:
            周期任务ID
        """
        priority = TaskPriority.coerce(priority).value
        task_id = task_id or self._generate_task_id()

        # 解析Cron表达式
        cron_obj = CronParser.parse(cron_expr)

        definition = PeriodicTaskDefinition(
            task_id=task_id,
            name=name or task_id,
            description=description,
            cron_expr=cron_expr,
            cron_obj=cron_obj,
            priority=priority,
            task_data=task_data,
            max_runs=max_runs,
            start_at=start_at,
            end_at=end_at,
            retry_count=retry_count,
            timeout=timeout,
            tags=tags or [],
            ttl=timeout or 3600,
            missed_policy=self._coerce_policy(missed_policy),
            group=group,
        )

        # 计算下次执行时间
        next_run = self._calculate_next_run(definition, immediately=run_immediately)

        instance = PeriodicTaskInstance(
            task_id=task_id,
            definition=definition,
            next_run=next_run
        )

        with self._lock:
            self._tasks[task_id] = instance
            self._update_stats()

        # 持久化
        await self._save_task(instance)

        return task_id

    # ========== 任务管理 API ==========

    async def update_task(
            self,
            task_id: str,
            **kwargs
    ) -> bool:
        """更新周期任务配置

        Args:
            task_id: 任务ID
            **kwargs: 要更新的字段

        Returns:
            是否成功
        """
        with self._lock:
            if task_id not in self._tasks:
                return False

            instance = self._tasks[task_id]
            definition = instance.definition

            if "interval_seconds" in kwargs:
                interval_seconds = kwargs["interval_seconds"]
                if interval_seconds is None or interval_seconds <= 0:
                    raise ValueError("interval_seconds must be greater than 0")

            # 更新定义字段
            for key, value in kwargs.items():
                if hasattr(definition, key):
                    setattr(definition, key, value)

            # 特殊处理：更新Cron表达式时重新解析
            if "cron_expr" in kwargs:
                definition.cron_obj = CronParser.parse(definition.cron_expr)

            # 重新计算下次执行时间
            instance.next_run = self._calculate_next_run(definition)
            instance.updated_at = datetime.now()
            instance.version += 1

        # 持久化（IO 在锁外执行，避免阻塞其他线程/事件循环）
        await self._save_task(instance)

        return True

    async def delete_task(self, task_id: str) -> bool:
        """删除周期任务

        Args:
            task_id: 任务ID

        Returns:
            是否成功
        """
        with self._lock:
            instance = self._tasks.get(task_id)
            if instance is None:
                return False

        async with self._persistence_guard(task_id):
            with self._lock:
                if self._tasks.get(task_id) is not instance:
                    return False
                instance.status = PeriodicTaskStatus.STOPPED
                del self._tasks[task_id]
                self._update_stats()

            # 持久化删除
            await self._delete_task(task_id)

        return True

    async def pause(self, task_id: str) -> bool:
        """暂停周期任务

        Args:
            task_id: 任务ID

        Returns:
            是否成功
        """
        with self._lock:
            if task_id not in self._tasks:
                return False

            instance = self._tasks[task_id]
            if instance.status != PeriodicTaskStatus.ACTIVE:
                return False

            instance.status = PeriodicTaskStatus.PAUSED
            instance.paused_at = datetime.now()
            instance.updated_at = datetime.now()
            self._update_stats()

        # 持久化在锁外执行
        await self._save_task(instance)
        return True

    async def resume(self, task_id: str) -> bool:
        """恢复周期任务

        Args:
            task_id: 任务ID

        Returns:
            是否成功
        """
        with self._lock:
            if task_id not in self._tasks:
                return False

            instance = self._tasks[task_id]
            if instance.status != PeriodicTaskStatus.PAUSED:
                return False

            instance.status = PeriodicTaskStatus.ACTIVE
            instance.paused_at = None
            instance.updated_at = datetime.now()
            # 重新计算下次执行时间
            instance.next_run = self._calculate_next_run(instance.definition)
            self._update_stats()

        # 持久化在锁外执行
        await self._save_task(instance)
        return True

    async def get_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """获取周期任务信息

        Args:
            task_id: 任务ID

        Returns:
            任务信息字典
        """
        with self._lock:
            instance = self._tasks.get(task_id)
            if not instance:
                return None
            return self._instance_to_dict(instance)

    async def get_task_instance(self, task_id: str) -> Optional[PeriodicTaskInstance]:
        """获取周期任务实例

        Args:
            task_id: 任务ID

        Returns:
            周期任务实例，不存在则返回None
        """
        with self._lock:
            return self._tasks.get(task_id)

    async def list_tasks(
            self,
            status: Optional[PeriodicTaskStatus] = None,
            tags: Optional[List[str]] = None,
            limit: int = 100,
            offset: int = 0
    ) -> List[Dict[str, Any]]:
        """列出周期任务

        Args:
            status: 状态过滤
            tags: 标签过滤
            limit: 返回数量限制
            offset: 偏移量

        Returns:
            任务信息列表
        """
        with self._lock:
            tasks = list(self._tasks.values())

            # 状态过滤
            if status:
                tasks = [t for t in tasks if t.status == status]

            # 标签过滤
            if tags:
                tasks = [t for t in tasks if any(tag in t.definition.tags for tag in tags)]

            # 排序（按下次执行时间）
            tasks.sort(key=lambda t: t.next_run or datetime.max)

            # 分页
            tasks = tasks[offset:offset + limit]

            return [self._instance_to_dict(t) for t in tasks]

    # ========== 调度循环 ==========

    async def _scheduler_loop(self) -> None:
        """调度循环"""
        while self._running:
            try:
                now = datetime.now()
                tasks_to_execute = []

                with self._lock:
                    for task_id, instance in self._tasks.items():
                        # 检查状态
                        if instance.status != PeriodicTaskStatus.ACTIVE:
                            continue

                        # 检查是否达到最大执行次数
                        if (instance.definition.max_runs and
                                instance.run_count >= instance.definition.max_runs):
                            instance.status = PeriodicTaskStatus.COMPLETED
                            instance.stopped_at = now
                            continue

                        # 检查是否在时间范围内
                        if instance.definition.start_at and now < instance.definition.start_at:
                            continue
                        if instance.definition.end_at and now > instance.definition.end_at:
                            instance.status = PeriodicTaskStatus.COMPLETED
                            instance.stopped_at = now
                            continue

                        # 检查是否需要执行
                        if instance.next_run and instance.next_run <= now:
                            tasks_to_execute.append((task_id, instance))
                    self._update_stats()

                # 执行任务
                for task_id, instance in tasks_to_execute:
                    await self._execute_periodic_task(task_id, instance)

                # 更新统计
                self._stats["last_scan"] = now.isoformat()

                await asyncio.sleep(self._scan_interval)

            except asyncio.CancelledError:
                break
            except Exception as e:
                warning(f"Periodic scheduler scan failed: {e}")
                await asyncio.sleep(self._scan_interval)

    async def _execute_periodic_task(self, task_id: str, instance: PeriodicTaskInstance) -> None:
        """执行周期任务

        先按 ``missed_policy`` 决定错过的槽位如何处理，再提交本轮执行：

        - ``IGNORE`` / ``SKIP``：错过的槽位直接丢弃，只把 ``next_run`` 推进到未来，
          本轮不提交（两者语义相同）。
        - ``RUN_ONCE``：只提交一次，不补跑错过的槽位。
        - ``CATCH_UP``：补跑错过的槽位，单轮最多 ``MAX_CATCH_UP`` 次。

        Args:
            task_id: 周期任务ID
            instance: 周期任务实例
        """
        definition = instance.definition
        now = datetime.now()
        missed_count = self._count_missed_slots(instance, now)

        if missed_count > 0 and definition.missed_policy in (
                MissedExecutionPolicy.IGNORE,
                MissedExecutionPolicy.SKIP
        ):
            debug(
                f"Periodic task {task_id} skipped {missed_count} missed "
                f"execution(s) by policy {definition.missed_policy.value}"
            )
            instance.next_run = self._calculate_next_run(definition, after=now)
            instance.updated_at = now
            await self._save_task(instance)
            return

        run_count = 1
        if missed_count > 0 and definition.missed_policy == MissedExecutionPolicy.CATCH_UP:
            run_count = min(missed_count + 1, self.MAX_CATCH_UP)

        for _ in range(run_count):
            if not await self._submit_once(task_id, instance):
                break

    @staticmethod
    def _slot_key(next_run: datetime) -> str:
        """把计划时刻编码为 slot 片段（微秒精度，避免亚秒间隔碰撞）"""
        return next_run.strftime("%Y%m%d%H%M%S%f")

    async def _submit_once(self, task_id: str, instance: PeriodicTaskInstance) -> bool:
        """提交一次周期任务执行并推进 next_run

        执行任务的 task_id 由 ``(周期任务 ID, slot)`` 确定，同一 slot 在多个
        实例上算出同一个 ID；靠存储层唯一性完成去重，冲突不是失败。

        Returns:
            是否成功提交（达到 max_runs 时返回 False）
        """
        definition = instance.definition

        if definition.max_runs and instance.run_count >= definition.max_runs:
            return False

        scheduled_time = instance.next_run or datetime.now()
        slot = self._slot_key(scheduled_time)
        exec_task_id = f"PRD_{task_id}_{slot}"
        execution_id = self._generate_execution_id()

        try:
            task_instance_id = await self._task_pool.submit_async(
                data=definition.task_data,
                task_id=exec_task_id,
                priority=definition.priority,
                ttl=definition.ttl,
                group=definition.group,
            )

            instance.run_count += 1
            instance.last_run = datetime.now()

            # 记录执行
            record = PeriodicExecutionRecord(
                execution_id=execution_id,
                task_id=task_id,
                task_instance_id=task_instance_id,
                scheduled_time=scheduled_time,
                start_time=datetime.now()
            )

            # 等待任务完成（可选）
            if definition.timeout:
                try:
                    result = await self._task_pool.wait_for_result_async(
                        task_instance_id,
                        timeout=definition.timeout
                    )
                    instance.success_count += 1
                    instance.last_success = datetime.now()
                    record.status = "success"
                    record.result = result
                except Exception as e:
                    instance.failed_count += 1
                    instance.last_error = str(e)
                    record.status = "failed"
                    record.error = str(e)
            else:
                # 异步执行，不等待结果
                record.status = "running"

            await self._save_execution_record(record)

        except TaskAlreadyExistsError:
            # 该 slot 已被其它实例认领：收编存储态，不提交、不记失败，
            # 也不写执行记录（记录由 winning 实例写入）
            self._stats["claimed_elsewhere"] = (
                int(self._stats.get("claimed_elsewhere", 0)) + 1
            )
            self._stats["last_conflict_at"] = datetime.now().isoformat()
            node_id = getattr(
                getattr(self._task_pool, "_config", None), "node_id", ""
            )
            debug(
                f"Periodic slot already claimed: task_id={task_id}, "
                f"slot={slot}, node_id={node_id}"
            )
            await self._adopt_claimed_slot(task_id, slot)
            return True

        except Exception as e:
            instance.run_count += 1
            instance.failed_count += 1
            instance.last_error = str(e)

        # 更新下次执行时间
        instance.next_run = self._calculate_next_run(definition, after=datetime.now())
        instance.updated_at = datetime.now()

        # 更新统计
        self._stats["total_executions"] += 1

        # 持久化
        await self._save_task(instance)
        return True

    async def _adopt_claimed_slot(self, task_id: str, slot: str) -> None:
        """认领失败后以存储为准收敛本地状态（不写执行记录）"""
        stored = None
        if self._storage:
            try:
                stored = await self._storage.load_task(task_id)
            except Exception as e:
                debug(f"Failed to load claimed periodic task {task_id}: {e}")

        adopted = self._deserialize_instance(stored) if stored else None

        # winner 已把 next_run 推进到本 slot 之后：完全以存储为准
        if (
                adopted is not None
                and adopted.task_id == task_id
                and adopted.next_run is not None
                and self._slot_key(adopted.next_run) > slot
        ):
            with self._lock:
                self._tasks[task_id] = adopted
            self._update_stats()
            return

        with self._lock:
            instance = self._tasks.get(task_id)
        if instance is None:
            return

        # winner 在提交后、保存前崩溃：以存储中的 run_count 为基准推进一次；
        # 多个失败方得到同一个结果，重复保存是幂等的
        base_run_count = (
            adopted.run_count
            if adopted is not None and adopted.task_id == task_id
            else instance.run_count
        )
        instance.run_count = base_run_count + 1
        instance.last_run = datetime.now()
        instance.next_run = self._calculate_next_run(
            instance.definition, after=datetime.now()
        )
        instance.updated_at = datetime.now()
        await self._save_task(instance)

    def _count_missed_slots(self, instance: PeriodicTaskInstance, now: datetime) -> int:
        """统计当前待执行槽位之前还有多少个槽位已经错过

        容忍窗口取 ``max(scan_interval * 2, 1.0)``：扫描循环本身最多延迟一个扫描
        周期（叠加处理抖动），落在容忍窗口内的槽位不算错过，避免正常的秒级抖动被
        误判为错过执行。

        Args:
            instance: 周期任务实例
            now: 当前时间

        Returns:
            错过的执行次数（0 表示没有错过）
        """
        if not instance.next_run:
            return 0

        tolerance = max(self._scan_interval * 2, 1.0)
        cutoff = now - timedelta(seconds=tolerance)
        definition = instance.definition

        if definition.interval_seconds:
            elapsed = (cutoff - instance.next_run).total_seconds()
            if elapsed <= 0:
                return 0
            return int(elapsed / definition.interval_seconds)

        if definition.cron_obj:
            missed = 0
            cursor = instance.next_run
            # 多探测一个槽位即可判断是否已越过容忍窗口
            while missed <= self.MAX_CATCH_UP:
                next_slot = definition.cron_obj.next(after=cursor)
                if next_slot > cutoff:
                    break
                cursor = next_slot
                missed += 1
            return missed

        return 0

    @staticmethod
    def _coerce_policy(
            policy: Optional[Union[MissedExecutionPolicy, str]]
    ) -> MissedExecutionPolicy:
        """把字符串形式的策略归一化为枚举"""
        if policy is None:
            return MissedExecutionPolicy.SKIP
        if isinstance(policy, MissedExecutionPolicy):
            return policy
        return MissedExecutionPolicy(str(policy).lower())

    # ========== 辅助方法 ==========

    def _calculate_next_run(
            self,
            definition: PeriodicTaskDefinition,
            after: Optional[datetime] = None,
            immediately: bool = False
    ) -> Optional[datetime]:
        """计算下次执行时间

        Args:
            definition: 任务定义
            after: 起始时间
            immediately: 是否立即执行一次（start_at 在未来时仍以 start_at 为准）

        Returns:
            下次执行时间
        """
        now = after or datetime.now()

        if immediately and not (definition.start_at and definition.start_at > now):
            return now

        if definition.interval_seconds:
            # 固定间隔
            if definition.start_at and now < definition.start_at:
                return definition.start_at
            return now + timedelta(seconds=definition.interval_seconds)

        elif definition.cron_obj:
            # Cron表达式
            start = definition.start_at or now
            next_time = definition.cron_obj.next(after=start)
            return next_time

        return None

    def _generate_task_id(self) -> str:
        """生成周期任务ID"""
        return f"periodic_{datetime.now().strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:8]}"

    def _generate_execution_id(self) -> str:
        """生成执行记录ID"""
        return f"exec_{datetime.now().strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:8]}"

    def _instance_to_dict(self, instance: PeriodicTaskInstance) -> Dict[str, Any]:
        """将实例转换为字典"""
        return {
            "task_id": instance.task_id,
            "name": instance.definition.name,
            "description": instance.definition.description,
            "status": instance.status.value,
            "is_paused": instance.status == PeriodicTaskStatus.PAUSED,
            "priority": instance.definition.priority,
            "interval_seconds": instance.definition.interval_seconds,
            "cron_expr": instance.definition.cron_expr,
            "run_count": instance.run_count,
            "success_count": instance.success_count,
            "failed_count": instance.failed_count,
            "last_run": instance.last_run.isoformat() if instance.last_run else None,
            "last_success": instance.last_success.isoformat() if instance.last_success else None,
            "next_run": instance.next_run.isoformat() if instance.next_run else None,
            "start_at": instance.definition.start_at.isoformat() if instance.definition.start_at else None,
            "end_at": instance.definition.end_at.isoformat() if instance.definition.end_at else None,
            "max_runs": instance.definition.max_runs,
            "tags": instance.definition.tags,
            "created_at": instance.created_at.isoformat(),
            "updated_at": instance.updated_at.isoformat(),
            "version": instance.version
        }

    def _update_stats(self) -> None:
        """更新统计信息"""
        self._stats["total_tasks"] = len(self._tasks)
        self._stats["active_tasks"] = sum(
            1 for t in self._tasks.values()
            if t.status == PeriodicTaskStatus.ACTIVE
        )
        self._stats["paused_tasks"] = sum(
            1 for t in self._tasks.values()
            if t.status == PeriodicTaskStatus.PAUSED
        )

    async def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        with self._lock:
            self._update_stats()
            return self._stats.copy()

    async def get_execution_history(
            self,
            task_id: str,
            limit: int = 50
    ) -> List[Dict[str, Any]]:
        """获取任务执行历史

        Args:
            task_id: 周期任务ID
            limit: 返回数量限制

        Returns:
            执行历史列表（按时间倒序）；未启用持久化时返回空列表
        """
        if not self._storage:
            return []
        try:
            return await self._storage.load_executions(task_id, limit)
        except Exception as e:
            debug(f"Failed to load execution history for periodic task {task_id}: {e}")
            return []

    # ========== 持久化方法 ==========

    async def _load_tasks(self) -> None:
        """从存储加载周期任务（启动时恢复）

        仅恢复处于 ACTIVE/PAUSED 的任务；COMPLETED/STOPPED 视为已结束不再重建。
        恢复后保留存储中的 ``next_run``，错过槽位交由调度循环按 ``missed_policy``
        处理，从而复用既有的补跑/跳过逻辑。
        """
        if not self._storage:
            return

        try:
            payloads = await self._storage.load_all_tasks()
        except Exception as e:
            debug(f"Failed to load periodic tasks from storage: {e}")
            return

        loaded = 0
        
        with self._lock:
            for payload in payloads:
                instance = self._deserialize_instance(payload)
                if not instance:
                    continue
                if instance.status in (
                        PeriodicTaskStatus.COMPLETED,
                        PeriodicTaskStatus.STOPPED
                ):
                    continue
                # next_run 缺失时按定义重算，避免任务永不触发
                if instance.next_run is None:
                    instance.next_run = self._calculate_next_run(instance.definition)
                self._tasks[instance.task_id] = instance
                loaded += 1
            self._update_stats()

        if loaded:
            debug(f"Restored {loaded} periodic task(s) from storage")

    async def _save_tasks(self) -> None:
        """保存所有周期任务到存储"""
        if not self._storage:
            return

        with self._lock:
            instances = list(self._tasks.values())

        # IO 在锁外执行，避免持锁 await 阻塞其他线程/事件循环
        for instance in instances:
            await self._save_task(instance)

    @asynccontextmanager
    async def _persistence_guard(self, task_id: str):
        """串行化同一周期任务的存储操作，并在无等待者时回收锁。"""
        with self._persistence_locks_guard:
            entry = self._persistence_locks.get(task_id)
            if entry is None:
                entry = [threading.Lock(), 0]
                self._persistence_locks[task_id] = entry
            entry[1] += 1

        acquired = False
        try:
            while not entry[0].acquire(blocking=False):
                await asyncio.sleep(0.001)
            acquired = True
            yield
        finally:
            if acquired:
                entry[0].release()
            with self._persistence_locks_guard:
                entry[1] -= 1
                if entry[1] == 0:
                    del self._persistence_locks[task_id]

    async def _save_task(self, instance: PeriodicTaskInstance) -> None:
        """保存单个周期任务到存储"""
        if not self._storage:
            return

        async with self._persistence_guard(instance.task_id):
            with self._lock:
                if self._tasks.get(instance.task_id) is not instance:
                    return

            try:
                await self._storage.save_task(
                    instance.task_id, self._serialize_instance(instance)
                )
            except Exception as e:
                debug(f"Failed to persist periodic task {instance.task_id}: {e}")

    async def _delete_task(self, task_id: str) -> None:
        """从存储删除周期任务"""
        if not self._storage:
            return

        try:
            await self._storage.delete_task(task_id)
        except Exception as e:
            debug(f"Failed to delete periodic task {task_id} from storage: {e}")

    async def _save_execution_record(self, record: PeriodicExecutionRecord) -> None:
        """保存执行记录到存储"""
        if not self._storage:
            return

        try:
            await self._storage.save_execution(record.execution_id, self._serialize_record(record))
        except Exception as e:
            debug(f"Failed to persist periodic execution record {record.execution_id}: {e}")

    # ========== 序列化 / 反序列化 ==========

    @staticmethod
    def _parse_dt(value: Optional[str]) -> Optional[datetime]:
        """ISO 字符串转 datetime，空值返回 None"""
        if not value:
            return None
        try:
            return datetime.fromisoformat(value)
        except (ValueError, TypeError):
            return None

    def _serialize_instance(self, instance: PeriodicTaskInstance) -> Dict[str, Any]:
        """把周期任务实例完整序列化为可 JSON 化的字典（用于持久化）

        与面向 API 输出的 :meth:`_instance_to_dict` 不同，本方法额外保留
        ``task_data``/``cron_expr``/``missed_policy`` 等重放调度所必需的字段，
        并完整记录运行态，供重启后精确恢复。
        """
        def _dt(x: Optional[datetime]) -> Optional[str]:
            return x.isoformat() if x else None

        d = instance.definition
        return {
            "task_id": instance.task_id,
            "status": instance.status.value,
            # 定义
            "name": d.name,
            "description": d.description,
            "interval_seconds": d.interval_seconds,
            "cron_expr": d.cron_expr,
            "priority": d.priority,
            "task_data": d.task_data,
            "ttl": d.ttl,
            "group": d.group,
            "max_runs": d.max_runs,
            "start_at": _dt(d.start_at),
            "end_at": _dt(d.end_at),
            "retry_count": d.retry_count,
            "retry_delay": d.retry_delay,
            "timeout": d.timeout,
            "missed_policy": d.missed_policy.value,
            "timezone": d.timezone,
            "created_at": _dt(d.created_at),
            "created_by": d.created_by,
            "tags": list(d.tags),
            "metadata": dict(d.metadata),
            # 运行态
            "run_count": instance.run_count,
            "success_count": instance.success_count,
            "failed_count": instance.failed_count,
            "last_run": _dt(instance.last_run),
            "last_success": _dt(instance.last_success),
            "last_error": instance.last_error,
            "next_run": _dt(instance.next_run),
            "updated_at": _dt(instance.updated_at),
            "paused_at": _dt(instance.paused_at),
            "stopped_at": _dt(instance.stopped_at),
            "version": instance.version,
        }

    def _deserialize_instance(self, payload: Dict[str, Any]) -> Optional[PeriodicTaskInstance]:
        """把持久化字典还原为周期任务实例，失败返回 None"""
        try:
            cron_expr = payload.get("cron_expr")
            cron_obj = CronParser.parse(cron_expr) if cron_expr else None

            definition = PeriodicTaskDefinition(
                task_id=payload["task_id"],
                name=payload.get("name", ""),
                description=payload.get("description", ""),
                interval_seconds=payload.get("interval_seconds"),
                cron_expr=cron_expr,
                cron_obj=cron_obj,
                priority=payload.get("priority", 2),
                task_data=payload.get("task_data") or {},
                ttl=payload.get("ttl", 3600),
                group=payload.get("group") or None,
                max_runs=payload.get("max_runs"),
                start_at=self._parse_dt(payload.get("start_at")),
                end_at=self._parse_dt(payload.get("end_at")),
                retry_count=payload.get("retry_count", 3),
                retry_delay=payload.get("retry_delay", 1.0),
                timeout=payload.get("timeout"),
                missed_policy=self._coerce_policy(payload.get("missed_policy")),
                timezone=payload.get("timezone", "UTC"),
                created_at=self._parse_dt(payload.get("created_at")) or datetime.now(),
                created_by=payload.get("created_by", ""),
                tags=payload.get("tags") or [],
                metadata=payload.get("metadata") or {},
            )

            try:
                status = PeriodicTaskStatus(payload.get("status", PeriodicTaskStatus.ACTIVE.value))
            except ValueError:
                status = PeriodicTaskStatus.ACTIVE

            return PeriodicTaskInstance(
                task_id=definition.task_id,
                definition=definition,
                status=status,
                run_count=payload.get("run_count", 0),
                success_count=payload.get("success_count", 0),
                failed_count=payload.get("failed_count", 0),
                last_run=self._parse_dt(payload.get("last_run")),
                last_success=self._parse_dt(payload.get("last_success")),
                last_error=payload.get("last_error"),
                next_run=self._parse_dt(payload.get("next_run")),
                created_at=self._parse_dt(payload.get("created_at")) or datetime.now(),
                updated_at=self._parse_dt(payload.get("updated_at")) or datetime.now(),
                paused_at=self._parse_dt(payload.get("paused_at")),
                stopped_at=self._parse_dt(payload.get("stopped_at")),
                version=payload.get("version", 1),
            )
        except Exception as e:
            debug(f"Failed to deserialize periodic task payload: {e}")
            return None

    @staticmethod
    def _serialize_record(record: PeriodicExecutionRecord) -> Dict[str, Any]:
        """把执行记录序列化为可 JSON 化的字典"""
        def _dt(x: Optional[datetime]) -> Optional[str]:
            return x.isoformat() if x else None

        return {
            "execution_id": record.execution_id,
            "task_id": record.task_id,
            "task_instance_id": record.task_instance_id,
            "scheduled_time": _dt(record.scheduled_time),
            "start_time": _dt(record.start_time),
            "end_time": _dt(record.end_time),
            "status": record.status,
            "result": record.result,
            "error": record.error,
            "retry_count": record.retry_count,
        }


# 便捷函数
def create_periodic_manager(task_pool, storage=None) -> PeriodicTaskManager:
    """创建周期任务管理器

    Args:
        task_pool: TaskPool实例
        storage: 持久化存储

    Returns:
        PeriodicTaskManager实例
    """
    return PeriodicTaskManager(task_pool, storage)
