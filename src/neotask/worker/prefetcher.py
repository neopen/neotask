"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: prefetcher.py
@Description: 任务预取器 - 批量预取任务到本地队列，减少远程访问
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/15
"""

import asyncio
import threading
import time
from typing import Optional, List, Dict, Any, Awaitable, Callable, cast
from dataclasses import dataclass, field
from enum import Enum

from neotask.common.logger import warning
from neotask.models.task import TaskPriority
from neotask.queue.queue_scheduler import QueueScheduler


class PrefetchStrategy(Enum):
    """预取策略"""
    SIZE_BASED = "size_based"      # 基于队列大小
    TIME_BASED = "time_based"      # 基于时间间隔
    HYBRID = "hybrid"              # 混合策略


# 空预取退避：连续拿不到任务时按指数退避，避免队列见底时每节点 10Hz 的空 pop。
# 上限刻意对齐 worker 侧的 0.5s 退避：预取模式下 worker 只看本地队列，退避上限
# 就是"新任务到达 → 被预取"的额外延迟，超过 worker 自己的退避会得不偿失
# （空转省下的查询换来比直接模式更差的响应延迟）。
EMPTY_BACKOFF_BASE = 0.1        # 首次退避（秒）
EMPTY_BACKOFF_MAX = 0.5         # 退避上限（秒），与 worker 侧一致
EMPTY_BACKOFF_MAX_EXPONENT = 6  # 指数封顶（2^6 = 64 倍）
WAKE_COALESCE = 0.01            # 入队唤醒后的批量合并窗口（秒）


@dataclass
class PrefetchConfig:
    """预取配置"""
    # 预取数量
    prefetch_size: int = 20              # 每次预取数量
    local_queue_size: int = 100          # 本地队列最大大小
    min_threshold: int = 5               # 低于此阈值触发预取
    max_threshold: int = 80              # 高于此阈值停止预取

    # 时间策略
    prefetch_interval: float = 0.1       # 预取检查间隔（秒）
    idle_timeout: float = 5.0            # 空闲超时（秒）

    # 策略配置
    strategy: PrefetchStrategy = PrefetchStrategy.HYBRID
    enable_batch_pop: bool = True        # 启用批量弹出

    # 统计配置
    enable_stats: bool = True
    stats_window: int = 100              # 统计窗口大小


@dataclass
class PrefetchStats:
    """预取统计"""
    total_prefetch: int = 0              # 总预取次数
    total_fetched: int = 0               # 总获取任务数
    total_errors: int = 0                # 总错误次数
    avg_batch_size: float = 0.0          # 平均批次大小
    last_prefetch_time: Optional[float] = None
    last_prefetch_size: int = 0

    # 性能指标
    avg_latency_ms: float = 0.0
    p95_latency_ms: float = 0.0

    # 最近N次批次大小
    recent_batch_sizes: List[int] = field(default_factory=list)
    recent_latencies: List[float] = field(default_factory=list)


class TaskPrefetcher:
    """任务预取器

    从共享队列批量预取任务到本地队列，减少远程访问次数。

    设计模式：Producer-Consumer Pattern - 预取器作为生产者

    使用示例：
        >>> prefetcher = TaskPrefetcher(queue_scheduler)
        >>> await prefetcher.start()
        >>>
        >>> # Worker 获取任务
        >>> task_id = await prefetcher.get()
        >>>
        >>> # 获取统计信息
        >>> stats = prefetcher.get_stats()
    """

    def __init__(
        self,
        queue_scheduler: QueueScheduler,
        config: Optional[PrefetchConfig] = None,
        priority_resolver: Optional[Callable[[str], Awaitable[int]]] = None,
    ):
        self._queue = queue_scheduler
        self._config = config or PrefetchConfig()
        self._priority_resolver = priority_resolver
        # 队列与需求事件延迟到 start() 中创建：Python 3.8 的 asyncio.Queue /
        # asyncio.Event 在构造时就会绑定当前线程的事件循环，在无循环的调用方
        # 线程里构造会抛 RuntimeError。
        self._local_queue: asyncio.Queue = cast(asyncio.Queue, None)
        self._prefetch_task: Optional[asyncio.Task] = None
        self._running = False
        self._last_activity = time.time()
        self._lock = threading.Lock()
        # 消费需求信号：Worker 把本地队列消费到下限时置位，预取循环据此
        # 立即补货，而不是等待固定间隔。
        self._demand_event: asyncio.Event = cast(asyncio.Event, None)

        # 统计
        self._stats = PrefetchStats()
        self._prefetch_in_progress = False
        # 连续空预取次数（用于指数退避）
        self._empty_streak = 0

    async def start(self) -> None:
        """启动预取器"""
        if self._running:
            return

        # 本地队列必须在每次启动时重建：asyncio.Queue 会绑定首次等待时的
        # 事件循环，复用旧队列会让重启后的 Worker 在别的循环上抛 RuntimeError。
        self._local_queue = asyncio.Queue(maxsize=self._config.local_queue_size)
        self._demand_event = asyncio.Event()
        self._running = True
        self._prefetch_task = asyncio.create_task(self._prefetch_loop())
        self._last_activity = time.time()

    async def stop(self, graceful: bool = True, timeout: float = 5.0) -> None:
        """停止预取器

        Args:
            graceful: 是否优雅停止（等待本地队列清空）
            timeout: 超时时间
        """
        self._running = False

        if graceful and not self._local_queue.empty():
            await self.wait_until_empty(timeout)

        if self._prefetch_task:
            self._prefetch_task.cancel()
            try:
                await self._prefetch_task
            except asyncio.CancelledError:
                pass

    async def get(self, timeout: float = 1.0) -> Optional[str]:
        """从本地队列获取任务

        Args:
            timeout: 超时时间（秒）

        Returns:
            任务ID，超时返回 None
        """
        self._last_activity = time.time()

        # 本地队列通常非空：直接取，避免每个任务都付一次
        # ``wait_for`` 的 Task 创建 + 定时器（约 12us，是纯调度开销）。
        try:
            task_id = self._local_queue.get_nowait()
        except asyncio.QueueEmpty:
            try:
                task_id = await asyncio.wait_for(
                    self._local_queue.get(),
                    timeout=timeout
                )
            except asyncio.TimeoutError:
                return None

        if self._local_queue.qsize() < self._config.min_threshold:
            self._demand_event.set()
        return task_id

    async def get_batch(self, max_count: int, timeout: float = 0.1) -> List[str]:
        """批量获取任务

        Args:
            max_count: 最大获取数量
            timeout: 超时时间

        Returns:
            任务ID列表
        """
        self._last_activity = time.time()
        tasks = []

        try:
            # 尝试获取第一个任务（可能等待）
            first = await asyncio.wait_for(
                self._local_queue.get(),
                timeout=timeout
            )
            tasks.append(first)

            # 非阻塞获取剩余任务
            for _ in range(max_count - 1):
                try:
                    task_id = self._local_queue.get_nowait()
                    tasks.append(task_id)
                except asyncio.QueueEmpty:
                    break

        except asyncio.TimeoutError:
            pass

        if tasks and self._local_queue.qsize() < self._config.min_threshold:
            self._demand_event.set()
        return tasks

    async def size(self) -> int:
        """获取本地队列大小"""
        return self._local_queue.qsize()

    async def is_empty(self) -> bool:
        """检查本地队列是否为空"""
        return self._local_queue.empty()

    async def clear(self) -> None:
        """清空本地队列"""
        while not self._local_queue.empty():
            try:
                self._local_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def wait_until_empty(self, timeout: float = 5.0) -> bool:
        """等待本地队列被 worker 消费完

        Args:
            timeout: 超时时间（秒）

        Returns:
            是否在超时前清空
        """
        try:
            await asyncio.wait_for(self._wait_until_empty(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    async def drain_back(
            self,
            priority_resolver: Optional[Callable[[str], Awaitable[int]]] = None
    ) -> int:
        """把本地队列里尚未消费的任务放回共享队列

        优雅停机超时后，本地队列残留的任务已经出队、不在共享队列中，
        直接丢弃会变成孤儿（只能等回收器按 ttl 兜底重排）。这里在停机时把它们
        原样放回，避免"停机 1 小时后任务才重跑"。

        Args:
            priority_resolver: 可选的异步函数 ``(task_id) -> priority``，
                用于从存储还原任务原始优先级；未提供时按 NORMAL 重新入队。

        Returns:
            成功放回共享队列的任务数
        """
        drained = 0

        while True:
            try:
                task_id = self._local_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

            priority = TaskPriority.NORMAL.value
            if priority_resolver is not None:
                try:
                    priority = await priority_resolver(task_id)
                except Exception as e:
                    warning(f"Failed to resolve priority for {task_id}, using NORMAL: {e}")

            # 停机时共享队列已被 disable()，这里的放回是“撤销出队”而不是新任务，
            # 必须用 re_enqueue 绕过入队开关，否则任务会变成孤儿。
            if await self._queue.re_enqueue(task_id, priority):
                drained += 1
            else:
                # 共享队列也满了：放回本地队列，宁可保留也不要凭空丢弃
                try:
                    self._local_queue.put_nowait(task_id)
                except asyncio.QueueFull:
                    pass
                warning(
                    f"Cannot drain task {task_id} back to shared queue "
                    f"(queue full); {self._local_queue.qsize()} task(s) remain local"
                )
                break

        return drained

    async def _prefetch_loop(self) -> None:
        """预取循环

        补货节奏由本地队列的消费进度驱动：队列见底时连续补货（只让出事件
        循环），队列有存货时等待 Worker 消费到下限再唤醒。``prefetch_interval``
        只作为等待消费的超时兜底，不再成为吞吐上限。

        真正尝试预取但一个任务都没拿到（队列见底/队列被禁用/后端异常）时，
        按指数退避拉长下一轮间隔，避免空转风暴；拿到任务则立即回到正常节奏。
        """
        while self._running:
            try:
                if self._should_prefetch(self._local_queue.qsize()):
                    fetched = await self._do_prefetch()

                    if fetched == 0:
                        self._empty_streak += 1
                        wait_time = min(
                            EMPTY_BACKOFF_BASE * (2 ** min(self._empty_streak, EMPTY_BACKOFF_MAX_EXPONENT)),
                            EMPTY_BACKOFF_MAX
                        )
                        # 被入队通知立即唤醒，退避时间只作为超时兜底；
                        # 纯睡眠会让延时任务到期后最多再等 0.5s。
                        await self._wait_for_queue(wait_time)
                        continue

                    self._empty_streak = 0

                    if self._local_queue.qsize() < self._config.min_threshold:
                        # 刚补的货被瞬间消费：立即补下一批，只让出事件循环。
                        # 固定睡 prefetch_interval 会把吞吐钉死在
                        # prefetch_size / prefetch_interval。
                        await asyncio.sleep(0)
                        continue
                else:
                    self._empty_streak = 0

                # 本地队列还有存货：等 Worker 消费到下限再唤醒，超时兜底重查
                await self._wait_for_consumer(
                    self._calculate_wait_time(self._local_queue.qsize())
                )

            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(0.5)

    async def _wait_for_queue(self, timeout: float) -> None:
        """空共享队列时等待入队通知（超时兜底）"""
        waiter = getattr(self._queue, "wait_for_task", None)
        if waiter is None:
            await asyncio.sleep(timeout)
            return
        if await waiter(timeout):
            # 唤醒后留一个合并窗口，让同一批快速提交先落入共享队列再统一
            # 批量预取；逐条抢取会让本地 FIFO 队列绕过共享队列的优先级排序。
            await asyncio.sleep(WAKE_COALESCE)

    async def _wait_for_consumer(self, timeout: float) -> None:
        """等待本地队列被消费到下限

        先清信号再读队列大小：若消费恰好发生在两者之间，队列已低于下限，
        直接返回补货，不会丢失唤醒信号。
        """
        self._demand_event.clear()
        if self._local_queue.qsize() < self._config.min_threshold:
            # 已低于下限（或处于空闲超时状态），让出一个调度周期后重查
            await asyncio.sleep(0)
            return
        try:
            await asyncio.wait_for(self._demand_event.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            pass

    def _should_prefetch(self, current_size: int) -> bool:
        """判断是否需要预取"""
        # 防止并发预取
        if self._prefetch_in_progress:
            return False

        # 检查空闲超时
        idle_time = time.time() - self._last_activity
        if idle_time > self._config.idle_timeout:
            return False

        # 根据策略判断
        if self._config.strategy == PrefetchStrategy.SIZE_BASED:
            return current_size < self._config.min_threshold

        elif self._config.strategy == PrefetchStrategy.TIME_BASED:
            last_prefetch = self._stats.last_prefetch_time or 0
            time_since_last = time.time() - last_prefetch
            return time_since_last > self._config.prefetch_interval * 10

        else:  # HYBRID
            return (
                current_size < self._config.min_threshold or
                (current_size < self._config.max_threshold and
                 self._is_consuming_fast())
            )

    def _is_consuming_fast(self) -> bool:
        """判断是否消费速度快"""
        if len(self._stats.recent_batch_sizes) < 5:
            return False

        recent = self._stats.recent_batch_sizes[-5:]
        avg_size = sum(recent) / len(recent)
        return avg_size > self._config.prefetch_size * 0.5

    def _calculate_wait_time(self, current_size: int) -> float:
        """计算等待时间"""
        if current_size >= self._config.max_threshold:
            return self._config.prefetch_interval * 5
        elif current_size >= self._config.min_threshold:
            return self._config.prefetch_interval * 2
        else:
            return self._config.prefetch_interval

    async def _do_prefetch(self) -> int:
        """执行一次预取

        Returns:
            实际取到的任务数（0 表示本轮没拿到任务）
        """
        self._prefetch_in_progress = True
        start_time = time.time()
        fetched_count = 0

        try:
            # 计算需要预取的数量
            needed = self._config.prefetch_size
            available = self._config.local_queue_size - self._local_queue.qsize()
            to_fetch = min(needed, available)

            if to_fetch <= 0:
                return 0

            # 共享队列的 pop 可能已经移除任务、但结果尚未返回。用 shield 隔离
            # 取消，并在取消后等待该次 pop 完成，把结果回灌，避免任务凭空消失。
            fetch_task = asyncio.create_task(self._fetch_from_shared(to_fetch))
            try:
                task_ids = await asyncio.shield(fetch_task)
            except asyncio.CancelledError:
                while not fetch_task.done():
                    try:
                        await asyncio.shield(fetch_task)
                    except asyncio.CancelledError:
                        continue
                    except Exception:
                        break
                try:
                    task_ids = fetch_task.result()
                except BaseException:
                    task_ids = []
                recovery = asyncio.create_task(self._return_prefetched(task_ids))
                while not recovery.done():
                    try:
                        await asyncio.shield(recovery)
                    except asyncio.CancelledError:
                        continue
                    except Exception:
                        break
                if not recovery.cancelled():
                    recovery.exception()
                raise

            # 放入本地队列
            for task_id in task_ids:
                try:
                    self._local_queue.put_nowait(task_id)
                except asyncio.QueueFull:
                    # 队列已满，停止放入
                    break

            fetched_count = len(task_ids)

            # 更新统计
            await self._update_stats(fetched_count, start_time)

        except Exception:
            self._stats.total_errors += 1
        finally:
            self._prefetch_in_progress = False

        return fetched_count

    async def _return_prefetched(self, task_ids: List[str]) -> None:
        for task_id in task_ids:
            try:
                priority = TaskPriority.NORMAL.value
                if self._priority_resolver is not None:
                    try:
                        priority = await self._priority_resolver(task_id)
                    except Exception as exc:
                        warning(
                            f"Failed to resolve priority for {task_id}, "
                            f"using NORMAL: {exc}"
                        )
                if not await self._queue.re_enqueue(task_id, priority):
                    self._local_queue.put_nowait(task_id)
            except Exception as exc:
                self._local_queue.put_nowait(task_id)
                warning(
                    f"Failed to return prefetched task {task_id} to "
                    f"shared queue: {exc}"
                )

    async def _fetch_from_shared(self, count: int) -> List[str]:
        """从共享队列取一批任务，供取消保护包装。"""
        if self._config.enable_batch_pop:
            return await self._queue.pop(count)

        task_ids: List[str] = []
        for _ in range(count):
            popped = await self._queue.pop(1)
            if not popped:
                break
            task_ids.extend(popped)
        return task_ids

    async def _update_stats(self, fetched_count: int, start_time: float) -> None:
        """更新统计信息"""
        if not self._config.enable_stats:
            return

        latency = (time.time() - start_time) * 1000  # 毫秒

        with self._lock:
            self._stats.total_prefetch += 1
            self._stats.total_fetched += fetched_count
            self._stats.last_prefetch_time = time.time()
            self._stats.last_prefetch_size = fetched_count

            # 记录批次大小
            self._stats.recent_batch_sizes.append(fetched_count)
            if len(self._stats.recent_batch_sizes) > self._config.stats_window:
                self._stats.recent_batch_sizes = self._stats.recent_batch_sizes[-self._config.stats_window:]

            # 计算平均批次大小
            if self._stats.recent_batch_sizes:
                self._stats.avg_batch_size = sum(self._stats.recent_batch_sizes) / len(self._stats.recent_batch_sizes)

            # 记录延迟
            self._stats.recent_latencies.append(latency)
            if len(self._stats.recent_latencies) > self._config.stats_window:
                self._stats.recent_latencies = self._stats.recent_latencies[-self._config.stats_window:]

            # 计算平均延迟
            if self._stats.recent_latencies:
                self._stats.avg_latency_ms = sum(self._stats.recent_latencies) / len(self._stats.recent_latencies)

                # 计算 P95
                sorted_latencies = sorted(self._stats.recent_latencies)
                p95_idx = int(len(sorted_latencies) * 0.95)
                self._stats.p95_latency_ms = sorted_latencies[p95_idx] if p95_idx < len(sorted_latencies) else 0

    async def _wait_until_empty(self) -> None:
        """等待本地队列清空"""
        while not self._local_queue.empty():
            await asyncio.sleep(0.1)

    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        return {
            "local_queue_size": self._local_queue.qsize() if self._local_queue is not None else 0,
            "local_queue_maxsize": self._config.local_queue_size,
            "total_prefetch": self._stats.total_prefetch,
            "total_fetched": self._stats.total_fetched,
            "total_errors": self._stats.total_errors,
            "avg_batch_size": self._stats.avg_batch_size,
            "last_prefetch_size": self._stats.last_prefetch_size,
            "avg_latency_ms": self._stats.avg_latency_ms,
            "p95_latency_ms": self._stats.p95_latency_ms,
            "prefetch_in_progress": self._prefetch_in_progress,
            "empty_streak": self._empty_streak,
            "is_running": self._running,
            "config": {
                "prefetch_size": self._config.prefetch_size,
                "min_threshold": self._config.min_threshold,
                "max_threshold": self._config.max_threshold,
                "strategy": self._config.strategy.value
            }
        }

    def reset_stats(self) -> None:
        """重置统计信息"""
        self._stats = PrefetchStats()
        self._empty_streak = 0
