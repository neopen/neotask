"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: wait.py
@Description: 多任务等待（wait_all / wait_any）- 本地完成通知快路径 + 仓储回查兜底
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/18
"""

import asyncio
import threading
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    Set,
)

from neotask.common.exceptions import (
    WaitAllTimeoutError,
    WaitAnyTimeoutError,
    WaitStreamTimeoutError,
)
from neotask.models.task import Task

if TYPE_CHECKING:  # pragma: no cover - 仅类型检查
    from neotask.core.future import TaskFuture
    from neotask.core.lifecycle import TaskLifecycleManager

#: 跨进程/仓储回查间隔（秒）。与 v1.7 的 wait_all 轮询间隔保持一致。
WAIT_POLL_INTERVAL = 0.05

_HELPENX_META_KEY = "__helpenx__"

_DoneListener = Callable[[str], None]


def _assignment_fields(task: Task) -> Dict[str, Any]:
    """从 ``data.__helpenx__`` 提取重派代次可选字段（v2.0 D11）。"""
    data = getattr(task, "data", None)
    if not isinstance(data, dict):
        return {}
    meta = data.get(_HELPENX_META_KEY)
    if not isinstance(meta, dict):
        return {}
    assignment_id = meta.get("assignment_id")
    generation = meta.get("assignment_generation")
    if (
        isinstance(assignment_id, str)
        and 0 < len(assignment_id) <= 255
        and isinstance(generation, int)
        and not isinstance(generation, bool)
        and generation >= 1
    ):
        return {
            "assignment_id": assignment_id,
            "assignment_generation": generation,
        }
    return {}


def build_result_view(task: Task) -> Dict[str, Any]:
    """契约第 7 节任务结果视图（不含 data / priority / 重试策略等内部字段）。"""
    view = {
        "task_id": task.task_id,
        "status": task.status.value,
        "result": task.result,
        "error": task.error,
        "error_info": dict(task.error_info) if task.error_info else None,
        "failure_reason": task.failure_reason,
        "task_type": task.task_type,
        "batch_id": task.batch_id,
        "session_id": task.session_id,
        "agent_id": task.agent_id,
        "agent_version": task.agent_version,
        "tags": list(task.tags or []),
        "metadata": dict(task.metadata or {}),
        "parent_task_id": task.parent_task_id,
        "estimated_cost": task.estimated_cost,
        "cost_tracking": task.cost_tracking,
        "evaluation": dict(task.evaluation) if task.evaluation else None,
        "queue_wait_ms": task.queue_wait_ms,
        "duration_ms": task.duration_ms,
        "created_at": task.created_at.isoformat() if task.created_at else None,
        "completed_at": task.completed_at.isoformat() if task.completed_at else None,
    }
    view.update(_assignment_fields(task))
    return view


class _ReadyNotifier:
    """把跨线程完成通知合并后唤醒等待循环，避免逐任务切换事件循环。"""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._lock = threading.Lock()
        self._ready: List[str] = []
        self._scheduled = False
        self._event = asyncio.Event()
        self._closed = False

    def notify(self, task_id: str) -> None:
        with self._lock:
            if self._closed:
                return
            self._ready.append(task_id)
            if self._scheduled:
                return
            self._scheduled = True
        try:
            self._loop.call_soon_threadsafe(self._signal)
        except RuntimeError:
            pass

    def _signal(self) -> None:
        self._event.set()

    def take_ready(self) -> List[str]:
        with self._lock:
            if not self._ready:
                return []
            items = self._ready
            self._ready = []
            self._scheduled = False
        return list(dict.fromkeys(items))

    async def wait_ready(self, window: Optional[float]) -> List[str]:
        self._event.clear()
        if window is None:
            await self._event.wait()
        elif window <= 0:
            return []
        else:
            try:
                await asyncio.wait_for(self._event.wait(), timeout=window)
            except asyncio.TimeoutError:
                return []
        return self.take_ready()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._ready.clear()


def _drop_waiter(
    waiters: Dict[str, "TaskFuture"],
    spent: Set[str],
    task_id: str,
    listener: _DoneListener,
) -> None:
    spent.discard(task_id)
    future = waiters.pop(task_id, None)
    if future is not None:
        future.remove_done_listener(listener)


async def _fetch_tasks(
    lifecycle: "TaskLifecycleManager",
    task_ids: List[str],
) -> List[Optional[Task]]:
    batch_getter = getattr(lifecycle, "get_many", None)
    if callable(batch_getter):
        return list(await batch_getter(task_ids, refresh=True))
    return list(await asyncio.gather(
        *(lifecycle.get_task(task_id, refresh=True) for task_id in task_ids)
    ))


async def wait_all_tasks(
    lifecycle: "TaskLifecycleManager",
    task_ids: List[str],
    timeout: Optional[float] = None,
    *,
    cross_process_poll_interval: Optional[float] = None,
) -> List[Optional[Dict[str, Any]]]:
    """等待全部任务进入终态，语义与执行契约 7.1 一致。

    ``cross_process_poll_interval`` 为 ``None`` 时（memory / sqlite 单进程执行），
    完全依赖 ``FutureManager`` 完成通知唤醒，仅在通知已触发但存储尚未显示终态时
    对个别任务低频回查；Redis 共享队列传入轮询间隔，以覆盖其它进程完成的场景。
    """
    if not task_ids:
        return []

    views: List[Optional[Dict[str, Any]]] = [None] * len(task_ids)
    pending: Dict[str, List[int]] = {}
    for index, task_id in enumerate(task_ids):
        pending.setdefault(task_id, []).append(index)

    loop = asyncio.get_running_loop()
    deadline = None if timeout is None else loop.time() + max(0.0, timeout)
    notifier = _ReadyNotifier(loop)
    notify = notifier.notify
    waiters: Dict[str, TaskFuture] = {}
    spent: Set[str] = set()

    async def _register(task_id: str) -> None:
        if task_id in waiters or task_id in spent:
            return
        future = await lifecycle.completion_future(task_id)
        waiters[task_id] = future
        future.add_done_listener(notify)

    async def _refresh(ids: List[str]) -> None:
        ids = [task_id for task_id in dict.fromkeys(ids) if task_id in pending]
        if not ids:
            return
        fetched = await _fetch_tasks(lifecycle, ids)
        for task_id, task in zip(ids, fetched):
            indexes = pending.get(task_id)
            if indexes is None:
                continue
            if task is None:
                _drop_waiter(waiters, spent, task_id, notify)
                pending.pop(task_id)
                continue
            if task.status.is_terminal():
                view = build_result_view(task)
                for index in indexes:
                    views[index] = view
                _drop_waiter(waiters, spent, task_id, notify)
                pending.pop(task_id)
                continue
            future = waiters.get(task_id)
            if future is not None and future.is_completed:
                # 通知已触发但存储仍非终态（如 CAS 冲突/被重试重置）：
                # 停止依赖该 future，改为回查直至终态，避免自旋。
                _drop_waiter(waiters, spent, task_id, notify)
                spent.add(task_id)

    def _poll_interval() -> Optional[float]:
        if cross_process_poll_interval is not None:
            return cross_process_poll_interval
        if spent:
            return WAIT_POLL_INTERVAL
        return None

    try:
        for task_id in list(pending):
            await _register(task_id)
        await _refresh(list(pending))

        while pending:
            ready = [
                task_id
                for task_id in notifier.take_ready()
                if task_id in pending and task_id not in spent
            ]
            if ready:
                await _refresh(ready)
                continue

            remaining = None if deadline is None else deadline - loop.time()
            if remaining is not None and remaining <= 0:
                raise WaitAllTimeoutError(
                    results=list(views),
                    timed_out=list(pending),
                    timeout=timeout,
                )
            interval = _poll_interval()
            if interval is None:
                window = remaining
            elif remaining is None:
                window = interval
            else:
                window = min(interval, remaining)

            ready = [
                task_id
                for task_id in await notifier.wait_ready(window)
                if task_id in pending and task_id not in spent
            ]
            if ready:
                await _refresh(ready)
                continue

            remaining = None if deadline is None else deadline - loop.time()
            if remaining is not None and remaining <= 0:
                raise WaitAllTimeoutError(
                    results=list(views),
                    timed_out=list(pending),
                    timeout=timeout,
                )
            if interval is not None:
                poll_ids = list(pending) if cross_process_poll_interval is not None else list(spent)
                await _refresh(poll_ids)
    finally:
        notifier.close()
        for future in waiters.values():
            future.remove_done_listener(notify)
        waiters.clear()

    return views


async def wait_any_task(
    lifecycle: "TaskLifecycleManager",
    task_ids: List[str],
    timeout: Optional[float] = None,
    *,
    cross_process_poll_interval: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """等待任一任务进入终态并返回其结果视图；契约见执行契约 7.5。

    - 调用时已有多个任务终态：按输入顺序取第一个
    - 不存在的任务忽略；空输入或全部不存在时立即返回 ``None``
    - 到共享截止时间仍无终态：抛 :class:`WaitAnyTimeoutError`，不取消任务
    """
    pending: List[str] = []
    seen: Set[str] = set()
    for task_id in task_ids:
        if task_id not in seen:
            seen.add(task_id)
            pending.append(task_id)
    if not pending:
        return None

    active_ids: Set[str] = set(pending)
    loop = asyncio.get_running_loop()
    deadline = None if timeout is None else loop.time() + max(0.0, timeout)
    notifier = _ReadyNotifier(loop)
    notify = notifier.notify
    waiters: Dict[str, TaskFuture] = {}
    spent: Set[str] = set()

    async def _register(task_id: str) -> None:
        if task_id in waiters or task_id in spent:
            return
        future = await lifecycle.completion_future(task_id)
        waiters[task_id] = future
        future.add_done_listener(notify)

    def _remaining_ids() -> List[str]:
        return [task_id for task_id in pending if task_id in active_ids]

    async def _refresh(ids: List[str]) -> Optional[Dict[str, Any]]:
        ids = [task_id for task_id in dict.fromkeys(ids) if task_id in active_ids]
        if not ids:
            return None
        fetched = await _fetch_tasks(lifecycle, ids)
        found: Optional[Dict[str, Any]] = None
        for task_id, task in zip(ids, fetched):
            if task_id not in active_ids:
                continue
            if task is None:
                active_ids.discard(task_id)
                _drop_waiter(waiters, spent, task_id, notify)
                continue
            if task.status.is_terminal():
                view = build_result_view(task)
                active_ids.discard(task_id)
                _drop_waiter(waiters, spent, task_id, notify)
                if found is None:
                    found = view
                continue
            future = waiters.get(task_id)
            if future is not None and future.is_completed:
                _drop_waiter(waiters, spent, task_id, notify)
                spent.add(task_id)
        return found

    def _poll_interval() -> Optional[float]:
        if cross_process_poll_interval is not None:
            return cross_process_poll_interval
        if spent:
            return WAIT_POLL_INTERVAL
        return None

    try:
        for task_id in pending:
            await _register(task_id)
        view = await _refresh(list(pending))
        if view is not None:
            return view

        while active_ids:
            ready = [
                task_id
                for task_id in notifier.take_ready()
                if task_id in active_ids and task_id not in spent
            ]
            if ready:
                view = await _refresh(ready)
                if view is not None:
                    return view
                continue

            remaining = None if deadline is None else deadline - loop.time()
            if remaining is not None and remaining <= 0:
                raise WaitAnyTimeoutError(
                    timed_out=_remaining_ids(),
                    timeout=timeout,
                )
            interval = _poll_interval()
            if interval is None:
                window = remaining
            elif remaining is None:
                window = interval
            else:
                window = min(interval, remaining)

            ready = [
                task_id
                for task_id in await notifier.wait_ready(window)
                if task_id in active_ids and task_id not in spent
            ]
            if ready:
                view = await _refresh(ready)
                if view is not None:
                    return view
                continue

            remaining = None if deadline is None else deadline - loop.time()
            if remaining is not None and remaining <= 0:
                raise WaitAnyTimeoutError(
                    timed_out=_remaining_ids(),
                    timeout=timeout,
                )
            if interval is not None:
                poll_ids = (
                    _remaining_ids()
                    if cross_process_poll_interval is not None
                    else [task_id for task_id in pending if task_id in spent]
                )
                view = await _refresh(poll_ids)
                if view is not None:
                    return view
    finally:
        notifier.close()
        for future in waiters.values():
            future.remove_done_listener(notify)
        waiters.clear()
    return None


async def iter_results_async(
    lifecycle: "TaskLifecycleManager",
    task_ids: Sequence[str],
    timeout: Optional[float] = None,
    *,
    cross_process_poll_interval: Optional[float] = None,
) -> AsyncGenerator[Dict[str, Any], None]:
    """流式等待任务进入终态，逐条产出结果视图（契约 7.6）。

    - 输入去重保序；缺失 ID 忽略；空输入或全部缺失直接结束
    - 调用时已终态的任务按输入顺序先产出，其余按完成顺序产出
    - 失败/取消同样产出，不抛异常；每个唯一 task_id 恰好产出一次
    - 共享截止时间；超时抛 :class:`WaitStreamTimeoutError`，不取消任务
    - 消费者提前退出或关闭生成器时清理全部完成监听器
    """
    order = list(dict.fromkeys(task_ids))
    if not order:
        return

    pending: Set[str] = set(order)
    loop = asyncio.get_running_loop()
    deadline = None if timeout is None else loop.time() + max(0.0, timeout)
    notifier = _ReadyNotifier(loop)
    notify = notifier.notify
    waiters: Dict[str, TaskFuture] = {}
    spent: Set[str] = set()
    completed = 0

    async def _register(task_id: str) -> None:
        if task_id in waiters or task_id in spent:
            return
        future = await lifecycle.completion_future(task_id)
        waiters[task_id] = future
        future.add_done_listener(notify)

    async def _refresh(ids: List[str]) -> List[Dict[str, Any]]:
        ids = [task_id for task_id in dict.fromkeys(ids) if task_id in pending]
        if not ids:
            return []
        fetched = await _fetch_tasks(lifecycle, ids)
        views: List[Dict[str, Any]] = []
        for task_id, task in zip(ids, fetched):
            if task_id not in pending:
                continue
            if task is None:
                pending.discard(task_id)
                _drop_waiter(waiters, spent, task_id, notify)
                continue
            if task.status.is_terminal():
                view = build_result_view(task)
                pending.discard(task_id)
                _drop_waiter(waiters, spent, task_id, notify)
                views.append(view)
                continue
            future = waiters.get(task_id)
            if future is not None and future.is_completed:
                _drop_waiter(waiters, spent, task_id, notify)
                spent.add(task_id)
        return views

    def _poll_interval() -> Optional[float]:
        if cross_process_poll_interval is not None:
            return cross_process_poll_interval
        if spent:
            return WAIT_POLL_INTERVAL
        return None

    def _timed_out_ids() -> List[str]:
        return [task_id for task_id in order if task_id in pending]

    try:
        for task_id in order:
            await _register(task_id)
        for view in await _refresh(order):
            completed += 1
            yield view

        while pending:
            ready = [
                task_id
                for task_id in notifier.take_ready()
                if task_id in pending and task_id not in spent
            ]
            if ready:
                for view in await _refresh(ready):
                    completed += 1
                    yield view
                continue

            remaining = None if deadline is None else deadline - loop.time()
            if remaining is not None and remaining <= 0:
                raise WaitStreamTimeoutError(
                    completed=completed,
                    timed_out=_timed_out_ids(),
                    timeout=timeout,
                )
            interval = _poll_interval()
            if interval is None:
                window = remaining
            elif remaining is None:
                window = interval
            else:
                window = min(interval, remaining)

            ready = [
                task_id
                for task_id in await notifier.wait_ready(window)
                if task_id in pending and task_id not in spent
            ]
            if ready:
                for view in await _refresh(ready):
                    completed += 1
                    yield view
                continue

            remaining = None if deadline is None else deadline - loop.time()
            if remaining is not None and remaining <= 0:
                raise WaitStreamTimeoutError(
                    completed=completed,
                    timed_out=_timed_out_ids(),
                    timeout=timeout,
                )
            if interval is not None:
                if cross_process_poll_interval is not None:
                    poll_ids = [task_id for task_id in order if task_id in pending]
                else:
                    poll_ids = [task_id for task_id in order if task_id in spent]
                for view in await _refresh(poll_ids):
                    completed += 1
                    yield view
    finally:
        notifier.close()
        for future in waiters.values():
            future.remove_done_listener(notify)
        waiters.clear()
