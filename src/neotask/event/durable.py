"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: durable.py
@Description: 持久化事件分发器（v1.6 至少一次投递、退避重试与死信）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/7
"""

import asyncio
import inspect
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, Optional

from neotask.common.exceptions import (
    EventCursorExpiredError,
    EventStoreFullError,
)
from neotask.common.logger import debug, warning
from neotask.models.config import EventStoreConfig
from neotask.models.event import EventRecord
from neotask.storage.base import EventRepository

EventConsumerHandler = Callable[[EventRecord], Awaitable[Any]]


@dataclass
class _ConsumerState:
    """单个消费者的处理协程与当前位点"""

    name: str
    handler: EventConsumerHandler
    offset: int
    task: Optional[asyncio.Task] = None
    stopped: asyncio.Event = field(default_factory=asyncio.Event)


class DurableEventDispatcher:
    """按消费者位点拉取持久化事件并投递。

    - 位点持久化在事件仓储；重启后从上次成功处理的事件继续。
    - 同一消费者严格按 ``sequence`` 串行：前一条未成功（重试等待或死信满背压）
      时不推进位点，也不处理后续事件。
    - 处理器异常按指数退避重试；达到上限移入死信并越过该事件。
    - 死信容量满时停止推进位点（背压），不丢弃事件。
    """

    def __init__(
            self,
            repository: EventRepository,
            config: EventStoreConfig,
    ):
        self._repository = repository
        self._config = config
        self._consumers: Dict[str, _ConsumerState] = {}
        # 惰性创建：Python 3.8 的 asyncio.Lock 构造要求线程存在事件循环，
        # 而 Dispatcher 会在 TaskPool/Engine 启动循环之前被构造。
        self._lock: Optional[asyncio.Lock] = None
        self._running = False
        # 投递计数：仅在消费协程所在的循环线程内累加，读取不加锁
        self._delivered = 0
        self._retried = 0
        self._dead_lettered = 0

    @property
    def consumers(self) -> Dict[str, int]:
        """消费者名到当前已提交位点的快照"""
        return {
            name: state.offset
            for name, state in self._consumers.items()
        }

    @property
    def stats(self) -> Dict[str, Any]:
        """投递计数快照（成功 / 重试 / 死信）"""
        return {
            "delivered": self._delivered,
            "retried": self._retried,
            "dead_lettered": self._dead_lettered,
        }

    def _event_lock(self) -> asyncio.Lock:
        """惰性创建协程锁，保证在事件循环内首次使用时才绑定"""
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    async def start(self) -> None:
        async with self._event_lock():
            if self._running:
                return
            self._running = True
            for state in self._consumers.values():
                if state.task is None or state.task.done():
                    state.stopped.clear()
                    state.task = asyncio.create_task(
                        self._consume(state),
                        name=f"neotask-event-consumer-{state.name}",
                    )

    async def stop(self) -> None:
        async with self._event_lock():
            if not self._running:
                return
            self._running = False
            tasks = [
                state.task
                for state in self._consumers.values()
                if state.task is not None
            ]
            for state in self._consumers.values():
                state.stopped.set()
        for name, state in list(self._consumers.items()):
            if state.task is not None:
                self._consumers[name].task = None
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def register(
            self,
            name: str,
            handler: EventConsumerHandler,
            start_from: str = "latest",
    ) -> None:
        """注册消费者；已存在持久位点时以位点为准。"""
        self._validate_name(name)
        if not callable(handler):
            raise TypeError("handler must be callable")
        if start_from not in ("latest", "earliest"):
            raise ValueError("start_from must be 'latest' or 'earliest'")

        async with self._event_lock():
            if name in self._consumers:
                raise ValueError(f"consumer already registered: {name}")
            offset = await self._repository.get_offset(name)
            if offset == 0:
                if start_from == "latest":
                    offset = await self._repository.latest_sequence()
                else:
                    oldest = await self._repository.oldest_sequence()
                    offset = max(0, oldest - 1)
                await self._repository.commit_offset(name, offset)
            state = _ConsumerState(name=name, handler=handler, offset=offset)
            if self._running:
                state.task = asyncio.create_task(
                    self._consume(state),
                    name=f"neotask-event-consumer-{name}",
                )
            self._consumers[name] = state

    async def unregister(self, name: str) -> None:
        """注销消费者；保留持久位点便于后续重新注册续读。"""
        self._validate_name(name)
        async with self._event_lock():
            state = self._consumers.pop(name, None)
            if state is None:
                return
            state.stopped.set()
            task = state.task
            state.task = None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def reset(self, name: str, sequence: int) -> None:
        """显式回退/前跳消费者位点；不得越过已分配的最大序号。"""
        self._validate_name(name)
        if sequence < 0:
            raise ValueError("sequence must be >= 0")
        latest = await self._repository.latest_sequence()
        if sequence > latest:
            raise ValueError(
                "cannot reset offset beyond latest event sequence"
            )
        await self._repository.commit_offset(name, sequence)
        async with self._event_lock():
            state = self._consumers.get(name)
            if state is not None:
                state.offset = sequence

    async def _consume(self, state: _ConsumerState) -> None:
        interval = max(0.01, float(self._config.delivery_poll_interval))
        while self._running and not state.stopped.is_set():
            try:
                progressed = await self._deliver_once(state)
            except asyncio.CancelledError:
                raise
            except EventCursorExpiredError as exc:
                # 位点早于清理水位：显式对齐到水位，再继续投递
                aligned = max(
                    state.offset,
                    exc.last_pruned_sequence
                    if exc.last_pruned_sequence is not None
                    else exc.oldest_sequence - 1,
                )
                aligned = min(aligned, await self._repository.latest_sequence())
                await self._repository.commit_offset(state.name, aligned)
                state.offset = aligned
                warning(
                    f"Durable event consumer {state.name} cursor expired; "
                    f"realigned to {aligned}"
                )
                continue
            except Exception as exc:
                warning(
                    f"Durable event consumer {state.name} failed: {exc}"
                )
            if not progressed:
                await asyncio.sleep(interval)

    async def _deliver_once(self, state: _ConsumerState) -> bool:
        """投递一轮；返回是否避免了下一次轮询等待。"""
        now = time.time()
        pending = await self._repository.due_deliveries(
            state.name, float("inf"), 1
        )
        if pending:
            delivery = pending[0]
            if delivery.next_attempt_at > now:
                delay = delivery.next_attempt_at - now
                await asyncio.sleep(
                    max(0.0, min(delay, self._config.delivery_poll_interval))
                )
                return False
            await self._deliver(
                state, delivery.record, delivery.attempts
            )
            return True

        records = await self._repository.list_after(
            state.offset, self._config.delivery_batch_size
        )
        for record in records:
            if not await self._deliver(state, record, 0):
                return False
        return bool(records)

    async def _deliver(
            self,
            state: _ConsumerState,
            record: EventRecord,
            attempts: int,
    ) -> bool:
        """投递单条事件；返回是否推进了位点。"""
        try:
            result = state.handler(record)
            if inspect.isawaitable(result):
                await result
        except Exception as exc:
            attempts = await self._repository.record_delivery_failure(
                state.name,
                record,
                str(exc),
                time.time()
                + min(
                    self._config.delivery_retry_base_seconds
                    * (2 ** (attempts if attempts > 0 else 0)),
                    self._config.delivery_retry_max_seconds,
                ),
            )
            self._retried += 1
            if attempts >= self._config.delivery_max_attempts:
                try:
                    await self._repository.move_to_dead_letter(
                        state.name, record, str(exc)
                    )
                except EventStoreFullError as full:
                    # 死信满：停止推进位点，等待运维清理/重放（背压）
                    warning(
                        f"Durable event consumer {state.name} dead letter "
                        f"queue is full: {full}"
                    )
                    return False
                self._dead_lettered += 1
                await self._commit(state, record.sequence)
                debug(
                    f"Durable event {record.event_id} moved to dead letter "
                    f"for consumer {state.name}"
                )
                return True
            return False

        await self._repository.clear_delivery_failure(
            state.name, record.event_id
        )
        await self._commit(state, record.sequence)
        self._delivered += 1
        return True

    async def _commit(self, state: _ConsumerState, sequence: int) -> None:
        if sequence > state.offset:
            await self._repository.commit_offset(state.name, sequence)
            state.offset = sequence

    @staticmethod
    def _validate_name(name: str) -> None:
        if not isinstance(name, str) or not name:
            raise ValueError("consumer name must be a non-empty string")
