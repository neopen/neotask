"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: reporter.py
@Description: v2.0 EventReporter：事件源扫描、Delivery State 驱动与批量转发
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import asyncio
import json
import random
import time
from typing import Any, Sequence, cast

from neotask.common.logger import error, log_with_context, warning
from neotask.flow.config import OutboundConfig
from neotask.flow.errors import TargetErrorCode
from neotask.flow.metrics import LatencyMeter
from neotask.flow.models import DeliveryRecord, DeliveryState, OutboundEvent
from neotask.flow.outbound.delivery import decide_failure
from neotask.flow.outbound.source import TaskEventSource
from neotask.flow.ports import EventSink, EventSource
from neotask.flow.storage.base import OutboundDeliveryRepository

_STOP_FLUSH_TIMEOUT = 5.0
_STOP_FLUSH_INTERVAL = 0.05


def _estimate_size(event: OutboundEvent) -> int:
    try:
        return len(json.dumps(event.to_envelope(), ensure_ascii=False, default=str).encode("utf-8"))
    except (TypeError, ValueError):
        return 0


class EventReporter:
    """组件：从持久事件源扫描并可靠转发到 ``EventSink``。

    事件源与 Delivery State 分离：EventStore 消费者位点不被复用，投递按
    ``(target_id, event_id)`` 独立推进；租约过期的 INFLIGHT 可被重新领取。
    """

    def __init__(
        self,
        pool: Any,
        config: OutboundConfig,
        repository: OutboundDeliveryRepository,
        *,
        owner: str,
        extra_sources: Sequence[EventSource] = (),
        sink: EventSink | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self._pool = pool
        self._config = config
        self._repository = repository
        self._owner = owner
        self._logical_sink = sink or config.sink
        extra = tuple(extra_sources or config.extra_sources or ())
        self._sources: list[Any] = []
        event_repo = getattr(pool, "_event_repo", None)
        task_repo = getattr(pool, "_task_repo", None)
        if event_repo is not None:
            self._sources.append(TaskEventSource(event_repo, task_repo, source_key="core"))
        for index, source in enumerate(extra):
            self._sources.append(_NamedSource(source, f"extra-{index}"))
        self._events: dict[str, OutboundEvent] = {}
        self._task: asyncio.Task | None = None
        self._running = False
        self._accepting = True
        self._rng = rng or random.Random()
        self._stats: dict[str, int] = {
            "scanned_events": 0,
            "scan_errors": 0,
            "publish_calls": 0,
            "publish_events": 0,
            "acked_events": 0,
            "retryable_events": 0,
            "dead_events": 0,
            "publish_errors": 0,
        }
        self._error_codes: dict[str, int] = {}
        self._publish_latency = LatencyMeter()
        self._last_publish_at: float | None = None

    @property
    def stats(self) -> dict[str, int]:
        return dict(self._stats)

    async def metrics_snapshot(self, now: float | None = None) -> dict[str, Any]:
        target_id = self._config.target_id
        raw_counts = await self._repository.counts(target_id)
        state_counts = {
            state: int(raw_counts.get(state, 0))
            for state in (
                DeliveryState.PENDING,
                DeliveryState.INFLIGHT,
                DeliveryState.ACKED,
                DeliveryState.DEAD,
            )
        }
        cursors: dict[str, dict[str, int | None]] = {}
        lag = 0
        for source in self._sources:
            key = str(getattr(source, "source_key", "core"))
            cursor: int | None = None
            latest: int | None = None
            try:
                cursor = int(await self._repository.get_cursor(target_id, key))
                latest = int(await source.latest_sequence())
                source_lag = max(0, latest - cursor)
                lag += source_lag
            except Exception:
                source_lag = 0
            cursors[key] = {
                "cursor": cursor,
                "latest": latest,
                "lag": source_lag,
            }
        return {
            "target_id": target_id,
            "state_counts": state_counts,
            "stats": dict(self._stats),
            "error_codes": dict(self._error_codes),
            "publish_latency": self._publish_latency.snapshot(),
            "lag": lag,
            "cursors": cursors,
            "last_publish_at": self._last_publish_at,
            "generated_at": time.time() if now is None else float(now),
        }

    @property
    def repository(self) -> OutboundDeliveryRepository:
        return self._repository

    @property
    def sources(self) -> tuple[Any, ...]:
        return tuple(self._sources)

    async def on_start(self) -> None:
        if self._running:
            return
        await self._repository.ensure_ready()
        self._running = True
        self._accepting = True
        self._task = asyncio.create_task(self._loop())

    async def on_shutdown_begin(self) -> None:
        self._accepting = False

    async def on_stop(self) -> None:
        task = self._task
        self._task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                warning(f"EventReporter loop stopped with error: {exc}")
        try:
            await self.flush(timeout=_STOP_FLUSH_TIMEOUT)
        finally:
            self._running = False
            await self._repository.close()

    async def _loop(self) -> None:
        while self._running:
            try:
                await self.tick(scan_new=self._accepting)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error(f"EventReporter tick failed: {exc}")
            await asyncio.sleep(max(0.01, self._config.poll_interval))

    async def flush(self, *, timeout: float = _STOP_FLUSH_TIMEOUT) -> int:
        """停机前尝试冲刷：扫描一次终态事件并发布到期投递。"""
        deadline = time.monotonic() + max(0.0, timeout)
        published_total = 0
        while True:
            try:
                published_total += await self.tick(scan_new=True)
            except Exception as exc:
                warning(f"EventReporter flush tick failed: {exc}")
                break
            if time.monotonic() >= deadline:
                break
            counts = await self._repository.counts(self._config.target_id)
            if (
                counts.get(DeliveryState.PENDING, 0) == 0
                and counts.get(DeliveryState.INFLIGHT, 0) == 0
            ):
                break
            await asyncio.sleep(_STOP_FLUSH_INTERVAL)
        return published_total

    async def tick(self, *, scan_new: bool = True, now: float | None = None) -> int:
        """执行一轮扫描与投递；返回本轮的投递调用涉及事件数。"""
        current = time.time() if now is None else float(now)
        if scan_new:
            await self._scan_sources(current)
        return await self._publish_due(current)

    async def _scan_sources(self, now: float) -> None:
        target_id = self._config.target_id
        for source in self._sources:
            key = getattr(source, "source_key", "core")
            cursor = await self._repository.get_cursor(target_id, key)
            try:
                events = list(await source.list_after(cursor, 200))
            except Exception as exc:
                self._stats["scan_errors"] += 1
                log_with_context(
                    "WARNING",
                    "outbound source scan failed",
                    {
                        "target_id": target_id,
                        "source_key": key,
                        "error_type": type(exc).__name__,
                    },
                )
                continue
            if not events:
                continue
            self._stats["scanned_events"] += len(events)
            last_sequence = cursor
            for event in events:
                self._events[event.event_id] = event
                last_sequence = max(last_sequence, int(event.sequence))
                await self._repository.create_if_absent(
                    DeliveryRecord(
                        target_id=target_id,
                        event_id=event.event_id,
                        task_id=event.task_id,
                        sequence=int(event.sequence),
                        state=DeliveryState.PENDING,
                        attempt=0,
                        next_retry_at=None,
                        created_at=now,
                        updated_at=now,
                    )
                )
            if last_sequence > cursor:
                await self._repository.set_cursor(target_id, key, last_sequence)

    async def _resolve_event(self, event_id: str) -> OutboundEvent | None:
        cached = self._events.get(event_id)
        if cached is not None:
            return cached
        for source in self._sources:
            getter = getattr(source, "get", None)
            if not callable(getter):
                continue
            try:
                event = cast(OutboundEvent | None, await getter(event_id))
            except Exception:
                event = None
            if event is not None:
                self._events[event_id] = event
                return event
        return None

    async def _publish_due(self, now: float) -> int:
        target_id = self._config.target_id
        claimed = await self._repository.claim_due(
            target_id,
            owner=self._owner,
            now=now,
            lease_ttl=self._config.relay_lease_ttl,
            limit=self._config.batch_max_events,
        )
        if not claimed:
            return 0

        resolved: list[tuple[DeliveryRecord, OutboundEvent]] = []
        for record in claimed:
            event = await self._resolve_event(record.event_id)
            if event is None:
                await self._record_failure(
                    record,
                    code=TargetErrorCode.CLIENT_ERROR,
                    detail="source event is no longer available",
                    now=now,
                )
                continue
            resolved.append((record, event))

        published = 0
        chunks: list[list[tuple[DeliveryRecord, OutboundEvent]]] = []
        current: list[tuple[DeliveryRecord, OutboundEvent]] = []
        current_bytes = 0
        max_bytes = self._config.batch_max_bytes
        for record, event in resolved:
            size = _estimate_size(event)
            if current and (
                len(current) >= self._config.batch_max_events or current_bytes + size > max_bytes
            ):
                chunks.append(current)
                current = []
                current_bytes = 0
            current.append((record, event))
            current_bytes += size
        if current:
            chunks.append(current)

        for chunk in chunks:
            events = [event for _, event in chunk]
            started = time.perf_counter()
            self._stats["publish_calls"] += 1
            self._stats["publish_events"] += len(chunk)
            try:
                result = await self._logical_sink.publish(events, target_id=target_id)
            except Exception as exc:
                result = None
                self._stats["publish_errors"] += 1
                log_with_context(
                    "WARNING",
                    "outbound publish failed",
                    {
                        "target_id": target_id,
                        "event_count": len(chunk),
                        "error_type": type(exc).__name__,
                    },
                )
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            self._publish_latency.record_ms(elapsed_ms)
            self._last_publish_at = now
            await self._apply_result(chunk, result, now)
            published += len(chunk)
        return published

    async def _apply_result(
        self,
        chunk: Sequence[tuple[DeliveryRecord, OutboundEvent]],
        result: Any,
        now: float,
    ) -> None:
        acked_ids = set(getattr(result, "acked_event_ids", ()) or ())
        retryable = dict(getattr(result, "retryable", {}) or {})
        permanent = dict(getattr(result, "permanent", {}) or {})
        if result is None:
            for _record, event in chunk:
                retryable[event.event_id] = TargetErrorCode.NETWORK_ERROR
        if acked_ids:
            for _record, event in chunk:
                if event.event_id in acked_ids:
                    self._events.pop(event.event_id, None)
            self._stats["acked_events"] += sum(
                1 for _record, event in chunk if event.event_id in acked_ids
            )
            await self._repository.mark_acked(self._config.target_id, list(acked_ids), now=now)
        for record, event in chunk:
            if event.event_id in acked_ids:
                continue
            code = permanent.get(event.event_id) or retryable.get(event.event_id)
            if event.event_id in permanent:
                await self._record_failure(
                    record,
                    code=permanent[event.event_id],
                    detail="target rejected event permanently",
                    now=now,
                )
            else:
                detail = "target did not acknowledge event"
                if code is None:
                    code = TargetErrorCode.NETWORK_ERROR
                await self._record_failure(
                    record,
                    code=code,
                    detail=detail,
                    now=now,
                )
            if len(self._events) > 10000:
                # 简单上限保护：被清理的事件按需从 EventStore 回查
                self._events.clear()

    async def _record_failure(
        self,
        record: DeliveryRecord,
        *,
        code: str,
        detail: str,
        now: float,
    ) -> None:
        decision = decide_failure(
            code,
            attempt=record.attempt,
            now=now,
            max_attempts=self._config.retry_max_attempts,
            base_delay=self._config.retry_base_delay,
            max_delay=self._config.retry_max_delay,
            jitter=self._config.retry_jitter,
            detail=detail,
            rng=self._rng,
        )
        if decision.state == DeliveryState.DEAD:
            self._stats["dead_events"] += 1
            await self._repository.mark_dead(
                self._config.target_id,
                record.event_id,
                code=decision.code,
                detail=decision.detail,
                attempt=decision.attempt,
                now=now,
            )
            self._error_codes[decision.code] = (
                self._error_codes.get(decision.code, 0) + 1
            )
            log_with_context(
                "WARNING",
                "outbound event dead-lettered",
                {
                    "target_id": self._config.target_id,
                    "event_id": record.event_id,
                    "task_id": record.task_id,
                    "code": decision.code,
                    "attempt": decision.attempt,
                },
            )
        else:
            assert decision.next_retry_at is not None
            self._stats["retryable_events"] += 1
            self._error_codes[decision.code] = (
                self._error_codes.get(decision.code, 0) + 1
            )
            await self._repository.mark_retryable(
                self._config.target_id,
                record.event_id,
                code=decision.code,
                detail=decision.detail,
                attempt=decision.attempt,
                next_retry_at=decision.next_retry_at,
                now=now,
            )
        self._events.pop(record.event_id, None)

    async def requeue_dead(self, event_id: str, *, now: float | None = None) -> bool:
        return await self._repository.requeue_dead(
            self._config.target_id, event_id, now=time.time() if now is None else now
        )

    async def list_dead(self, *, limit: int = 100) -> list[DeliveryRecord]:
        return await self._repository.list_dead(self._config.target_id, limit=limit)


class _NamedSource:
    def __init__(self, source: EventSource, source_key: str) -> None:
        self._source = source
        self.source_key = source_key

    async def list_after(self, after_sequence: int, limit: int):
        return await self._source.list_after(after_sequence, limit)

    async def latest_sequence(self) -> int:
        return await self._source.latest_sequence()

    async def get(self, event_id: str):
        getter = getattr(self._source, "get", None)
        if callable(getter):
            return await getter(event_id)
        return None
