"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: execution.py
@Description: v2.0 ExecutionReporter：Lease 续期、Checkpoint 上报与 Inventory 上报
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/22
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

from neotask.common.logger import log_with_context
from neotask.contracts.helpenx import HELPENX_META_KEY
from neotask.flow import protocol
from neotask.flow.config import ExecutionConfig
from neotask.flow.errors import InboundErrorCode, InboundValidationError
from neotask.flow.inbound.mapping import decode_message_body
from neotask.models.task import TaskStatus

_ACTIVE_STATUSES = (
    TaskStatus.PENDING,
    TaskStatus.RUNNING,
    TaskStatus.WAITING,
    TaskStatus.PAUSED,
)

_STATUS_TO_INVENTORY = {
    TaskStatus.PENDING: "RUNNING",
    TaskStatus.RUNNING: "RUNNING",
    TaskStatus.WAITING: "WAITING",
    TaskStatus.PAUSED: "PAUSED",
    TaskStatus.SUCCESS: "SUCCEEDED",
    TaskStatus.FAILED: "FAILED",
    TaskStatus.CANCELLED: "CANCELLED",
}

_PAGE_SIZE = 200


def _field(obj: Any, name: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _task_data(task: Any) -> Mapping[str, Any]:
    data = _field(task, "data")
    if isinstance(data, Mapping):
        return data
    if isinstance(data, str) and data:
        try:
            parsed = json.loads(data)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, Mapping) else {}
    return {}


def _assignment_meta(task: Any) -> dict[str, Any] | None:
    meta = _task_data(task).get(HELPENX_META_KEY)
    if not isinstance(meta, Mapping):
        return None
    execution_id = meta.get("execution_id")
    assignment_id = meta.get("assignment_id")
    generation = meta.get("assignment_generation")
    if generation is None:
        generation = meta.get("fencing_token")
    if (
        not isinstance(execution_id, str)
        or not execution_id
        or not isinstance(assignment_id, str)
        or not assignment_id
        or isinstance(generation, bool)
        or not isinstance(generation, int)
        or generation < 1
    ):
        return None
    task_id = _field(task, "task_id") or meta.get("task_id")
    lease_id = meta.get("lease_id")
    return {
        "task_id": str(task_id) if task_id else "",
        "execution_id": execution_id,
        "assignment_id": assignment_id,
        "fencing_token": generation,
        "lease_id": lease_id if isinstance(lease_id, str) and lease_id else "",
        "lease_issued_at": meta.get("lease_issued_at"),
        "lease_expires_at": meta.get("lease_expires_at"),
        "trace_context": meta.get("trace_context"),
    }


def _parse_time(value: Any) -> float | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return float(protocol.parse_utc_epoch(value))
    except ValueError:
        return None


def _epoch(value: Any) -> float | None:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return float(value.timestamp())
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value:
        return _parse_time(value)
    return None


def _bounded_id(value: str) -> str:
    if len(value) <= 256:
        return value
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:32]
    return f"{value[:220]}:{digest}"


def _checkpoint_id(execution_id: str, version: int) -> str:
    return _bounded_id(f"{execution_id}:checkpoint:{version}")


def _resource_id(task_id: str, version: int) -> str:
    return _bounded_id(f"{task_id}:checkpoint:{version}")


@dataclass
class _LeaseState:
    assignment_id: str
    lease_id: str
    fencing_token: int
    execution_id: str
    expires_at: float
    duration: float
    next_renew_at: float
    pending: dict[str, Any] | None = None
    next_attempt_at: float = 0.0
    last_error: str | None = None
    expired: bool = False


@dataclass
class _PendingCheckpoint:
    task_id: str
    version: int
    message_id: str
    payload: dict[str, Any]
    sent_at: float
    attempts: int = 1


class ExecutionReporter:
    """执行面主动端口组件。

    周期扫描本地任务：在租约有效期的 2/3 处发起续期并等待定向响应；
    将已保存的检查点版本上报并等待确认；按周期上送执行状态清单。
    通道故障只记录告警与统计，不影响本地任务执行。
    """

    def __init__(
        self,
        pool: Any,
        config: ExecutionConfig,
        *,
        worker_instance_id: str,
        neotask_instance_id: str | None = None,
        clock: Any = None,
    ) -> None:
        if not isinstance(worker_instance_id, str) or not worker_instance_id:
            raise ValueError("worker_instance_id is required")
        self._pool = pool
        self._config = config
        self._transport = config.transport
        self.worker_instance_id = worker_instance_id
        self.neotask_instance_id = neotask_instance_id or None
        self._clock = clock or time.time
        self._leases: dict[tuple[str, str, int], _LeaseState] = {}
        self._checkpoint_hints: dict[str, int] = {}
        self._reported_checkpoints: dict[str, int] = {}
        self._pending_checkpoints: dict[str, _PendingCheckpoint] = {}
        self._next_inventory_at: float | None = None
        self._task: asyncio.Task | None = None
        self._running = False
        self._event_bus: Any = None
        self._checkpoint_handler: Any = None
        self._stats: dict[str, int] = {
            "lease_requests_sent": 0,
            "lease_retries": 0,
            "lease_accepted": 0,
            "lease_rejected": 0,
            "lease_expired": 0,
            "checkpoints_sent": 0,
            "checkpoints_retried": 0,
            "checkpoints_acked": 0,
            "checkpoints_rejected": 0,
            "inventories_sent": 0,
            "inventory_errors": 0,
            "response_errors": 0,
        }

    @property
    def running(self) -> bool:
        return self._running

    @property
    def stats(self) -> dict[str, int]:
        return dict(self._stats)

    def metrics_snapshot(self, now: float | None = None) -> dict[str, Any]:
        active_leases = sum(1 for state in self._leases.values() if not state.expired)
        expired_leases = sum(1 for state in self._leases.values() if state.expired)
        pending_renewals = sum(
            1
            for state in self._leases.values()
            if not state.expired and state.pending is not None
        )
        return {
            "running": self._running,
            "worker_instance_id": self.worker_instance_id,
            "neotask_instance_id": self.neotask_instance_id,
            "stats": dict(self._stats),
            "active_leases": active_leases,
            "expired_leases": expired_leases,
            "pending_renewals": pending_renewals,
            "pending_checkpoints": len(self._pending_checkpoints),
            "generated_at": time.time() if now is None else float(now),
        }

    @property
    def leases(self) -> Mapping[tuple[str, str, int], _LeaseState]:
        return dict(self._leases)

    async def on_start(self) -> None:
        if self._running:
            return
        self._running = True
        self._subscribe_checkpoints()
        self._task = asyncio.create_task(self._loop())

    async def on_shutdown_begin(self) -> None:
        return None

    async def on_stop(self) -> None:
        self._running = False
        task = self._task
        self._task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                log_with_context(
                    "WARNING",
                    "execution reporter loop stopped with error",
                    {
                        "worker_instance_id": self.worker_instance_id,
                        "error_type": type(exc).__name__,
                    },
                )
        self._unsubscribe_checkpoints()

    def _subscribe_checkpoints(self) -> None:
        bus = getattr(self._pool, "event_bus", None)
        subscribe = getattr(bus, "subscribe", None)
        if not callable(subscribe):
            return
        handler = self._on_checkpointed
        try:
            subscribe("task.checkpointed", handler)
        except Exception as exc:
            log_with_context(
                "WARNING",
                "execution reporter checkpoint subscribe failed",
                {
                    "worker_instance_id": self.worker_instance_id,
                    "error_type": type(exc).__name__,
                },
            )
            return
        self._event_bus = bus
        self._checkpoint_handler = handler

    def _unsubscribe_checkpoints(self) -> None:
        bus = self._event_bus
        handler = self._checkpoint_handler
        self._event_bus = None
        self._checkpoint_handler = None
        unsubscribe = getattr(bus, "unsubscribe", None)
        if callable(unsubscribe) and callable(handler):
            try:
                unsubscribe("task.checkpointed", handler)
            except Exception:
                pass

    def _on_checkpointed(self, event: Any) -> None:
        task_id = getattr(event, "task_id", None)
        data = getattr(event, "data", None)
        if not isinstance(task_id, str) or not task_id or not isinstance(data, Mapping):
            return
        version = data.get("version")
        if isinstance(version, bool) or not isinstance(version, int) or version < 1:
            return
        current = self._checkpoint_hints.get(task_id, 0)
        if version > current:
            self._checkpoint_hints[task_id] = version

    async def _loop(self) -> None:
        while self._running:
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log_with_context(
                    "ERROR",
                    "execution reporter tick failed",
                    {
                        "worker_instance_id": self.worker_instance_id,
                        "error_type": type(exc).__name__,
                    },
                )
            try:
                await asyncio.sleep(max(0.01, self._config.poll_interval_seconds))
            except asyncio.CancelledError:
                raise

    async def tick(self, *, now: float | None = None, force_inventory: bool = False) -> None:
        """执行一轮响应处理、续期、检查点上报与清单上送。"""
        current = float(self._clock() if now is None else now)
        active_tasks = await self._list_tasks(_ACTIVE_STATUSES)
        self._sync_lease_states(active_tasks, current)
        await self._drain_responses(current)
        await self._drive_lease_renewals(current)
        await self._report_checkpoints(active_tasks, current)
        if force_inventory or self._next_inventory_at is None or current >= self._next_inventory_at:
            await self._report_inventory(current)
            self._next_inventory_at = current + self._config.inventory_interval_seconds

    async def _list_tasks(self, statuses: Sequence[TaskStatus] | None) -> list[Any]:
        lifecycle = getattr(self._pool, "_lifecycle", None)
        if lifecycle is None or not callable(getattr(lifecycle, "list_tasks", None)):
            return []
        tasks: list[Any] = []
        limit = self._config.max_scan_tasks
        if statuses is None:
            offset = 0
            while len(tasks) < limit:
                requested = min(_PAGE_SIZE, limit - len(tasks))
                try:
                    batch = await lifecycle.list_tasks(None, requested, offset)
                except Exception as exc:
                    log_with_context(
                        "WARNING",
                        "execution reporter list tasks failed",
                        {
                            "worker_instance_id": self.worker_instance_id,
                            "error_type": type(exc).__name__,
                        },
                    )
                    break
                tasks.extend(batch)
                if len(batch) < requested:
                    break
                offset += len(batch)
            return tasks
        for status in statuses:
            offset = 0
            while len(tasks) < limit:
                requested = min(_PAGE_SIZE, limit - len(tasks))
                try:
                    batch = await lifecycle.list_tasks(status, requested, offset)
                except Exception as exc:
                    log_with_context(
                        "WARNING",
                        "execution reporter list tasks failed",
                        {
                            "worker_instance_id": self.worker_instance_id,
                            "status": status.value,
                            "error_type": type(exc).__name__,
                        },
                    )
                    break
                tasks.extend(batch)
                if len(batch) < requested:
                    break
                offset += len(batch)
        return tasks

    async def _get_task(self, task_id: str) -> Any:
        lifecycle = getattr(self._pool, "_lifecycle", None)
        getter = getattr(lifecycle, "get_task", None)
        if not callable(getter):
            return None
        try:
            return await getter(task_id, refresh=True)
        except TypeError:
            try:
                return await getter(task_id)
            except Exception:
                return None
        except Exception:
            return None

    # ------------------------------------------------------------------
    # 租约续期
    # ------------------------------------------------------------------
    def _sync_lease_states(self, active_tasks: Sequence[Any], now: float) -> None:
        seen: set[tuple[str, str, int]] = set()
        for task in active_tasks:
            meta = _assignment_meta(task)
            if meta is None or not meta["lease_id"]:
                continue
            expires = _parse_time(meta["lease_expires_at"])
            if expires is None:
                continue
            key = (meta["assignment_id"], meta["lease_id"], meta["fencing_token"])
            seen.add(key)
            if key in self._leases:
                continue
            issued = _parse_time(meta["lease_issued_at"])
            if issued is not None and expires > issued:
                duration = expires - issued
                start = issued
            else:
                duration = max(expires - now, 0.1)
                start = now
            self._leases[key] = _LeaseState(
                assignment_id=meta["assignment_id"],
                lease_id=meta["lease_id"],
                fencing_token=meta["fencing_token"],
                execution_id=meta["execution_id"],
                expires_at=expires,
                duration=max(duration, 0.1),
                next_renew_at=start + max(duration, 0.1) * (2.0 / 3.0),
            )
        for key in list(self._leases.keys()):
            if key not in seen:
                self._leases.pop(key, None)

    async def _drive_lease_renewals(self, now: float) -> None:
        retry_delay = self._config.lease_retry_seconds
        for state in list(self._leases.values()):
            if state.expired:
                continue
            if now >= state.expires_at:
                state.expired = True
                state.pending = None
                self._stats["lease_expired"] += 1
                log_with_context(
                    "WARNING",
                    "lease expired without renewal",
                    {
                        "worker_instance_id": self.worker_instance_id,
                        "assignment_id": state.assignment_id,
                        "execution_id": state.execution_id,
                        "lease_id": state.lease_id,
                    },
                )
                continue
            if state.pending is not None:
                if now < state.next_attempt_at:
                    continue
                message_id = f"renew-msg-{uuid.uuid4().hex}"
                try:
                    await self._transport.publish_lease_renewal(
                        state.pending["payload"], message_id=message_id
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    state.last_error = str(exc)
                    state.next_attempt_at = now + retry_delay
                    log_with_context(
                        "WARNING",
                        "lease renewal retry publish failed",
                        {
                            "worker_instance_id": self.worker_instance_id,
                            "assignment_id": state.assignment_id,
                            "execution_id": state.execution_id,
                            "lease_id": state.lease_id,
                            "message_id": message_id,
                            "error_type": type(exc).__name__,
                        },
                    )
                    continue
                state.pending["attempts"] += 1
                state.pending["last_message_id"] = message_id
                state.next_attempt_at = now + retry_delay
                self._stats["lease_retries"] += 1
                continue
            if now < state.next_renew_at:
                continue
            renewal_id = f"renewal-{uuid.uuid4().hex}"
            payload = protocol.build_lease_renewal_payload(
                renewal_id=renewal_id,
                lease_id=state.lease_id,
                assignment_id=state.assignment_id,
                fencing_token=state.fencing_token,
                worker_instance_id=self.worker_instance_id,
                neotask_instance_id=self.neotask_instance_id,
                requested_at=protocol.utc_now_iso(now),
                requested_expires_at=protocol.utc_now_iso(now + state.duration),
            )
            state.pending = {
                "renewal_id": renewal_id,
                "payload": payload,
                "attempts": 0,
                "last_message_id": None,
            }
            message_id = f"renew-msg-{uuid.uuid4().hex}"
            try:
                await self._transport.publish_lease_renewal(payload, message_id=message_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                state.last_error = str(exc)
                state.next_attempt_at = now + retry_delay
                log_with_context(
                    "WARNING",
                    "lease renewal publish failed",
                    {
                        "worker_instance_id": self.worker_instance_id,
                        "assignment_id": state.assignment_id,
                        "execution_id": state.execution_id,
                        "lease_id": state.lease_id,
                        "message_id": message_id,
                        "error_type": type(exc).__name__,
                    },
                )
                continue
            state.pending["attempts"] = 1
            state.pending["last_message_id"] = message_id
            state.next_attempt_at = now + retry_delay
            self._stats["lease_requests_sent"] += 1

    def _find_lease_state(
        self,
        *,
        assignment_id: Any = None,
        lease_id: Any = None,
        fencing_token: Any = None,
        execution_id: Any = None,
        prefer_pending: bool = False,
    ) -> _LeaseState | None:
        candidates: list[_LeaseState] = []
        for state in self._leases.values():
            if (
                isinstance(assignment_id, str)
                and assignment_id
                and state.assignment_id != assignment_id
            ):
                continue
            if isinstance(lease_id, str) and lease_id and state.lease_id != lease_id:
                continue
            if (
                isinstance(execution_id, str)
                and execution_id
                and state.execution_id != execution_id
            ):
                continue
            if (
                isinstance(fencing_token, int)
                and not isinstance(fencing_token, bool)
                and fencing_token > 0
                and state.fencing_token != fencing_token
            ):
                continue
            candidates.append(state)
        if not candidates:
            return None
        if prefer_pending:
            for state in candidates:
                if state.pending is not None:
                    return state
        return candidates[0]

    def _handle_lease_response(self, envelope: Mapping[str, Any], now: float) -> None:
        payload = envelope.get("payload")
        if not isinstance(payload, Mapping):
            raise ValueError("lease response payload must be an object")
        subject = envelope.get("subject")
        lease_id = payload.get("lease_id")
        assignment_id = payload.get("assignment_id") or subject
        fencing_token = payload.get("fencing_token")
        lease_status = payload.get("lease_status")
        if isinstance(lease_id, str) and isinstance(lease_status, str):
            state = self._find_lease_state(
                assignment_id=assignment_id,
                lease_id=lease_id,
                fencing_token=fencing_token,
                prefer_pending=True,
            )
            if state is None:
                return
            expires = _parse_time(payload.get("expires_at"))
            if lease_status == "ACTIVE" and expires is not None and expires > now:
                state.expires_at = expires
                state.duration = max(state.duration, expires - now, 0.1)
                state.next_renew_at = now + max(0.05, (expires - now) * (2.0 / 3.0))
                state.pending = None
                state.next_attempt_at = 0.0
                state.last_error = None
                state.expired = False
                self._stats["lease_accepted"] += 1
            else:
                state.expired = True
                state.pending = None
                state.last_error = lease_status
                self._stats["lease_rejected"] += 1
                log_with_context(
                    "WARNING",
                    "lease renewal not active",
                    {
                        "worker_instance_id": self.worker_instance_id,
                        "assignment_id": state.assignment_id,
                        "execution_id": state.execution_id,
                        "lease_id": state.lease_id,
                        "lease_status": lease_status,
                    },
                )
            return

        context = payload.get("context")
        execution_id = context.get("execution_id") if isinstance(context, Mapping) else None
        state = self._find_lease_state(
            assignment_id=subject,
            execution_id=execution_id,
            prefer_pending=True,
        )
        if state is None:
            return
        state.pending = None
        error_code = str(payload.get("error_code") or "LEASE_RENEWAL_REJECTED")
        classification = payload.get("classification")
        retryable = (
            bool(classification.get("retryable")) if isinstance(classification, Mapping) else False
        )
        state.last_error = error_code
        if retryable and now < state.expires_at:
            state.next_renew_at = now + self._config.lease_retry_seconds
            state.next_attempt_at = 0.0
            return
        state.expired = True
        self._stats["lease_rejected"] += 1
        log_with_context(
            "WARNING",
            "lease renewal rejected",
            {
                "worker_instance_id": self.worker_instance_id,
                "assignment_id": state.assignment_id,
                "execution_id": state.execution_id,
                "lease_id": state.lease_id,
                "error_code": error_code,
            },
        )

    # ------------------------------------------------------------------
    # Checkpoint 上报
    # ------------------------------------------------------------------
    async def _load_checkpoint_record(self, task_id: str, version: int) -> Any:
        lifecycle = getattr(self._pool, "_lifecycle", None)
        repo = getattr(lifecycle, "_checkpoint_repo", None)
        if repo is None:
            return None
        loader = getattr(repo, "load", None)
        if callable(loader):
            try:
                record = await loader(task_id, version)
                if record is not None:
                    return record
            except Exception:
                pass
        latest = getattr(repo, "load_latest", None)
        if callable(latest):
            try:
                record = await latest(task_id)
            except Exception:
                return None
            if record is not None and int(getattr(record, "version", 0) or 0) == version:
                return record
        return None

    async def _report_checkpoints(self, active_tasks: Sequence[Any], now: float) -> None:
        tasks_by_id: dict[str, Any] = {}
        candidates: dict[str, int] = {}
        for task in active_tasks:
            task_id = _field(task, "task_id")
            if not isinstance(task_id, str) or not task_id:
                continue
            tasks_by_id[task_id] = task
            meta = _assignment_meta(task)
            if meta is None:
                continue
            version = int(_field(task, "checkpoint_version", 0) or 0)
            if version > self._reported_checkpoints.get(task_id, 0):
                candidates[task_id] = version

        for task_id, hinted in list(self._checkpoint_hints.items()):
            task = tasks_by_id.get(task_id)
            if task is None:
                task = await self._get_task(task_id)
                if task is None:
                    self._checkpoint_hints.pop(task_id, None)
                    self._pending_checkpoints.pop(task_id, None)
                    continue
                tasks_by_id[task_id] = task
            status = _task_status(task)
            if status is not None and status.is_terminal():
                self._checkpoint_hints.pop(task_id, None)
                self._pending_checkpoints.pop(task_id, None)
                continue
            if _assignment_meta(task) is None:
                self._checkpoint_hints.pop(task_id, None)
                continue
            version = int(_field(task, "checkpoint_version", hinted) or hinted)
            version = max(version, hinted)
            if version > self._reported_checkpoints.get(task_id, 0):
                candidates[task_id] = max(candidates.get(task_id, 0), version)
            self._checkpoint_hints.pop(task_id, None)

        retry_delay = self._config.checkpoint_retry_seconds
        for task_id, version in candidates.items():
            if version <= self._reported_checkpoints.get(task_id, 0):
                continue
            pending = self._pending_checkpoints.get(task_id)
            if pending is not None and pending.version > version:
                continue
            if pending is not None and pending.version == version:
                if now - pending.sent_at < retry_delay:
                    continue
                message_id = f"checkpoint-report-{uuid.uuid4().hex}"
                try:
                    await self._transport.publish_checkpoint(pending.payload, message_id=message_id)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    pending.sent_at = now
                    log_with_context(
                        "WARNING",
                        "checkpoint report retry failed",
                        {
                            "worker_instance_id": self.worker_instance_id,
                            "task_id": task_id,
                            "message_id": message_id,
                            "error_type": type(exc).__name__,
                        },
                    )
                    continue
                pending.message_id = message_id
                pending.sent_at = now
                pending.attempts += 1
                self._stats["checkpoints_retried"] += 1
                continue

            task = tasks_by_id.get(task_id)
            if task is None:
                task = await self._get_task(task_id)
            if task is None:
                continue
            meta = _assignment_meta(task)
            if meta is None:
                continue
            record = await self._load_checkpoint_record(task_id, version)
            created_at = None
            if record is not None:
                created = _epoch(getattr(record, "created_at", None))
                if created is not None:
                    created_at = protocol.utc_now_iso(created)
            payload = protocol.build_checkpoint_payload(
                checkpoint_id=_checkpoint_id(meta["execution_id"], version),
                execution_id=meta["execution_id"],
                assignment_id=meta["assignment_id"],
                fencing_token=meta["fencing_token"],
                sequence=version,
                state_version=version,
                resource={
                    "resource_id": _resource_id(meta["task_id"], version),
                    "resource_type": "OTHER",
                    "resource_version": str(version),
                    "media_type": "application/json",
                },
                created_at=created_at or protocol.utc_now_iso(now),
                trace_context=(
                    meta["trace_context"] if isinstance(meta["trace_context"], Mapping) else None
                ),
            )
            message_id = f"checkpoint-report-{uuid.uuid4().hex}"
            pending = _PendingCheckpoint(
                task_id=task_id,
                version=version,
                message_id=message_id,
                payload=payload,
                sent_at=now,
                attempts=1,
            )
            self._pending_checkpoints[task_id] = pending
            try:
                await self._transport.publish_checkpoint(payload, message_id=message_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log_with_context(
                    "WARNING",
                    "checkpoint report publish failed",
                    {
                        "worker_instance_id": self.worker_instance_id,
                        "task_id": task_id,
                        "execution_id": meta["execution_id"],
                        "assignment_id": meta["assignment_id"],
                        "message_id": message_id,
                        "error_type": type(exc).__name__,
                    },
                )
                continue
            self._stats["checkpoints_sent"] += 1

    def _handle_checkpoint_ack(self, envelope: Mapping[str, Any]) -> None:
        payload = envelope.get("payload")
        if not isinstance(payload, Mapping):
            raise ValueError("checkpoint ack payload must be an object")
        report_id = payload.get("report_id")
        checkpoint_id = payload.get("checkpoint_id")
        status = payload.get("status")
        pending: _PendingCheckpoint | None = None
        if isinstance(report_id, str) and report_id:
            for item in self._pending_checkpoints.values():
                if item.message_id == report_id:
                    pending = item
                    break
        if pending is None and isinstance(checkpoint_id, str) and checkpoint_id:
            for item in self._pending_checkpoints.values():
                if item.payload.get("checkpoint_id") == checkpoint_id:
                    pending = item
                    break
        if pending is None:
            return
        self._pending_checkpoints.pop(pending.task_id, None)
        if status == "ACCEPTED":
            current = self._reported_checkpoints.get(pending.task_id, 0)
            self._reported_checkpoints[pending.task_id] = max(current, pending.version)
            self._stats["checkpoints_acked"] += 1
            return
        error_doc = payload.get("error")
        code = error_doc.get("error_code") if isinstance(error_doc, Mapping) else None
        current = self._reported_checkpoints.get(pending.task_id, 0)
        self._reported_checkpoints[pending.task_id] = max(current, pending.version)
        self._stats["checkpoints_rejected"] += 1
        log_with_context(
            "WARNING",
            "checkpoint report rejected",
            {
                "worker_instance_id": self.worker_instance_id,
                "task_id": pending.task_id,
                "checkpoint_id": pending.payload.get("checkpoint_id"),
                "message_id": pending.message_id,
                "error_code": code,
            },
        )

    # ------------------------------------------------------------------
    # 响应消费
    # ------------------------------------------------------------------
    async def _drain_responses(self, now: float) -> None:
        try:
            messages = await self._transport.receive_responses(
                max_messages=self._config.response_batch_size,
                block_seconds=self._config.response_block_seconds,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._stats["response_errors"] += 1
            log_with_context(
                "WARNING",
                "execution receive responses failed",
                {
                    "worker_instance_id": self.worker_instance_id,
                    "error_type": type(exc).__name__,
                },
            )
            return
        for message in messages:
            try:
                document = decode_message_body(message.body)
            except InboundValidationError as exc:
                self._stats["response_errors"] += 1
                await self._safe_dead_letter(message, exc.code, str(exc))
                continue
            if not isinstance(document, Mapping):
                self._stats["response_errors"] += 1
                await self._safe_dead_letter(
                    message, InboundErrorCode.SCHEMA_INVALID, "response envelope must be an object"
                )
                continue
            message_type = document.get("message_type")
            if message_type not in (
                protocol.TYPE_LEASE_RENEWED,
                protocol.TYPE_CHECKPOINT_ACK,
            ):
                self._stats["response_errors"] += 1
                await self._safe_dead_letter(
                    message,
                    InboundErrorCode.SCHEMA_INVALID,
                    f"unexpected response message_type: {message_type}",
                )
                continue
            try:
                if message_type == protocol.TYPE_LEASE_RENEWED:
                    self._handle_lease_response(document, now)
                else:
                    self._handle_checkpoint_ack(document)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._stats["response_errors"] += 1
                log_with_context(
                    "WARNING",
                    "execution response handling failed",
                    {
                        "worker_instance_id": self.worker_instance_id,
                        "message_id": getattr(message, "delivery_id", ""),
                        "error_type": type(exc).__name__,
                    },
                )
                continue
            try:
                await self._transport.ack_response(message)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._stats["response_errors"] += 1
                log_with_context(
                    "WARNING",
                    "execution response ack failed",
                    {
                        "worker_instance_id": self.worker_instance_id,
                        "message_id": getattr(message, "delivery_id", ""),
                        "error_type": type(exc).__name__,
                    },
                )

    async def _safe_dead_letter(self, message: Any, error_code: str, detail: str) -> None:
        try:
            await self._transport.dead_letter_response(
                message, error_code=error_code, detail=detail[:2048]
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log_with_context(
                "WARNING",
                "execution reporter dead letter failed",
                {
                    "worker_instance_id": self.worker_instance_id,
                    "delivery_id": getattr(message, "delivery_id", ""),
                    "error_type": type(exc).__name__,
                },
            )

    # ------------------------------------------------------------------
    # Inventory 上报
    # ------------------------------------------------------------------
    async def _report_inventory(self, now: float) -> None:
        tasks = await self._list_tasks(None)
        entries: list[dict[str, Any]] = []
        seen_assignments: set[str] = set()
        window = self._config.terminal_inventory_window_seconds
        for task in tasks:
            meta = _assignment_meta(task)
            if meta is None:
                continue
            status = _task_status(task)
            if status is None:
                continue
            state = _STATUS_TO_INVENTORY.get(status)
            if state is None:
                continue
            if status.is_terminal():
                if window <= 0:
                    continue
                completed = _epoch(_field(task, "completed_at"))
                if completed is not None and now - completed > window:
                    continue
            assignment_id = meta["assignment_id"]
            if assignment_id in seen_assignments:
                continue
            seen_assignments.add(assignment_id)
            entry: dict[str, Any] = {
                "task_id": meta["task_id"],
                "execution_id": meta["execution_id"],
                "assignment_id": assignment_id,
                "fencing_token": meta["fencing_token"],
                "state": state,
                "updated_at": protocol.utc_now_iso(now),
            }
            version = int(_field(task, "checkpoint_version", 0) or 0)
            if version > 0:
                entry["checkpoint_id"] = _checkpoint_id(meta["execution_id"], version)
            entries.append(entry)
            if len(entries) >= self._config.max_inventory_entries:
                break
        inventory_id = _bounded_id(f"inventory-{self.worker_instance_id}-{uuid.uuid4().hex[:12]}")
        try:
            payload = protocol.build_inventory_payload(
                inventory_id=inventory_id,
                worker_instance_id=self.worker_instance_id,
                neotask_instance_id=self.neotask_instance_id,
                reported_at=protocol.utc_now_iso(now),
                executions=entries,
            )
            await self._transport.publish_inventory(payload)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._stats["inventory_errors"] += 1
            log_with_context(
                "WARNING",
                "execution inventory report failed",
                {
                    "worker_instance_id": self.worker_instance_id,
                    "inventory_id": inventory_id,
                    "error_type": type(exc).__name__,
                },
            )
            return
        self._stats["inventories_sent"] += 1


def _task_status(task: Any) -> TaskStatus | None:
    status = _field(task, "status")
    if isinstance(status, TaskStatus):
        return status
    if status is None:
        return None
    try:
        return TaskStatus.from_value(status)
    except Exception:
        return None
