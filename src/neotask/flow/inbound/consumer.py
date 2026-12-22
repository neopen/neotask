"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: consumer.py
@Description: v2.0 TaskConsumer：入站授权派发/控制命令消费与确认
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Mapping, Sequence

from neotask.common.exceptions import (
    IdempotencyConflictError,
    TaskAlreadyExistsError,
)
from neotask.common.logger import (
    error,
    log_with_context,
    warning,
)
from neotask.contracts.helpenx import HELPENX_META_KEY
from neotask.flow import protocol
from neotask.flow.config import InboundConfig
from neotask.flow.errors import InboundErrorCode, InboundValidationError
from neotask.flow.inbound.mapping import (
    build_submit_kwargs,
    classify_submit_exception,
    decode_message_body,
    validate_envelope,
)
from neotask.flow.metrics import LatencyMeter
from neotask.flow.models import SourceMessage
from neotask.models.task import TaskStatus


def _meta_from_task(task: Any) -> Mapping[str, Any]:
    data = task.get("data") if isinstance(task, Mapping) else getattr(task, "data", None)
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except json.JSONDecodeError:
            data = None
    if isinstance(data, Mapping):
        meta = data.get(HELPENX_META_KEY)
        if isinstance(meta, Mapping):
            return meta
    return {}


class TaskConsumer:
    """池组件：从 ``TaskSource`` 拉取、校验并提交/控制本地任务。"""

    def __init__(
        self,
        pool: Any,
        config: InboundConfig,
        *,
        worker_id: str | None = None,
        worker_instance_id: str | None = None,
        neotask_instance_id: str | None = None,
        supported_capabilities: Sequence[str] | None = None,
        now_fn: Any = None,
        retry_base_delay: float = 0.5,
    ) -> None:
        self._pool = pool
        self._config = config
        self._source = config.source
        self.worker_id = worker_id
        self.worker_instance_id = worker_instance_id or getattr(
            config.source, "worker_instance_id", None
        )
        self.neotask_instance_id = neotask_instance_id
        self.supported_capabilities = (
            tuple(supported_capabilities) if supported_capabilities is not None else None
        )
        self._now = now_fn or time.time
        self._retry_base_delay = max(0.0, float(retry_base_delay))
        self._task: asyncio.Task | None = None
        self._running = False
        self._accepting = True
        self._idle_delay = 0.05
        self._stats: dict[str, int] = {
            "received": 0,
            "acked": 0,
            "retried": 0,
            "dead_lettered": 0,
            "submitted": 0,
            "rejected": 0,
            "controls": 0,
            "deduplicated": 0,
            "receive_errors": 0,
            "persist_errors": 0,
        }
        self._dead_letter_by_reason: dict[str, int] = {}
        self._rejected_by_code: dict[str, int] = {}
        self._control_rejections_by_code: dict[str, int] = {}
        self._persist_latency = LatencyMeter()
        self._ack_latency = LatencyMeter()

    @property
    def running(self) -> bool:
        return self._running

    @property
    def stats(self) -> dict[str, int]:
        return dict(self._stats)

    def metrics_snapshot(self, now: float | None = None) -> dict[str, Any]:
        stats = dict(self._stats)
        unacked = max(
            0, stats["received"] - stats["acked"] - stats["dead_lettered"]
        )
        return {
            "running": self._running,
            "stats": stats,
            "unacked": unacked,
            "dead_letter_by_reason": dict(self._dead_letter_by_reason),
            "rejected_by_code": dict(self._rejected_by_code),
            "control_rejections_by_code": dict(self._control_rejections_by_code),
            "persist_latency": self._persist_latency.snapshot(),
            "ack_latency": self._ack_latency.snapshot(),
        }

    async def on_start(self) -> None:
        if self._running:
            return
        self._running = True
        self._accepting = True
        self._task = asyncio.create_task(self._loop())

    async def on_shutdown_begin(self) -> None:
        self._accepting = False

    async def on_stop(self) -> None:
        self._accepting = False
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
                warning(f"TaskConsumer loop stopped with error: {exc}")

    async def _loop(self) -> None:
        while self._running:
            if not self._accepting:
                await asyncio.sleep(self._idle_delay)
                continue
            try:
                messages = await self._source.receive(
                    max_messages=self._config.batch_size,
                    block_seconds=self._config.block_seconds,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._stats["receive_errors"] += 1
                log_with_context(
                    "WARNING",
                    "inbound receive failed",
                    {
                        "worker_instance_id": self.worker_instance_id,
                        "error_type": type(exc).__name__,
                    },
                )
                await asyncio.sleep(max(self._idle_delay, 0.2))
                continue
            if not messages:
                await asyncio.sleep(self._idle_delay)
                continue
            for message in messages:
                if not self._accepting:
                    break
                try:
                    await self.process_message(message)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    error(f"TaskConsumer message processing failed: {exc}")
                    await self._retry_message(message)

    async def process_message(self, message: SourceMessage) -> bool:
        """处理单条消息；返回该消息是否被确认。"""
        self._stats["received"] += 1
        note = getattr(self._source, "note_delivery", None)
        delivery_count = int(note(message)) if callable(note) else 1
        try:
            document = decode_message_body(message.body)
        except InboundValidationError as exc:
            await self._dead_letter(message, exc.code, str(exc))
            return False
        if not isinstance(document, Mapping):
            await self._dead_letter(
                message,
                InboundErrorCode.SCHEMA_INVALID,
                "envelope must be a JSON object",
            )
            return False

        message_type = document.get("message_type")
        if message_type in (
            protocol.TYPE_EXECUTION_ASSIGN,
            protocol.TYPE_EXECUTION_CANCEL,
            protocol.TYPE_EXECUTION_PAUSE,
            protocol.TYPE_EXECUTION_RESUME,
        ) and ("payload" in document or "topic" in document):
            return await self._process_neoframe(message, document, delivery_count)
        return await self._process_generic(message, document, delivery_count)

    # ------------------------------------------------------------------
    # NeoFlow 信封（message_id/message_type/subject/payload/headers）
    # ------------------------------------------------------------------
    async def _process_neoframe(
        self,
        message: SourceMessage,
        envelope: Mapping[str, Any],
        delivery_count: int,
    ) -> bool:
        message_type = str(envelope.get("message_type"))
        message_id = str(envelope.get("message_id") or message.delivery_id)
        if envelope.get("payload_error"):
            await self._dead_letter(
                message,
                InboundErrorCode.SCHEMA_INVALID,
                str(envelope["payload_error"]),
                context={"message_id": message_id},
            )
            return False
        payload = envelope.get("payload")
        if not isinstance(payload, Mapping):
            await self._dead_letter(
                message,
                InboundErrorCode.SCHEMA_INVALID,
                "NeoFlow envelope payload must be a JSON object",
                context={"message_id": message_id},
            )
            return False
        if message_type == protocol.TYPE_EXECUTION_ASSIGN:
            return await self._handle_assignment(
                message, payload, delivery_count, message_id=message_id
            )
        return await self._handle_control(
            message, message_type, payload, delivery_count, message_id=message_id
        )

    async def _handle_assignment(
        self,
        message: SourceMessage,
        payload: Mapping[str, Any],
        delivery_count: int,
        *,
        message_id: str = "",
    ) -> bool:
        effective_message_id = message_id or message.delivery_id
        try:
            dispatch = protocol.parse_assignment_dispatch(
                payload,
                worker_id=self.worker_id,
                worker_instance_id=self.worker_instance_id,
                neotask_instance_id=self.neotask_instance_id,
                supported_capabilities=self.supported_capabilities,
                now=float(self._now()),
            )
        except protocol.AssignmentError as exc:
            await self._reject_assignment(payload, exc.rejection_code, str(exc))
            await self._dead_letter(
                message,
                exc.rejection_code,
                str(exc),
                context={"message_id": effective_message_id},
            )
            return False

        try:
            kwargs = dispatch.submit_kwargs()
        except protocol.AssignmentError as exc:
            await self._reject_assignment(payload, exc.rejection_code, str(exc))
            await self._dead_letter(
                message,
                exc.rejection_code,
                str(exc),
                context={
                    "message_id": effective_message_id,
                    "task_id": dispatch.task_id,
                    "assignment_id": dispatch.assignment_id,
                    "execution_id": dispatch.execution_id,
                },
            )
            return False

        existing_task = await self._get_task(dispatch.task_id)
        persist_start = time.perf_counter()
        try:
            await self._pool.submit_async(**kwargs)
        except TaskAlreadyExistsError:
            persist_ms = (time.perf_counter() - persist_start) * 1000.0
            self._persist_latency.record_ms(persist_ms)
            self._stats["deduplicated"] += 1
            await self._publish_assignment_ack(dispatch, "ACCEPTED")
            log_with_context(
                "INFO",
                "inbound assignment duplicate",
                {
                    "message_id": effective_message_id,
                    "task_id": dispatch.task_id,
                    "assignment_id": dispatch.assignment_id,
                    "execution_id": dispatch.execution_id,
                    "worker_instance_id": self.worker_instance_id,
                    "persist_ms": round(persist_ms, 3),
                },
            )
            await self._ack(message)
            return True
        except IdempotencyConflictError as exc:
            persist_ms = (time.perf_counter() - persist_start) * 1000.0
            self._persist_latency.record_ms(persist_ms)
            self._stats["persist_errors"] += 1
            await self._reject_assignment(payload, InboundErrorCode.IDEMPOTENCY_CONFLICT, str(exc))
            await self._dead_letter(
                message,
                InboundErrorCode.IDEMPOTENCY_CONFLICT,
                str(exc),
                context={
                    "message_id": effective_message_id,
                    "task_id": dispatch.task_id,
                    "assignment_id": dispatch.assignment_id,
                    "execution_id": dispatch.execution_id,
                },
            )
            return False
        except Exception as exc:
            persist_ms = (time.perf_counter() - persist_start) * 1000.0
            self._persist_latency.record_ms(persist_ms)
            self._stats["persist_errors"] += 1
            disposition = classify_submit_exception(exc)
            if not disposition.retryable:
                code = disposition.error_code or protocol.REJECT_INVALID_TASK
                await self._reject_assignment(payload, code, str(exc))
                if disposition.dead_letter:
                    await self._dead_letter(
                        message,
                        code,
                        str(exc),
                        context={
                            "message_id": effective_message_id,
                            "task_id": dispatch.task_id,
                            "assignment_id": dispatch.assignment_id,
                            "execution_id": dispatch.execution_id,
                        },
                    )
                else:
                    await self._ack(message)
                return False
            if delivery_count >= self._config.control_retry_max_attempts:
                await self._reject_assignment(payload, protocol.REJECT_CAPACITY_EXCEEDED, str(exc))
                await self._dead_letter(
                    message,
                    InboundErrorCode.INBOUND_RETRY_EXHAUSTED,
                    str(exc),
                    context={
                        "message_id": effective_message_id,
                        "task_id": dispatch.task_id,
                        "assignment_id": dispatch.assignment_id,
                        "execution_id": dispatch.execution_id,
                    },
                )
                return False
            await self._retry_message(message, delivery_count)
            return False

        persist_ms = (time.perf_counter() - persist_start) * 1000.0
        self._persist_latency.record_ms(persist_ms)
        log_context = {
            "message_id": effective_message_id,
            "task_id": dispatch.task_id,
            "assignment_id": dispatch.assignment_id,
            "execution_id": dispatch.execution_id,
            "worker_instance_id": self.worker_instance_id,
            "delivery_count": delivery_count,
            "persist_ms": round(persist_ms, 3),
        }
        if existing_task is not None:
            self._stats["deduplicated"] += 1
            log_with_context("INFO", "inbound assignment duplicate", log_context)
        else:
            self._stats["submitted"] += 1
            log_with_context("INFO", "inbound assignment accepted", log_context)
        await self._publish_assignment_ack(dispatch, "ACCEPTED")
        await self._ack(message)
        return True

    async def _reject_assignment(
        self,
        payload: Mapping[str, Any],
        rejection_code: str,
        rejection_message: str,
    ) -> None:
        assignment = payload.get("assignment") if isinstance(payload, Mapping) else None
        if not isinstance(assignment, Mapping):
            return
        assignment_id = assignment.get("assignment_id")
        lease = assignment.get("lease")
        fence = lease.get("fencing_token") if isinstance(lease, Mapping) else None
        target = assignment.get("target")
        worker_instance_id = (
            target.get("worker_instance_id")
            if isinstance(target, Mapping)
            else self.worker_instance_id
        )
        if (
            not isinstance(assignment_id, str)
            or not assignment_id
            or isinstance(fence, bool)
            or not isinstance(fence, int)
            or fence < 1
            or not isinstance(worker_instance_id, str)
            or not worker_instance_id
        ):
            return
        self._rejected_by_code[rejection_code] = (
            self._rejected_by_code.get(rejection_code, 0) + 1
        )
        publisher = getattr(self._source, "publish_assignment_rejection", None)
        if not callable(publisher):
            return
        try:
            await publisher(
                assignment_id=assignment_id,
                worker_instance_id=worker_instance_id,
                fencing_token=fence,
                rejection_code=rejection_code,
                rejection_message=rejection_message,
            )
        except Exception as exc:
            warning(f"publish assignment rejection failed: {exc}")
        self._stats["rejected"] += 1

    async def _publish_assignment_ack(self, dispatch: Any, status: str) -> None:
        publisher = getattr(self._source, "publish_assignment_ack", None)
        if not callable(publisher):
            return
        try:
            await publisher(dispatch, status=status)
        except Exception as exc:
            warning(f"publish assignment ack failed: {exc}")

    # ------------------------------------------------------------------
    # NeoFlow 控制命令
    # ------------------------------------------------------------------
    async def _handle_control(
        self,
        message: SourceMessage,
        message_type: str,
        payload: Mapping[str, Any],
        delivery_count: int,
        *,
        message_id: str = "",
    ) -> bool:
        effective_message_id = message_id or message.delivery_id
        control_id = payload.get("control_id")
        command_type = payload.get("command_type")
        target = payload.get("target")
        if (
            not isinstance(control_id, str)
            or not control_id
            or not isinstance(command_type, str)
            or not isinstance(target, Mapping)
        ):
            await self._dead_letter(
                message,
                InboundErrorCode.SCHEMA_INVALID,
                "control request requires control_id/command_type/target",
                context={"message_id": effective_message_id},
            )
            return False
        subject_type = str(target.get("subject_type") or "EXECUTION")
        subject_id = str(target.get("subject_id") or target.get("execution_id") or "")
        if not subject_id:
            await self._dead_letter(
                message,
                InboundErrorCode.SCHEMA_INVALID,
                "control request target.subject_id is required",
                context={"message_id": effective_message_id, "control_id": control_id},
            )
            return False

        apply_deadline = payload.get("apply_deadline_at")
        if apply_deadline is not None:
            try:
                if protocol.parse_utc_epoch(apply_deadline) <= float(self._now()):
                    await self._control_ack(
                        control_id,
                        subject_type,
                        subject_id,
                        accepted=False,
                        rejection_code="INVALID_STATE",
                        rejection_message="control apply deadline passed",
                    )
                    await self._ack(message)
                    return True
            except ValueError:
                await self._dead_letter(
                    message,
                    InboundErrorCode.SCHEMA_INVALID,
                    "control apply_deadline_at is invalid",
                    context={
                        "message_id": effective_message_id,
                        "control_id": str(control_id),
                    },
                )
                return False

        expected_command = {
            protocol.TYPE_EXECUTION_CANCEL: "CANCEL",
            protocol.TYPE_EXECUTION_PAUSE: "PAUSE",
            protocol.TYPE_EXECUTION_RESUME: "RESUME",
        }.get(message_type)
        if expected_command is None or command_type != expected_command:
            await self._control_ack(
                control_id,
                subject_type,
                subject_id,
                accepted=False,
                rejection_code="INVALID_COMMAND",
                rejection_message="message type and command_type disagree",
            )
            await self._dead_letter(
                message,
                InboundErrorCode.SCHEMA_INVALID,
                "message type and command_type disagree",
                context={
                    "message_id": effective_message_id,
                    "control_id": str(control_id),
                    "subject_id": subject_id,
                },
            )
            return False

        target_worker_instance = target.get("worker_instance_id")
        if (
            self.worker_instance_id
            and target_worker_instance not in (None, "")
            and target_worker_instance != self.worker_instance_id
        ):
            await self._control_ack(
                control_id,
                subject_type,
                subject_id,
                accepted=False,
                rejection_code="INVALID_TARGET",
                rejection_message="worker_instance_id does not match target",
            )
            await self._ack(message)
            return True

        if command_type not in ("CANCEL", "PAUSE", "RESUME"):
            rejection_code = "UNSUPPORTED_COMMAND"
            await self._control_ack(
                control_id,
                subject_type,
                subject_id,
                accepted=False,
                rejection_code=rejection_code,
                rejection_message=(f"task-level {command_type} is not supported by NeoTask 2.0"),
            )
            await self._ack(message)
            self._stats["controls"] += 1
            return True

        task_id = target.get("task_id")
        if not isinstance(task_id, str) or not task_id:
            await self._control_ack(
                control_id,
                subject_type,
                subject_id,
                accepted=False,
                rejection_code="INVALID_TARGET",
                rejection_message=f"{command_type.lower()} requires target.task_id",
            )
            await self._ack(message)
            return True

        task = await self._get_task(task_id)
        if task is None:
            await self._control_ack(
                control_id,
                subject_type,
                subject_id,
                accepted=False,
                rejection_code="TARGET_NOT_FOUND",
                rejection_message="task not found",
            )
            await self._ack(message)
            return True

        meta = _meta_from_task(task)
        request_assignment = payload.get("assignment_id")
        request_fence = payload.get("fencing_token")
        if not self._assignment_matches(meta, request_assignment, request_fence):
            await self._control_ack(
                control_id,
                subject_type,
                subject_id,
                accepted=False,
                rejection_code="INVALID_TARGET",
                rejection_message="assignment_id/fencing_token does not match task",
            )
            await self._ack(message)
            return True

        status = task.get("status") if isinstance(task, Mapping) else getattr(task, "status", None)
        if isinstance(status, TaskStatus):
            terminal = status.is_terminal()
            status_text = status.value
        else:
            status_text = str(status).lower()
            terminal = status_text in ("success", "failed", "cancelled")
        if terminal:
            await self._control_ack(control_id, subject_type, subject_id, accepted=True)
            await self._control_result(
                control_id,
                subject_type,
                subject_id,
                "NOT_APPLICABLE",
                "task is already terminal",
            )
            await self._ack(message)
            self._stats["controls"] += 1
            return True
        if command_type == "PAUSE" and status_text == TaskStatus.PAUSED.value:
            await self._control_ack(control_id, subject_type, subject_id, accepted=True)
            await self._control_result(
                control_id, subject_type, subject_id, "COMPLETED", "task already paused"
            )
            await self._ack(message)
            self._stats["controls"] += 1
            return True
        if command_type == "RESUME" and status_text != TaskStatus.PAUSED.value:
            await self._control_ack(control_id, subject_type, subject_id, accepted=True)
            await self._control_result(
                control_id,
                subject_type,
                subject_id,
                "NOT_APPLICABLE",
                f"task is {status_text}",
            )
            await self._ack(message)
            self._stats["controls"] += 1
            return True

        if command_type == "CANCEL":
            handler, verb, result_message = self._pool.cancel_async, "cancelled", "task cancelled"
        elif command_type == "PAUSE":
            handler, verb, result_message = self._pool.pause_task_async, "paused", "task paused"
        else:
            handler, verb, result_message = self._pool.resume_task_async, "resumed", "task resumed"
        try:
            applied = bool(await handler(task_id))
        except Exception as exc:
            if delivery_count >= self._config.control_retry_max_attempts:
                await self._control_ack(
                    control_id,
                    subject_type,
                    subject_id,
                    accepted=False,
                    rejection_code="INTERNAL_ERROR",
                    rejection_message=str(exc),
                )
                await self._dead_letter(message, InboundErrorCode.INBOUND_RETRY_EXHAUSTED, str(exc))
                return False
            await self._retry_message(message, delivery_count)
            return False
        if not applied:
            await self._control_ack(
                control_id,
                subject_type,
                subject_id,
                accepted=False,
                rejection_code="INVALID_STATE",
                rejection_message=f"task could not be {verb} in its current state",
            )
            await self._ack(message)
            return True
        await self._control_ack(control_id, subject_type, subject_id, accepted=True)
        await self._control_result(
            control_id, subject_type, subject_id, "COMPLETED", result_message
        )
        self._stats["controls"] += 1
        log_with_context(
            "INFO",
            "inbound control applied",
            {
                "message_id": effective_message_id,
                "control_id": control_id,
                "command_type": command_type,
                "task_id": task_id,
                "assignment_id": request_assignment,
                "execution_id": subject_id if subject_type == "EXECUTION" else "",
                "worker_instance_id": self.worker_instance_id,
            },
        )
        await self._ack(message)
        return True

    @staticmethod
    def _assignment_matches(
        meta: Mapping[str, Any],
        request_assignment: Any,
        request_fence: Any,
    ) -> bool:
        if not isinstance(request_assignment, str) or not request_assignment:
            return False
        if isinstance(request_fence, bool) or not isinstance(request_fence, int):
            return False
        local_assignment = meta.get("assignment_id")
        local_fence = meta.get("assignment_generation")
        return local_assignment == request_assignment and local_fence == request_fence

    async def _control_ack(
        self,
        control_id: str,
        subject_type: str,
        subject_id: str,
        *,
        accepted: bool,
        rejection_code: str | None = None,
        rejection_message: str | None = None,
    ) -> None:
        if not accepted and rejection_code:
            self._control_rejections_by_code[rejection_code] = (
                self._control_rejections_by_code.get(rejection_code, 0) + 1
            )
            log_with_context(
                "WARNING",
                "inbound control rejected",
                {
                    "control_id": control_id,
                    "subject_type": subject_type,
                    "subject_id": subject_id,
                    "rejection_code": rejection_code,
                    "worker_instance_id": self.worker_instance_id,
                },
            )
        publisher = getattr(self._source, "publish_control_ack", None)
        if not callable(publisher):
            return
        try:
            await publisher(
                control_id=control_id,
                subject_type=subject_type,
                subject_id=subject_id,
                accepted=accepted,
                rejection_code=rejection_code,
                rejection_message=rejection_message,
            )
        except Exception as exc:
            warning(f"publish control ack failed: {exc}")

    async def _control_result(
        self,
        control_id: str,
        subject_type: str,
        subject_id: str,
        result_status: str,
        result_message: str,
    ) -> None:
        publisher = getattr(self._source, "publish_control_result", None)
        if not callable(publisher):
            return
        try:
            await publisher(
                control_id=control_id,
                subject_type=subject_type,
                subject_id=subject_id,
                result_status=result_status,
                result_message=result_message,
            )
        except Exception as exc:
            warning(f"publish control result failed: {exc}")

    async def _get_task(self, task_id: str) -> Any:
        getter = getattr(self._pool, "_lifecycle", None)
        if getter is not None:
            try:
                task = await getter.get_task(task_id, refresh=True)
            except Exception:
                task = None
            if task is not None:
                return task
        summary = await self._pool.get_task_async(task_id)
        return summary

    # ------------------------------------------------------------------
    # C1 通用入站信封（task.submit / control.*）
    # ------------------------------------------------------------------
    async def _process_generic(
        self,
        message: SourceMessage,
        document: Mapping[str, Any],
        delivery_count: int,
    ) -> bool:
        message_id = message.delivery_id
        try:
            envelope = validate_envelope(document)
            message_id = envelope.message_id
            if envelope.message_type == "task.submit":
                kwargs = build_submit_kwargs(
                    envelope.task or {}, idempotency_key=envelope.idempotency_key
                )
                persist_start = time.perf_counter()
                try:
                    await self._pool.submit_async(**kwargs)
                except TaskAlreadyExistsError:
                    persist_ms = (time.perf_counter() - persist_start) * 1000.0
                    self._persist_latency.record_ms(persist_ms)
                    self._stats["deduplicated"] += 1
                    log_with_context(
                        "INFO",
                        "inbound task duplicate",
                        {
                            "message_id": message_id,
                            "task_id": kwargs.get("task_id") or "",
                            "worker_instance_id": self.worker_instance_id,
                            "persist_ms": round(persist_ms, 3),
                        },
                    )
                    await self._ack(message)
                    return True
                persist_ms = (time.perf_counter() - persist_start) * 1000.0
                self._persist_latency.record_ms(persist_ms)
                self._stats["submitted"] += 1
                log_with_context(
                    "INFO",
                    "inbound task accepted",
                    {
                        "message_id": message_id,
                        "task_id": kwargs.get("task_id") or "",
                        "worker_instance_id": self.worker_instance_id,
                        "persist_ms": round(persist_ms, 3),
                    },
                )
                await self._ack(message)
                return True
            control = envelope.control or {}
            if envelope.message_type == "control.cancel":
                task_id = str(control["task_id"])
                cancelled = await self._pool.cancel_async(task_id)
                log_with_context(
                    "INFO",
                    "inbound generic control applied",
                    {
                        "message_id": message_id,
                        "task_id": task_id,
                        "command_type": "cancel",
                        "cancelled": bool(cancelled),
                    },
                )
                await self._ack(message)
                return True
            if envelope.message_type == "control.pause":
                control_task_id = control.get("task_id")
                if isinstance(control_task_id, str) and control_task_id:
                    await self._pool.pause_task_async(control_task_id)
                else:
                    await self._pool.pause_async()
                log_with_context(
                    "INFO",
                    "inbound generic control applied",
                    {
                        "message_id": message_id,
                        "task_id": control_task_id if isinstance(control_task_id, str) else "",
                        "command_type": "pause",
                    },
                )
                await self._ack(message)
                return True
            if envelope.message_type == "control.resume":
                control_task_id = control.get("task_id")
                if isinstance(control_task_id, str) and control_task_id:
                    await self._pool.resume_task_async(control_task_id)
                else:
                    await self._pool.resume_async()
                log_with_context(
                    "INFO",
                    "inbound generic control applied",
                    {
                        "message_id": message_id,
                        "task_id": control_task_id if isinstance(control_task_id, str) else "",
                        "command_type": "resume",
                    },
                )
                await self._ack(message)
                return True
        except Exception as exc:
            if isinstance(exc, TaskAlreadyExistsError):
                self._stats["deduplicated"] += 1
                await self._ack(message)
                return True
            if isinstance(exc, IdempotencyConflictError):
                self._stats["persist_errors"] += 1
            disposition = classify_submit_exception(exc)
            if disposition.retryable:
                if delivery_count >= self._config.control_retry_max_attempts:
                    await self._dead_letter(
                        message,
                        InboundErrorCode.INBOUND_RETRY_EXHAUSTED,
                        str(exc),
                        context={"message_id": message_id},
                    )
                    return False
                await self._retry_message(message, delivery_count)
                return False
            if disposition.dead_letter:
                await self._dead_letter(
                    message,
                    disposition.error_code or InboundErrorCode.SCHEMA_INVALID,
                    str(exc),
                    context={"message_id": message_id},
                )
            elif disposition.audit:
                log_with_context(
                    "WARNING",
                    "inbound generic message rejected",
                    {
                        "message_id": message_id,
                        "error_code": disposition.error_code or "",
                    },
                )
                await self._ack(message)
            else:
                await self._ack(message)
            return False
        await self._ack(message)
        return True

    # ------------------------------------------------------------------
    # 传输处置
    # ------------------------------------------------------------------
    async def _ack(self, message: SourceMessage) -> None:
        started = time.perf_counter()
        await self._source.ack(message)
        self._ack_latency.record_ms((time.perf_counter() - started) * 1000.0)
        self._stats["acked"] += 1

    async def _retry_message(
        self, message: SourceMessage, delivery_count: int | None = None
    ) -> None:
        count = max(1, int(delivery_count or 1))
        delay = min(
            self._config.control_retry_window_seconds,
            self._retry_base_delay * (2 ** (count - 1)),
        )
        await self._source.retry(message, delay_seconds=delay)
        self._stats["retried"] += 1

    async def _dead_letter(
        self,
        message: SourceMessage,
        error_code: str,
        detail: str,
        *,
        context: Mapping[str, Any] | None = None,
    ) -> None:
        await self._source.dead_letter(message, error_code=error_code, detail=detail)
        self._stats["dead_lettered"] += 1
        self._dead_letter_by_reason[error_code] = (
            self._dead_letter_by_reason.get(error_code, 0) + 1
        )
        log_context: dict[str, Any] = {
            "message_id": message.delivery_id,
            "error_code": error_code,
        }
        if context:
            log_context.update(
                {
                    key: value
                    for key, value in context.items()
                    if value is not None and value != ""
                }
            )
        log_with_context("WARNING", "inbound message dead-lettered", log_context)

    # 兼容 PoolComponent 命名 ------------------------------------------------
    async def start(self) -> None:
        await self.on_start()

    async def stop(self) -> None:
        await self.on_stop()
