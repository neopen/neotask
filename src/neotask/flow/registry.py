"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: registry.py
@Description: v2.0 RegistryReporter：实例注册、周期心跳与 draining/stopped 收尾
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from typing import Any, Mapping

from neotask.common.logger import log_with_context
from neotask.flow.config import RegistryConfig
from neotask.flow.errors import RegistryRejectedError, RegistryUnavailableError
from neotask.flow.models import RegistrationPayload


async def _collect_system_resources() -> dict[str, Any]:
    try:
        import psutil
    except Exception:
        return {}
    try:
        process = psutil.Process()
        memory = process.memory_info()
        return {
            "cpu_percent": psutil.cpu_percent(interval=None),
            "memory_percent": psutil.virtual_memory().percent,
            "process_rss_bytes": int(getattr(memory, "rss", 0)),
        }
    except Exception:
        return {}


class RegistryReporter:
    """周期构造 ``RegistrationPayload`` 并交给 ``InstanceRegistry``。

    注册失败只记录告警，不阻塞或中断本地任务执行；``draining``/``stopped``
    在上报失败时同样吞掉异常，保证停机流程不被远端状态影响。
    """

    def __init__(
        self,
        pool: Any,
        config: RegistryConfig,
        *,
        instance_id: str | None = None,
        version: str | None = None,
        clock: Any = None,
    ) -> None:
        self._pool = pool
        self._config = config
        self._transport = config.transport
        self._clock = clock or time.time
        self.instance_id = (
            instance_id
            or config.instance_id
            or getattr(self._transport, "neotask_instance_id", None)
            or f"neotask-{uuid.uuid4().hex[:12]}"
        )
        if version is None:
            from neotask import __version__ as package_version

            version = package_version
        self.version = version
        self._started_at = float(self._clock())
        self._task: asyncio.Task | None = None
        self._running = False
        self._rejected = False
        self._last_error: str | None = None
        self._reports = 0
        self._failures: dict[str, int] = {
            "rejected": 0,
            "unavailable": 0,
            "error": 0,
        }
        self._last_success_at: float | None = None
        self._last_heartbeat_at: float | None = None
        self._last_resources_at: float | None = None
        self._last_reported_status: str | None = None
        self._capabilities_signature: str | None = None
        self._capability_changes = 0

    @property
    def running(self) -> bool:
        return self._running

    @property
    def rejected(self) -> bool:
        return self._rejected

    @property
    def report_count(self) -> int:
        return self._reports

    @property
    def last_error(self) -> str | None:
        return self._last_error

    def metrics_snapshot(self, now: float | None = None) -> dict[str, Any]:
        current = float(self._clock()) if now is None else float(now)
        heartbeat_age = (
            max(0.0, current - self._last_heartbeat_at)
            if self._last_heartbeat_at is not None
            else None
        )
        resources_age = (
            max(0.0, current - self._last_resources_at)
            if self._last_resources_at is not None
            else None
        )
        return {
            "instance_id": self.instance_id,
            "running": self._running,
            "status": self._last_reported_status,
            "reports": self._reports,
            "failures": dict(self._failures),
            "rejected": self._rejected,
            "last_error": self._last_error,
            "heartbeat_age_seconds": heartbeat_age,
            "resources_age_seconds": resources_age,
            "capability_changes": self._capability_changes,
            "last_success_at": self._last_success_at,
            "last_heartbeat_at": self._last_heartbeat_at,
            "last_resources_at": self._last_resources_at,
        }

    async def on_start(self) -> None:
        if self._running:
            return
        self._running = True
        self._rejected = False
        self._started_at = float(self._clock())
        await self._safe_report("active")
        self._task = asyncio.create_task(self._loop())

    async def on_shutdown_begin(self) -> None:
        await self._safe_report("draining")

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
                log_with_context(
                    "WARNING",
                    "registry loop stopped with error",
                    {
                        "instance_id": self.instance_id,
                        "error_type": type(exc).__name__,
                    },
                )
        try:
            await self._safe_report("stopped")
        finally:
            self._running = False

    async def _loop(self) -> None:
        # 注册刚写入时控制面可能尚未完成入库，用一个短延迟补发首个心跳，
        # 避免默认 10s 心跳间隔拖慢实例进入可调度状态。
        first_delay = min(0.2, max(0.05, self._config.heartbeat_interval_seconds))
        await asyncio.sleep(first_delay)
        if not self._running or self._rejected:
            return
        await self._safe_report("active")
        while self._running:
            if self._rejected:
                return
            await asyncio.sleep(max(0.05, self._config.heartbeat_interval_seconds))
            if not self._running or self._rejected:
                return
            await self._safe_report("active")

    async def build_payload(self, status: str) -> RegistrationPayload:
        now = float(self._clock())
        capabilities: dict[str, Any] = {
            "task_types": list(self._config.task_capabilities),
            "collect_resources": bool(self._config.collect_resources),
        }
        resources: dict[str, Any] | None = None
        summary: Mapping[str, Any] = {}
        heartbeat = getattr(self._pool, "_heartbeat_summary_async", None)
        if callable(heartbeat):
            try:
                raw = await heartbeat()
                if isinstance(raw, Mapping):
                    summary = raw
            except Exception as exc:
                log_with_context(
                    "WARNING",
                    "registry heartbeat summary failed",
                    {
                        "instance_id": self.instance_id,
                        "error_type": type(exc).__name__,
                    },
                )
        if summary:
            capabilities["storage"] = summary.get("storage")
            capabilities["worker_concurrency"] = summary.get("worker_concurrency")
            capabilities["workers"] = summary.get("workers")
        if self._config.collect_resources:
            running = int(summary.get("running", 0) or 0)
            queued = int(summary.get("waiting", 0) or 0) + int(summary.get("retry_queue", 0) or 0)
            resources = {
                "queue": {
                    "running": max(0, running),
                    "queued": max(0, queued),
                    "failed": max(0, int(summary.get("failed", 0) or 0)),
                    "prefetched": max(0, int(summary.get("prefetched", 0) or 0)),
                },
                "workers": {
                    "active": int(summary.get("workers", 0) or 0),
                    "concurrency": int(summary.get("worker_concurrency", 0) or 0),
                },
            }
            system = await _collect_system_resources()
            if system:
                resources["system"] = system
            self._last_resources_at = now
        static_capabilities = {
            key: value
            for key, value in capabilities.items()
            if key not in ("storage", "worker_concurrency", "workers")
        }
        signature = json.dumps(
            {
                "task_types": list(self._config.task_capabilities),
                "collect_resources": bool(self._config.collect_resources),
                "extra": static_capabilities,
            },
            sort_keys=True,
            default=str,
        )
        if self._capabilities_signature is None:
            self._capabilities_signature = signature
        elif signature != self._capabilities_signature:
            self._capabilities_signature = signature
            self._capability_changes += 1
        return RegistrationPayload(
            instance_id=self.instance_id,
            version=self.version,
            status=status,
            started_at=self._started_at,
            heartbeat_at=now,
            capabilities=capabilities,
            resources=resources,
            labels=dict(self._config.labels),
        )

    async def _safe_report(self, status: str) -> bool:
        if self._rejected:
            return False
        try:
            payload = await self.build_payload(status)
            await self._transport.report(payload)
        except RegistryRejectedError as exc:
            self._rejected = True
            self._last_error = str(exc)
            self._failures["rejected"] += 1
            log_with_context(
                "ERROR",
                "registry registration rejected",
                {
                    "instance_id": self.instance_id,
                    "status": status,
                    "error_code": exc.code,
                },
            )
            return False
        except RegistryUnavailableError as exc:
            self._last_error = str(exc)
            self._failures["unavailable"] += 1
            log_with_context(
                "WARNING",
                "registry registration unavailable",
                {
                    "instance_id": self.instance_id,
                    "status": status,
                    "error_code": exc.code,
                },
            )
            return False
        except Exception as exc:
            self._last_error = str(exc)
            self._failures["error"] += 1
            log_with_context(
                "WARNING",
                "registry report failed",
                {
                    "instance_id": self.instance_id,
                    "status": status,
                    "error_type": type(exc).__name__,
                },
            )
            return False
        now = float(self._clock())
        self._reports += 1
        self._last_success_at = now
        if status == "active":
            self._last_heartbeat_at = now
        previous = self._last_reported_status
        self._last_reported_status = status
        if status != "active" or previous != "active":
            log_with_context(
                "INFO",
                "registry status reported",
                {
                    "instance_id": self.instance_id,
                    "status": status,
                    "reports": self._reports,
                },
            )
        return True
