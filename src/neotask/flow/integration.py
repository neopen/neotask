"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: integration.py
@Description: FlowIntegration：配置校验、TaskPool 绑定与 2.0 运行组件装配
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import time
import uuid
from typing import TYPE_CHECKING, Any, Sequence

from neotask.common.logger import error, warning
from neotask.flow.config import FlowConfig
from neotask.flow.execution import ExecutionReporter
from neotask.flow.inbound.consumer import TaskConsumer
from neotask.flow.metrics import render_prometheus
from neotask.flow.outbound.reporter import EventReporter
from neotask.flow.registry import RegistryReporter
from neotask.flow.storage.base import OutboundDeliveryRepository
from neotask.flow.storage.memory import MemoryOutboundDeliveryRepository
from neotask.flow.storage.redis import RedisOutboundDeliveryRepository
from neotask.flow.storage.sqlite import SQLiteOutboundDeliveryRepository
from neotask.models.config import StorageType

if TYPE_CHECKING:
    from neotask.api.task_pool import TaskPool


def _require_methods(name: str, port: Any, methods: Sequence[str]) -> None:
    if port is None:
        raise ValueError(f"{name} is required")
    missing = [method for method in methods if not callable(getattr(port, method, None))]
    if missing:
        raise TypeError(f"{name} missing required methods: {', '.join(missing)}")


def _build_delivery_repository(pool: Any) -> OutboundDeliveryRepository:
    config = getattr(pool, "_config", None)
    storage = getattr(pool, "_storage_config", None)
    storage_type = getattr(config, "storage_type", None)
    if storage_type == StorageType.SQLITE:
        sqlite_path = getattr(storage, "sqlite_path", None)
        if sqlite_path:
            return SQLiteOutboundDeliveryRepository(sqlite_path)
    if storage_type == StorageType.REDIS:
        redis_url = getattr(storage, "redis_url", None)
        if redis_url:
            return RedisOutboundDeliveryRepository(redis_url)
    return MemoryOutboundDeliveryRepository()


class FlowIntegration:
    """v2.0 执行面接入门面。

    负责配置校验、``TaskPool`` 绑定、端口生命周期，以及入站消费、出站转发
    与注册心跳组件的编排；未配置对应子配置时不创建任何后台任务。
    """

    def __init__(self, pool: TaskPool, config: FlowConfig) -> None:
        self._pool = pool
        self._config = config
        self._ports: list[Any] = []
        self._consumer: TaskConsumer | None = None
        self._reporters: list[EventReporter] = []
        self._registry_reporter: RegistryReporter | None = None
        self._execution_reporter: ExecutionReporter | None = None
        self._started = False
        self._validate()

    @classmethod
    def attach(cls, target: Any, config: FlowConfig) -> FlowIntegration:
        """把 2.0 接入绑定到 ``TaskPool`` 或 ``TaskScheduler``。

        必须在 ``pool.start()`` / ``scheduler.start()`` 之前调用；默认不调用
        ``attach`` 时不创建任何组件或后台任务。
        """
        from neotask.api.task_pool import TaskPool

        if isinstance(target, TaskPool):
            pool = target
        else:
            candidate = getattr(target, "_pool", None)
            if not isinstance(candidate, TaskPool):
                raise TypeError("FlowIntegration.attach supports TaskPool or TaskScheduler only")
            pool = candidate
        if not isinstance(config, FlowConfig):
            raise TypeError(f"config must be FlowConfig, got {type(config)!r}")
        if getattr(pool, "_flow_integration", None) is not None:
            raise RuntimeError("FlowIntegration is already attached to this TaskPool")
        integration = cls(pool, config)
        pool.add_pool_component(integration)
        setattr(pool, "_flow_integration", integration)  # noqa: B010
        return integration

    @property
    def pool(self) -> TaskPool:
        return self._pool

    @property
    def config(self) -> FlowConfig:
        return self._config

    @property
    def started(self) -> bool:
        return self._started

    @property
    def ports(self) -> tuple:
        return tuple(self._ports)

    @property
    def consumer(self) -> TaskConsumer | None:
        return self._consumer

    @property
    def reporter(self) -> EventReporter | None:
        return self._reporters[0] if self._reporters else None

    @property
    def reporters(self) -> tuple[EventReporter, ...]:
        return tuple(self._reporters)

    @property
    def registry_reporter(self) -> RegistryReporter | None:
        return self._registry_reporter

    @property
    def execution_reporter(self) -> ExecutionReporter | None:
        return self._execution_reporter

    async def collect_metrics(self, *, now: float | None = None) -> dict[str, Any]:
        """采集各端口指标快照；未启用的端口不出现在结果中。"""
        current = time.time() if now is None else float(now)
        snapshot: dict[str, Any] = {
            "generated_at": current,
            "started": self._started,
        }
        if self._consumer is not None:
            snapshot["inbound"] = self._consumer.metrics_snapshot(now=current)
        if self._reporters:
            outbound: list[dict[str, Any]] = []
            for reporter in self._reporters:
                try:
                    outbound.append(await reporter.metrics_snapshot(now=current))
                except Exception as exc:
                    warning(
                        f"Flow metrics collection failed for target "
                        f"{reporter._config.target_id}: {exc}"
                    )
                    outbound.append(
                        {
                            "target_id": reporter._config.target_id,
                            "state_counts": {},
                            "stats": reporter.stats,
                            "error_codes": {},
                            "publish_latency": {},
                            "lag": 0,
                            "error_type": type(exc).__name__,
                        }
                    )
            snapshot["outbound"] = outbound
        if self._registry_reporter is not None:
            snapshot["registry"] = self._registry_reporter.metrics_snapshot(now=current)
        if self._execution_reporter is not None:
            snapshot["execution"] = self._execution_reporter.metrics_snapshot(now=current)
        return snapshot

    async def render_metrics(self, *, now: float | None = None) -> str:
        """采集指标并渲染为 Prometheus 文本格式。"""
        return render_prometheus(await self.collect_metrics(now=now))

    def _validate(self) -> None:
        config = self._config
        ports: list[Any] = []

        if config.inbound is not None:
            source = config.inbound.source
            _require_methods(
                "inbound.source",
                source,
                (
                    "start",
                    "stop",
                    "receive",
                    "ack",
                    "retry",
                    "dead_letter",
                    "list_dead_letters",
                    "replay_dead_letter",
                ),
            )
            if self._pool._config.storage_type not in (
                StorageType.SQLITE,
                StorageType.REDIS,
            ):
                raise ValueError("FlowConfig.inbound requires sqlite or redis storage backend")
            ports.append(source)

        if config.outbound_configs:
            if not self._pool._config.event_store.enabled:
                raise ValueError(
                    "FlowConfig.outbound requires TaskPoolConfig.event_store.enabled=True"
                )
            for outbound in config.outbound_configs:
                sink = outbound.sink
                _require_methods("outbound.sink", sink, ("start", "stop", "publish"))
                for extra_source in outbound.extra_sources:
                    _require_methods(
                        "outbound.extra_sources",
                        extra_source,
                        ("list_after", "latest_sequence"),
                    )
                ports.append(sink)

        if config.registry is not None:
            transport = config.registry.transport
            _require_methods("registry.transport", transport, ("start", "stop", "report"))
            ports.append(transport)

        if config.execution is not None:
            channel = config.execution.transport
            _require_methods(
                "execution.transport",
                channel,
                (
                    "start",
                    "stop",
                    "publish_lease_renewal",
                    "publish_checkpoint",
                    "publish_inventory",
                    "receive_responses",
                    "ack_response",
                    "dead_letter_response",
                ),
            )
            ports.append(channel)

        self._ports = _dedupe_ports(ports)

    def _build_components(self) -> None:
        config = self._config
        registry_transport = config.registry.transport if config.registry is not None else None
        worker_id = getattr(registry_transport, "worker_id", None)
        worker_instance_id = getattr(registry_transport, "worker_instance_id", None)
        neotask_instance_id = getattr(registry_transport, "neotask_instance_id", None)
        supported_capabilities = getattr(registry_transport, "capability_types", None)
        if supported_capabilities is None and config.registry is not None:
            supported_capabilities = config.registry.task_capabilities or None

        if config.inbound is not None:
            if not worker_instance_id:
                worker_instance_id = getattr(config.inbound.source, "worker_instance_id", None)
            self._consumer = TaskConsumer(
                self._pool,
                config.inbound,
                worker_id=worker_id,
                worker_instance_id=worker_instance_id,
                neotask_instance_id=neotask_instance_id,
                supported_capabilities=supported_capabilities,
            )
        if config.outbound_configs:
            owner_prefix = neotask_instance_id or "neotask"
            for outbound in config.outbound_configs:
                self._reporters.append(
                    EventReporter(
                        self._pool,
                        outbound,
                        _build_delivery_repository(self._pool),
                        owner=f"{owner_prefix}-{uuid.uuid4().hex[:8]}",
                    )
                )
        if config.registry is not None:
            instance_id = config.registry.instance_id or getattr(
                registry_transport, "neotask_instance_id", None
            )
            self._registry_reporter = RegistryReporter(
                self._pool,
                config.registry,
                instance_id=instance_id,
            )
        if config.execution is not None:
            execution_transport = config.execution.transport
            execution_worker_instance_id = worker_instance_id or getattr(
                execution_transport, "worker_instance_id", None
            )
            execution_neotask_instance_id = neotask_instance_id or getattr(
                execution_transport, "neotask_instance_id", None
            )
            if not execution_worker_instance_id:
                raise ValueError(
                    "FlowConfig.execution requires worker_instance_id on the transport or registry"
                )
            self._execution_reporter = ExecutionReporter(
                self._pool,
                config.execution,
                worker_instance_id=execution_worker_instance_id,
                neotask_instance_id=execution_neotask_instance_id,
            )

    async def on_start(self) -> None:
        started_ports: list[Any] = []
        started_components: list[Any] = []
        try:
            for port in self._ports:
                await port.start()
                started_ports.append(port)
            self._build_components()
            if self._consumer is not None:
                await self._consumer.on_start()
                started_components.append(self._consumer)
            for reporter in self._reporters:
                await reporter.on_start()
                started_components.append(reporter)
            if self._registry_reporter is not None:
                await self._registry_reporter.on_start()
                started_components.append(self._registry_reporter)
            if self._execution_reporter is not None:
                await self._execution_reporter.on_start()
                started_components.append(self._execution_reporter)
        except Exception:
            for component in reversed(started_components):
                try:
                    await component.on_stop()
                except Exception as exc:
                    error(f"Flow component stop after failed start: {exc}")
            for port in reversed(started_ports):
                try:
                    await port.stop()
                except Exception as exc:
                    error(f"Flow port stop after failed start: {exc}")
            self._consumer = None
            self._reporters = []
            self._registry_reporter = None
            self._execution_reporter = None
            raise
        self._started = True

    async def on_shutdown_begin(self) -> None:
        if self._consumer is not None:
            try:
                await self._consumer.on_shutdown_begin()
            except Exception as exc:
                error(f"Flow consumer shutdown_begin failed: {exc}")
        for reporter in self._reporters:
            try:
                await reporter.on_shutdown_begin()
            except Exception as exc:
                error(f"Flow reporter shutdown_begin failed: {exc}")
        if self._registry_reporter is not None:
            try:
                await self._registry_reporter.on_shutdown_begin()
            except Exception as exc:
                error(f"Flow registry shutdown_begin failed: {exc}")
        if self._execution_reporter is not None:
            try:
                await self._execution_reporter.on_shutdown_begin()
            except Exception as exc:
                error(f"Flow execution shutdown_begin failed: {exc}")

    async def on_stop(self) -> None:
        if self._registry_reporter is not None:
            try:
                await self._registry_reporter.on_stop()
            except Exception as exc:
                error(f"Flow registry stop failed: {exc}")
        if self._execution_reporter is not None:
            try:
                await self._execution_reporter.on_stop()
            except Exception as exc:
                error(f"Flow execution stop failed: {exc}")
        for reporter in reversed(self._reporters):
            try:
                await reporter.on_stop()
            except Exception as exc:
                error(f"Flow reporter stop failed: {exc}")
        if self._consumer is not None:
            try:
                await self._consumer.on_stop()
            except Exception as exc:
                error(f"Flow consumer stop failed: {exc}")
        self._consumer = None
        self._reporters = []
        self._registry_reporter = None
        self._execution_reporter = None
        for port in reversed(self._ports):
            try:
                await port.stop()
            except Exception as exc:
                error(f"Flow port stop failed: {exc}")
        self._started = False


def _dedupe_ports(ports: Sequence[Any]) -> list[Any]:
    seen: set = set()
    result: list[Any] = []
    for port in ports:
        if id(port) in seen:
            continue
        seen.add(id(port))
        result.append(port)
    return result
