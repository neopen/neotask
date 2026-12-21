"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: integration.py
@Description: FlowIntegration：配置校验、TaskPool 绑定与端口生命周期装配（C1）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Sequence

from neotask.common.logger import error
from neotask.flow.config import FlowConfig
from neotask.models.config import StorageType

if TYPE_CHECKING:
    from neotask.api.task_pool import TaskPool


def _require_methods(name: str, port: Any, methods: Sequence[str]) -> None:
    if port is None:
        raise ValueError(f"{name} is required")
    missing = [
        method for method in methods if not callable(getattr(port, method, None))
    ]
    if missing:
        raise TypeError(
            f"{name} missing required methods: {', '.join(missing)}"
        )


class FlowIntegration:
    """v2.0 执行面接入门面。

    C1 负责配置校验、``TaskPool`` 绑定与端口 ``start``/``stop`` 生命周期；
    入站消费、出站转发与注册心跳循环在 C2–C5 接入同一组件。
    """

    def __init__(self, pool: TaskPool, config: FlowConfig) -> None:
        self._pool = pool
        self._config = config
        self._ports: list[Any] = []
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
                raise TypeError(
                    "FlowIntegration.attach supports TaskPool or TaskScheduler only"
                )
            pool = candidate
        if not isinstance(config, FlowConfig):
            raise TypeError(
                f"config must be FlowConfig, got {type(config)!r}"
            )
        if getattr(pool, "_flow_integration", None) is not None:
            raise RuntimeError(
                "FlowIntegration is already attached to this TaskPool"
            )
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
                raise ValueError(
                    "FlowConfig.inbound requires sqlite or redis storage backend"
                )
            ports.append(source)

        if config.outbound is not None:
            sink = config.outbound.sink
            _require_methods("outbound.sink", sink, ("start", "stop", "publish"))
            if not self._pool._config.event_store.enabled:
                raise ValueError(
                    "FlowConfig.outbound requires TaskPoolConfig.event_store.enabled=True"
                )
            for extra_source in config.outbound.extra_sources:
                _require_methods(
                    "outbound.extra_sources",
                    extra_source,
                    ("list_after", "latest_sequence"),
                )
            ports.append(sink)

        if config.registry is not None:
            transport = config.registry.transport
            _require_methods(
                "registry.transport", transport, ("start", "stop", "report")
            )
            ports.append(transport)

        self._ports = _dedupe_ports(ports)

    async def on_start(self) -> None:
        started: list[Any] = []
        try:
            for port in self._ports:
                await port.start()
                started.append(port)
        except Exception:
            for port in reversed(started):
                try:
                    await port.stop()
                except Exception as exc:
                    error(f"Flow port stop after failed start: {exc}")
            raise
        self._started = True

    async def on_shutdown_begin(self) -> None:
        # C2/C3/C5 在此停止入站拉取并将注册状态置为 draining
        return None

    async def on_stop(self) -> None:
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
