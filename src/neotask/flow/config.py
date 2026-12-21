"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: config.py
@Description: v2.0 执行面接入配置模型（默认值与决策 D4/D7/D10 对齐）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from neotask.flow.ports import (
        EventSink,
        EventSource,
        InstanceRegistry,
        TaskSource,
    )


def _require_positive(name: str, value: Any, *, allow_zero: bool = False) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a number")
    if allow_zero:
        if value < 0:
            raise ValueError(f"{name} must be >= 0")
    elif value <= 0:
        raise ValueError(f"{name} must be > 0")


def _require_positive_int(name: str, value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    if value < 1:
        raise ValueError(f"{name} must be >= 1")


@dataclass
class InboundConfig:
    """入站任务/控制消息配置。"""

    source: TaskSource
    batch_size: int = 10
    block_seconds: float = 1.0
    control_retry_max_attempts: int = 5
    control_retry_window_seconds: float = 60.0

    def __post_init__(self) -> None:
        if self.source is None:
            raise ValueError("InboundConfig.source is required")
        _require_positive_int("batch_size", self.batch_size)
        _require_positive("block_seconds", self.block_seconds, allow_zero=True)
        _require_positive_int(
            "control_retry_max_attempts", self.control_retry_max_attempts
        )
        _require_positive(
            "control_retry_window_seconds", self.control_retry_window_seconds
        )


@dataclass
class OutboundConfig:
    """出站事件上报配置（默认值对应冻结契约 12.3 与决策 D7/D10）。"""

    sink: EventSink
    target_id: str = "neoflow"
    batch_max_events: int = 50
    batch_max_bytes: int = 1_048_576
    flush_interval_seconds: float = 1.0
    retry_base_delay: float = 1.0
    retry_max_delay: float = 60.0
    retry_max_attempts: int = 10
    retry_jitter: float = 0.2
    relay_lease_ttl: float = 30.0
    poll_interval: float = 0.5
    extra_sources: tuple[EventSource, ...] = ()

    def __post_init__(self) -> None:
        if self.sink is None:
            raise ValueError("OutboundConfig.sink is required")
        if not isinstance(self.target_id, str) or not self.target_id:
            raise ValueError("target_id must be a non-empty string")
        _require_positive_int("batch_max_events", self.batch_max_events)
        _require_positive_int("batch_max_bytes", self.batch_max_bytes)
        _require_positive("flush_interval_seconds", self.flush_interval_seconds)
        _require_positive("retry_base_delay", self.retry_base_delay)
        _require_positive("retry_max_delay", self.retry_max_delay)
        if self.retry_max_delay < self.retry_base_delay:
            raise ValueError(
                "retry_max_delay must be >= retry_base_delay"
            )
        _require_positive_int("retry_max_attempts", self.retry_max_attempts)
        _require_positive("retry_jitter", self.retry_jitter, allow_zero=True)
        if self.retry_jitter > 1:
            raise ValueError("retry_jitter must be <= 1")
        _require_positive("relay_lease_ttl", self.relay_lease_ttl)
        _require_positive("poll_interval", self.poll_interval)
        self.extra_sources = tuple(self.extra_sources or ())


@dataclass
class RegistryConfig:
    """实例注册/心跳配置。"""

    transport: InstanceRegistry
    instance_id: str | None = None
    heartbeat_interval_seconds: float = 10.0
    resources_ttl_seconds: float = 30.0
    task_capabilities: tuple[str, ...] = ()
    labels: dict[str, Any] = field(default_factory=dict)
    collect_resources: bool = True

    def __post_init__(self) -> None:
        if self.transport is None:
            raise ValueError("RegistryConfig.transport is required")
        if self.instance_id is not None and (
            not isinstance(self.instance_id, str) or not self.instance_id
        ):
            raise ValueError("instance_id must be a non-empty string or None")
        _require_positive(
            "heartbeat_interval_seconds", self.heartbeat_interval_seconds
        )
        _require_positive("resources_ttl_seconds", self.resources_ttl_seconds)
        self.task_capabilities = tuple(
            str(item) for item in self.task_capabilities
        )
        if not isinstance(self.labels, dict):
            raise ValueError("labels must be a dict")


@dataclass
class FlowConfig:
    """v2.0 执行面接入总配置；子配置为 None 表示对应端口未启用。"""

    inbound: InboundConfig | None = None
    outbound: OutboundConfig | None = None
    registry: RegistryConfig | None = None

    def __post_init__(self) -> None:
        if self.inbound is None and self.outbound is None and self.registry is None:
            raise ValueError(
                "FlowConfig requires at least one of inbound/outbound/registry"
            )
        for name, value, expected in (
            ("inbound", self.inbound, InboundConfig),
            ("outbound", self.outbound, OutboundConfig),
            ("registry", self.registry, RegistryConfig),
        ):
            if value is not None and not isinstance(value, expected):
                raise TypeError(
                    f"{name} must be {expected.__name__}, got {type(value)!r}"
                )
