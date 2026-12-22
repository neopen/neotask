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
        ExecutionChannel,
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
class ExecutionConfig:
    """执行面主动端口配置：Lease 续期、Checkpoint 上报与 Inventory 上报。"""

    transport: ExecutionChannel
    poll_interval_seconds: float = 0.5
    response_batch_size: int = 10
    response_block_seconds: float = 0.0
    inventory_interval_seconds: float = 30.0
    lease_retry_seconds: float = 1.0
    checkpoint_retry_seconds: float = 2.0
    max_scan_tasks: int = 1000
    max_inventory_entries: int = 1000
    terminal_inventory_window_seconds: float = 300.0

    def __post_init__(self) -> None:
        if self.transport is None:
            raise ValueError("ExecutionConfig.transport is required")
        _require_positive("poll_interval_seconds", self.poll_interval_seconds)
        _require_positive_int("response_batch_size", self.response_batch_size)
        _require_positive(
            "response_block_seconds", self.response_block_seconds, allow_zero=True
        )
        _require_positive("inventory_interval_seconds", self.inventory_interval_seconds)
        _require_positive("lease_retry_seconds", self.lease_retry_seconds)
        _require_positive("checkpoint_retry_seconds", self.checkpoint_retry_seconds)
        _require_positive_int("max_scan_tasks", self.max_scan_tasks)
        _require_positive_int("max_inventory_entries", self.max_inventory_entries)
        if self.max_inventory_entries > 1000:
            raise ValueError("max_inventory_entries must be <= 1000")
        _require_positive(
            "terminal_inventory_window_seconds",
            self.terminal_inventory_window_seconds,
            allow_zero=True,
        )


@dataclass
class FlowConfig:
    """v2.0 执行面接入总配置；子配置为 None 表示对应端口未启用。"""

    inbound: InboundConfig | None = None
    outbound: OutboundConfig | None = None
    registry: RegistryConfig | None = None
    execution: ExecutionConfig | None = None
    extra_outbounds: tuple[OutboundConfig, ...] = ()

    def __post_init__(self) -> None:
        self.extra_outbounds = tuple(self.extra_outbounds or ())
        for extra in self.extra_outbounds:
            if not isinstance(extra, OutboundConfig):
                raise TypeError(
                    f"extra_outbounds must contain OutboundConfig, got {type(extra)!r}"
                )
        for name, option, expected in (
            ("inbound", self.inbound, InboundConfig),
            ("outbound", self.outbound, OutboundConfig),
            ("registry", self.registry, RegistryConfig),
            ("execution", self.execution, ExecutionConfig),
        ):
            if option is not None and not isinstance(option, expected):
                raise TypeError(
                    f"{name} must be {expected.__name__}, got {type(option)!r}"
                )
        if not self.outbound_configs and (
            self.inbound is None
            and self.registry is None
            and self.execution is None
        ):
            raise ValueError(
                "FlowConfig requires at least one of inbound/outbound/registry/execution"
            )
        seen_targets: set[str] = set()
        for outbound in self.outbound_configs:
            if outbound.target_id in seen_targets:
                raise ValueError(
                    f"outbound target_id must be unique: {outbound.target_id!r}"
                )
            seen_targets.add(outbound.target_id)

    @property
    def outbound_configs(self) -> tuple[OutboundConfig, ...]:
        """所有已启用的出站目标配置（主目标在首位）。"""
        primary = (self.outbound,) if self.outbound is not None else ()
        return primary + self.extra_outbounds
