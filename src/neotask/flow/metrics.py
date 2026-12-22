"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: metrics.py
@Description: v2.0 执行面接入指标快照、延迟直方图与 Prometheus 文本渲染
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/22
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

DEFAULT_BUCKETS_MS: tuple[int, ...] = (
    1,
    5,
    10,
    25,
    50,
    100,
    250,
    500,
    1000,
    2500,
    5000,
    10000,
)


class LatencyMeter:
    """轻量延迟统计：count/sum/max 与 Prometheus 直方图计数桶。"""

    def __init__(self, buckets_ms: Sequence[float] = DEFAULT_BUCKETS_MS) -> None:
        self._buckets = tuple(float(item) for item in buckets_ms)
        self._counts = [0 for _ in self._buckets]
        self._count = 0
        self._sum_ms = 0.0
        self._max_ms = 0.0

    def record_ms(self, value_ms: float) -> None:
        value = max(0.0, float(value_ms))
        self._count += 1
        self._sum_ms += value
        if value > self._max_ms:
            self._max_ms = value
        for index, bucket in enumerate(self._buckets):
            if value <= bucket:
                self._counts[index] += 1

    def snapshot(self) -> dict[str, Any]:
        return {
            "count": self._count,
            "sum_ms": self._sum_ms,
            "max_ms": self._max_ms,
            "buckets_ms": {
                str(int(bucket)) if bucket.is_integer() else f"{bucket:g}": count
                for bucket, count in zip(self._buckets, self._counts)
            },
        }


def _escape_label(value: Any) -> str:
    text = str(value)
    return text.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels(pairs: Sequence[tuple[str, Any]]) -> str:
    if not pairs:
        return ""
    body = ",".join(f'{name}="{_escape_label(value)}"' for name, value in pairs)
    return "{" + body + "}"


def _number(value: Any) -> str:
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return "0"
        if value.is_integer():
            return str(int(value))
        return f"{value:.6f}".rstrip("0").rstrip(".")
    return str(value)


class _Renderer:
    def __init__(self) -> None:
        self.lines: list[str] = []

    def metric(
        self,
        name: str,
        value: Any,
        labels: Sequence[tuple[str, Any]] = (),
        *,
        help_text: str | None = None,
        metric_type: str | None = None,
    ) -> None:
        if help_text is not None:
            self.lines.append(f"# HELP {name} {help_text}")
        if metric_type is not None:
            self.lines.append(f"# TYPE {name} {metric_type}")
        self.lines.append(f"{name}{_labels(labels)} {_number(value)}")

    def histogram(
        self,
        name: str,
        snapshot: Mapping[str, Any],
        labels: Sequence[tuple[str, Any]] = (),
        *,
        help_text: str = "",
    ) -> None:
        self.lines.append(f"# HELP {name} {help_text}")
        self.lines.append(f"# TYPE {name} histogram")
        buckets = snapshot.get("buckets_ms") or {}
        for bucket, count in buckets.items():
            self.lines.append(f"{name}_bucket{_labels([*labels, ('le', bucket)])} {_number(count)}")
        self.lines.append(
            f"{name}_bucket{_labels([*labels, ('le', '+Inf')])} {_number(snapshot.get('count', 0))}"
        )
        self.lines.append(f"{name}_sum{_labels(labels)} {_number(snapshot.get('sum_ms', 0.0))}")
        self.lines.append(f"{name}_count{_labels(labels)} {_number(snapshot.get('count', 0))}")


def render_prometheus(metrics: Mapping[str, Any]) -> str:
    """把 ``FlowIntegration.collect_metrics()`` 快照渲染为 Prometheus 文本格式。"""
    out = _Renderer()

    inbound = metrics.get("inbound")
    if isinstance(inbound, Mapping):
        stats = inbound.get("stats") or {}
        reasons = inbound.get("dead_letter_by_reason") or {}
        rejected = inbound.get("rejected_by_code") or {}
        control_rejected = inbound.get("control_rejections_by_code") or {}
        out.metric(
            "neotask_flow_inbound_running",
            bool(inbound.get("running")),
            help_text="Whether the inbound consumer is running",
            metric_type="gauge",
        )
        for key, metric_name, help_text in (
            ("received", "neotask_flow_inbound_received_total", "Inbound messages received"),
            ("acked", "neotask_flow_inbound_acked_total", "Inbound messages acknowledged"),
            (
                "retried",
                "neotask_flow_inbound_retried_total",
                "Inbound messages scheduled for retry",
            ),
            ("submitted", "neotask_flow_inbound_submitted_total", "Inbound tasks submitted"),
            ("controls", "neotask_flow_inbound_controls_total", "Inbound control messages applied"),
            (
                "deduplicated",
                "neotask_flow_inbound_deduplicated_total",
                "Inbound duplicate messages",
            ),
            (
                "receive_errors",
                "neotask_flow_inbound_receive_errors_total",
                "Inbound receive errors",
            ),
            (
                "persist_errors",
                "neotask_flow_inbound_persist_errors_total",
                "Inbound persist errors",
            ),
        ):
            out.metric(metric_name, stats.get(key, 0), help_text=help_text, metric_type="counter")
        out.metric(
            "neotask_flow_inbound_unacked",
            inbound.get("unacked", 0),
            help_text="Received inbound messages not yet acked or dead-lettered",
            metric_type="gauge",
        )
        out.metric(
            "neotask_flow_inbound_dead_lettered_total",
            stats.get("dead_lettered", 0),
            help_text="Inbound dead-lettered messages",
            metric_type="counter",
        )
        for reason, count in sorted(reasons.items()):
            out.lines.append(
                f'neotask_flow_inbound_dead_lettered_by_reason_total{{reason="{_escape_label(reason)}"}} '
                f"{_number(count)}"
            )
        if rejected:
            out.lines.append(
                "# HELP neotask_flow_inbound_rejected_by_code_total Inbound assignment rejections by code"
            )
            out.lines.append("# TYPE neotask_flow_inbound_rejected_by_code_total counter")
            for code, count in sorted(rejected.items()):
                out.lines.append(
                    f'neotask_flow_inbound_rejected_by_code_total{{code="{_escape_label(code)}"}} '
                    f"{_number(count)}"
                )
        if control_rejected:
            out.lines.append(
                "# HELP neotask_flow_inbound_control_rejected_total Control messages rejected by code"
            )
            out.lines.append("# TYPE neotask_flow_inbound_control_rejected_total counter")
            for code, count in sorted(control_rejected.items()):
                out.lines.append(
                    f'neotask_flow_inbound_control_rejected_total{{code="{_escape_label(code)}"}} '
                    f"{_number(count)}"
                )
        persist_latency = inbound.get("persist_latency")
        if isinstance(persist_latency, Mapping):
            out.histogram(
                "neotask_flow_inbound_persist_latency_ms",
                persist_latency,
                help_text="Inbound task persist latency in milliseconds",
            )
        ack_latency = inbound.get("ack_latency")
        if isinstance(ack_latency, Mapping):
            out.histogram(
                "neotask_flow_inbound_ack_latency_ms",
                ack_latency,
                help_text="Inbound ack latency in milliseconds",
            )

    outbound = metrics.get("outbound")
    if isinstance(outbound, Sequence):
        for item in outbound:
            if not isinstance(item, Mapping):
                continue
            target = [("target_id", item.get("target_id", ""))]
            counts = item.get("state_counts") or {}
            for state in ("pending", "inflight", "acked", "dead"):
                out.lines.append(
                    f"neotask_flow_outbound_delivery_state"
                    f"{_labels([*target, ('state', state)])} {_number(counts.get(state, 0))}"
                )
            out.lines.append(
                f"neotask_flow_outbound_lag{_labels(target)} {_number(item.get('lag', 0))}"
            )
            stats = item.get("stats") or {}
            for key, metric_name in (
                ("publish_calls", "neotask_flow_outbound_publish_calls_total"),
                ("publish_events", "neotask_flow_outbound_publish_events_total"),
                ("acked_events", "neotask_flow_outbound_acked_events_total"),
                ("retryable_events", "neotask_flow_outbound_retryable_events_total"),
                ("dead_events", "neotask_flow_outbound_dead_events_total"),
                ("publish_errors", "neotask_flow_outbound_publish_errors_total"),
                ("scanned_events", "neotask_flow_outbound_scanned_events_total"),
                ("scan_errors", "neotask_flow_outbound_scan_errors_total"),
            ):
                out.lines.append(f"{metric_name}{_labels(target)} {_number(stats.get(key, 0))}")
            error_codes = item.get("error_codes") or {}
            for code, count in sorted(error_codes.items()):
                out.lines.append(
                    f"neotask_flow_outbound_errors_total"
                    f"{_labels([*target, ('code', code)])} {_number(count)}"
                )
            publish_latency = item.get("publish_latency")
            if isinstance(publish_latency, Mapping):
                out.histogram(
                    "neotask_flow_outbound_publish_latency_ms",
                    publish_latency,
                    labels=target,
                    help_text="Outbound publish latency in milliseconds",
                )

    registry = metrics.get("registry")
    if isinstance(registry, Mapping):
        instance = [("instance_id", registry.get("instance_id", ""))]
        out.lines.append(
            f"neotask_flow_registry_reports_total{_labels(instance)} "
            f"{_number(registry.get('reports', 0))}"
        )
        failures = registry.get("failures") or {}
        for category in ("rejected", "unavailable", "error"):
            out.lines.append(
                f"neotask_flow_registry_failures_total"
                f"{_labels([*instance, ('category', category)])} {_number(failures.get(category, 0))}"
            )
        out.lines.append(
            f"neotask_flow_registry_capability_changes_total{_labels(instance)} "
            f"{_number(registry.get('capability_changes', 0))}"
        )
        out.lines.append(
            f"neotask_flow_registry_rejected{_labels(instance)} "
            f"{_number(bool(registry.get('rejected')))}"
        )
        heartbeat_age = registry.get("heartbeat_age_seconds")
        if heartbeat_age is not None:
            out.lines.append(
                f"neotask_flow_registry_heartbeat_age_seconds{_labels(instance)} "
                f"{_number(heartbeat_age)}"
            )
        resources_age = registry.get("resources_age_seconds")
        if resources_age is not None:
            out.lines.append(
                f"neotask_flow_registry_resources_age_seconds{_labels(instance)} "
                f"{_number(resources_age)}"
            )

    execution = metrics.get("execution")
    if isinstance(execution, Mapping):
        worker = [("worker_instance_id", execution.get("worker_instance_id", ""))]
        out.lines.append(
            f"neotask_flow_execution_running{_labels(worker)} "
            f"{_number(bool(execution.get('running')))}"
        )
        for key in (
            "active_leases",
            "expired_leases",
            "pending_renewals",
            "pending_checkpoints",
        ):
            out.lines.append(
                f"neotask_flow_execution_{key}{_labels(worker)} {_number(execution.get(key, 0))}"
            )
        stats = execution.get("stats") or {}
        for operation, count in sorted(stats.items()):
            out.lines.append(
                f"neotask_flow_execution_operations_total"
                f"{_labels([*worker, ('operation', operation)])} {_number(count)}"
            )

    if not out.lines:
        return ""
    header = [
        "# HELP neotask_flow_info Flow integration metrics snapshot",
        "# TYPE neotask_flow_info gauge",
        "neotask_flow_info 1",
    ]
    return "\n".join(header + out.lines) + "\n"
