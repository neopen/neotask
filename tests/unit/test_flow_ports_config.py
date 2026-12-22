"""v2.0 C1：端口协议、配置、no-op/内存实现与 FlowIntegration 绑定测试。"""

import pytest

from neotask import TaskPool, TaskPoolConfig
from neotask.flow import (
    FlowConfig,
    FlowIntegration,
    InboundConfig,
    InMemoryEventSink,
    InMemoryEventSource,
    InMemoryInstanceRegistry,
    InMemoryTaskSource,
    NoopEventSink,
    NoopEventSource,
    NoopInstanceRegistry,
    NoopTaskSource,
    OutboundConfig,
    OutboundEvent,
    PublishResult,
    RegistrationPayload,
    RegistryConfig,
    RegistryUnavailableError,
)
from neotask.flow.errors import (
    InboundErrorCode,
    RegistrationErrorCode,
    TargetErrorCode,
)
from neotask.flow.ports import EventSink, EventSource, InstanceRegistry, TaskSource
from neotask.models.config import EventStoreConfig, StorageType


def _memory_pool_config(**overrides) -> TaskPoolConfig:
    defaults = dict(
        storage_type="memory",
        enable_metrics=False,
        enable_health_check=False,
        enable_reclaimer=False,
        enable_heartbeat=False,
        maintenance_enabled=False,
    )
    defaults.update(overrides)
    return TaskPoolConfig(**defaults)


class _FailingTransport:
    def __init__(self):
        self.started = False

    async def start(self):
        raise RuntimeError("transport down")

    async def stop(self):
        self.started = False

    async def report(self, payload):
        return None


class TestPortProtocolsAndNoop:
    def test_in_memory_and_noop_implement_protocols(self):
        assert isinstance(NoopTaskSource(), TaskSource)
        assert isinstance(InMemoryTaskSource(), TaskSource)
        assert isinstance(NoopEventSink(), EventSink)
        assert isinstance(InMemoryEventSink(), EventSink)
        assert isinstance(NoopEventSource(), EventSource)
        assert isinstance(InMemoryEventSource(), EventSource)
        assert isinstance(NoopInstanceRegistry(), InstanceRegistry)
        assert isinstance(InMemoryInstanceRegistry(), InstanceRegistry)

    async def test_in_memory_task_source_lifecycle(self):
        source = InMemoryTaskSource()
        await source.start()
        assert source.started is True

        first = source.push('{"message_id": "m1", "x": 1}')
        second = source.push("raw", delivery_id="custom")

        batch = await source.receive(max_messages=2, block_seconds=0)
        assert [msg.delivery_id for msg in batch] == [
            first.delivery_id,
            second.delivery_id,
        ]
        await source.ack(batch[0])
        assert source.acknowledged == [batch[0]]

        await source.retry(second, delay_seconds=0)
        retried = await source.receive(max_messages=10, block_seconds=0)
        assert len(retried) == 1
        assert retried[0].delivery_id == "custom"
        assert retried[0].redelivered is True
        assert source.retried[0][0] == second

        await source.dead_letter(retried[0], error_code="SCHEMA_INVALID", detail="bad")
        dead = await source.list_dead_letters()
        assert len(dead) == 1
        assert dead[0].dead_letter_id.startswith("dlq-")
        assert dead[0].error_code == "SCHEMA_INVALID"
        assert await source.replay_dead_letter(dead[0].dead_letter_id) is True
        assert await source.list_dead_letters() == []
        replayed = await source.receive(max_messages=10, block_seconds=0)
        assert replayed[0].redelivered is True

        await source.stop()
        assert source.started is False

    async def test_in_memory_event_sink_and_source(self):
        sink = InMemoryEventSink()
        await sink.start()
        event = OutboundEvent(
            event_id="evt_1",
            sequence=1,
            event_type="task.created",
            task_id="t1",
        )
        sink.queue_result(
            PublishResult(retryable={event.event_id: TargetErrorCode.SERVER_ERROR})
        )
        result = await sink.publish([event], target_id="neoflow")
        assert result.outcome_for("evt_1") == "retryable"
        assert sink.batches == [("neoflow", (event,))]

        result2 = await sink.publish([event], target_id="neoflow")
        assert result2.acked_event_ids == ("evt_1",)
        await sink.stop()

        source = InMemoryEventSource()
        assert await source.latest_sequence() == 0
        assert await source.list_after(0, 10) == []
        source.append(event)
        source.append(
            OutboundEvent(
                event_id="evt_2",
                sequence=2,
                event_type="task.completed",
                task_id="t1",
            )
        )
        assert await source.latest_sequence() == 2
        assert [e.event_id for e in await source.list_after(0, 1)] == ["evt_1"]
        assert [e.event_id for e in await source.list_after(1, 10)] == ["evt_2"]

    async def test_in_memory_registry(self):
        registry = InMemoryInstanceRegistry()
        payload = RegistrationPayload(instance_id="inst-1", version="1.13.0")
        await registry.report(payload)
        assert registry.reports == [payload]
        registry.fail_next(RegistryUnavailableError())
        with pytest.raises(RegistryUnavailableError):
            await registry.report(payload)

    def test_outbound_event_envelope(self):
        event = OutboundEvent(
            event_id="evt_9",
            sequence=9,
            event_type="task.started",
            task_id="t1",
            node_id="node-1",
            assignment_id="asg-1",
            assignment_generation=2,
        )
        envelope = event.to_envelope()
        assert envelope["event_id"] == "evt_9"
        assert envelope["sequence"] == 9
        assert envelope["assignment_id"] == "asg-1"
        assert envelope["assignment_generation"] == 2
        plain = OutboundEvent(
            event_id="evt_10",
            sequence=10,
            event_type="task.completed",
            task_id="t1",
        ).to_envelope()
        assert "assignment_id" not in plain

    def test_registration_payload(self):
        payload = RegistrationPayload(
            instance_id="inst-1",
            version="2.0.0",
            capabilities={"executors": ["async"]},
        )
        data = payload.to_dict()
        assert data["instance_id"] == "inst-1"
        assert data["status"] == "active"
        assert "resources" not in data
        with pytest.raises(ValueError):
            RegistrationPayload(instance_id="", version="2.0.0")
        with pytest.raises(ValueError):
            RegistrationPayload(instance_id="inst", version="2.0.0", status="bad")


class TestFlowConfigValidation:
    def test_defaults_match_frozen_decisions(self):
        source = InMemoryTaskSource()
        sink = InMemoryEventSink()
        transport = InMemoryInstanceRegistry()
        inbound = InboundConfig(source=source)
        assert inbound.batch_size == 10
        assert inbound.control_retry_max_attempts == 5
        assert inbound.control_retry_window_seconds == 60.0

        outbound = OutboundConfig(sink=sink)
        assert outbound.target_id == "neoflow"
        assert outbound.batch_max_events == 50
        assert outbound.batch_max_bytes == 1_048_576
        assert outbound.flush_interval_seconds == 1.0
        assert outbound.retry_base_delay == 1.0
        assert outbound.retry_max_delay == 60.0
        assert outbound.retry_max_attempts == 10
        assert outbound.retry_jitter == 0.2
        assert outbound.relay_lease_ttl == 30.0
        assert outbound.poll_interval == 0.5

        registry = RegistryConfig(transport=transport)
        assert registry.heartbeat_interval_seconds == 10.0
        assert registry.resources_ttl_seconds == 30.0

        config = FlowConfig(inbound=inbound, outbound=outbound, registry=registry)
        assert config.inbound is inbound

    def test_invalid_config_rejected(self):
        with pytest.raises(ValueError):
            FlowConfig()
        with pytest.raises(ValueError):
            InboundConfig(source=InMemoryTaskSource(), batch_size=0)
        with pytest.raises(ValueError):
            OutboundConfig(sink=InMemoryEventSink(), batch_max_events=0)
        with pytest.raises(ValueError):
            OutboundConfig(sink=InMemoryEventSink(), retry_max_delay=0.5)
        with pytest.raises(ValueError):
            OutboundConfig(sink=InMemoryEventSink(), retry_jitter=1.5)
        with pytest.raises(ValueError):
            OutboundConfig(sink=InMemoryEventSink(), target_id="")
        with pytest.raises(ValueError):
            RegistryConfig(transport=InMemoryInstanceRegistry(), instance_id="")
        with pytest.raises(TypeError):
            FlowConfig(inbound="bad")
        with pytest.raises(TypeError):
            FlowConfig(outbound="bad")
        with pytest.raises(TypeError):
            FlowConfig(extra_outbounds=("bad",))
        with pytest.raises(ValueError, match="unique"):
            FlowConfig(
                outbound=OutboundConfig(sink=InMemoryEventSink(), target_id="dup"),
                extra_outbounds=(
                    OutboundConfig(sink=InMemoryEventSink(), target_id="dup"),
                ),
            )
        only_extra = FlowConfig(
            extra_outbounds=(
                OutboundConfig(sink=InMemoryEventSink(), target_id="webhook-a"),
            )
        )
        assert [item.target_id for item in only_extra.outbound_configs] == ["webhook-a"]


class TestFlowIntegrationAttach:
    def test_attach_rejects_inbound_on_memory_backend(self):
        pool = TaskPool(config=_memory_pool_config())
        with pytest.raises(ValueError, match="sqlite or redis"):
            FlowIntegration.attach(
                pool,
                FlowConfig(inbound=InboundConfig(source=InMemoryTaskSource())),
            )

    def test_attach_rejects_outbound_without_event_store(self):
        pool = TaskPool(config=_memory_pool_config())
        with pytest.raises(ValueError, match="event_store"):
            FlowIntegration.attach(
                pool,
                FlowConfig(outbound=OutboundConfig(sink=InMemoryEventSink())),
            )

    def test_attach_rejects_invalid_port(self):
        pool = TaskPool(
            config=_memory_pool_config(
                storage_type="memory",
                event_store=EventStoreConfig(enabled=True),
            )
        )
        with pytest.raises(TypeError, match="missing required methods"):
            FlowIntegration.attach(
                pool,
                FlowConfig(registry=RegistryConfig(transport=object())),
            )

    def test_attach_rejects_non_pool_target(self):
        config = FlowConfig(registry=RegistryConfig(transport=InMemoryInstanceRegistry()))
        with pytest.raises(TypeError):
            FlowIntegration.attach(object(), config)

    async def test_attach_sqlite_ports_start_and_stop(self, tmp_path):
        source = InMemoryTaskSource()
        sink = InMemoryEventSink()
        transport = InMemoryInstanceRegistry()
        pool = TaskPool(
            config=TaskPoolConfig.production(
                "sqlite",
                sqlite_path=str(tmp_path / "flow.db"),
                durable_events=True,
            )
        )
        integration = FlowIntegration.attach(
            pool,
            FlowConfig(
                inbound=InboundConfig(source=source),
                outbound=OutboundConfig(sink=sink),
                registry=RegistryConfig(transport=transport),
            ),
        )
        with pytest.raises(RuntimeError, match="already attached"):
            FlowIntegration.attach(
                pool,
                FlowConfig(registry=RegistryConfig(transport=InMemoryInstanceRegistry())),
            )

        pool.start()
        try:
            assert integration.started is True
            assert source.started is True
            assert sink.started is True
            assert transport.started is True
        finally:
            pool.shutdown(graceful=False, timeout=1)

        assert integration.started is False
        assert source.started is False
        assert sink.started is False
        assert transport.started is False

    async def test_attach_after_start_rejected(self):
        pool = TaskPool(config=_memory_pool_config())
        pool.start()
        try:
            with pytest.raises(RuntimeError, match=r"before TaskPool\.start"):
                FlowIntegration.attach(
                    pool,
                    FlowConfig(
                        registry=RegistryConfig(transport=InMemoryInstanceRegistry())
                    ),
                )
        finally:
            pool.shutdown(graceful=False, timeout=1)

    async def test_attach_to_scheduler(self):
        from neotask import SchedulerConfig, TaskScheduler

        transport = InMemoryInstanceRegistry()
        scheduler = TaskScheduler(config=SchedulerConfig.memory())
        integration = FlowIntegration.attach(
            scheduler,
            FlowConfig(registry=RegistryConfig(transport=transport)),
        )
        scheduler.start()
        try:
            assert integration.started is True
            assert transport.started is True
        finally:
            scheduler.shutdown(graceful=False, timeout=1)
        assert transport.started is False

    async def test_start_rolls_back_already_started_ports(self, tmp_path):
        source = InMemoryTaskSource()
        pool = TaskPool(
            config=TaskPoolConfig(
                storage_type=StorageType.SQLITE,
                sqlite_path=str(tmp_path / "rollback.db"),
                enable_metrics=False,
                enable_health_check=False,
                enable_reclaimer=False,
                enable_heartbeat=False,
                maintenance_enabled=False,
            )
        )
        integration = FlowIntegration(
            pool,
            FlowConfig(
                inbound=InboundConfig(source=source),
                registry=RegistryConfig(transport=_FailingTransport()),
            ),
        )
        with pytest.raises(RuntimeError, match="transport down"):
            await integration.on_start()
        assert source.started is False
        assert integration.started is False

    def test_error_code_constants(self):
        assert InboundErrorCode.SCHEMA_INVALID == "SCHEMA_INVALID"
        assert TargetErrorCode.MAX_ATTEMPTS == "DELIVERY_MAX_ATTEMPTS"
        assert RegistrationErrorCode.REJECTED == "REGISTRATION_REJECTED"
