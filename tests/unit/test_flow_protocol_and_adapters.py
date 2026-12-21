"""v2.0 协议映射与 NeoFlow Redis Streams 适配器测试（无外部依赖）。"""

import copy
import json

import pytest

from neotask.flow import protocol
from neotask.flow.adapters.redis_stream import (
    NeoFlowAdapterConfig,
    NeoFlowEventSink,
    NeoFlowInstanceRegistry,
    NeoFlowTaskSource,
    RedisStreamTransport,
)
from neotask.flow.errors import (
    AdapterError,
    RegistryUnavailableError,
    TargetErrorCode,
)
from neotask.flow.models import OutboundEvent, RegistrationPayload, SourceMessage


def dispatch_document(**overrides):
    document = {
        "assignment": {
            "assignment_id": "assign-1001",
            "contract_version": "0.4.0",
            "workflow_run_id": "run-1001",
            "node_id": "node-a",
            "node_execution_id": "node-exec-1001",
            "task_id": "task-1001",
            "execution_id": "exec-1001",
            "agent_id": "neotask",
            "agent_version": "1.0.0",
            "capability_requirements": [
                {"capability_type": "noop", "version_constraint": ">=1.0.0"}
            ],
            "target": {
                "worker_id": "worker-001",
                "worker_instance_id": "worker-instance-001",
                "neotask_instance_id": "neotask-001",
            },
            "lease": {
                "lease_id": "lease-1001",
                "assignment_id": "assign-1001",
                "fencing_token": 7,
                "lease_status": "ACTIVE",
                "owner": {
                    "worker_id": "worker-001",
                    "worker_instance_id": "worker-instance-001",
                    "neotask_instance_id": "neotask-001",
                },
                "issued_at": "2026-11-26T10:00:00Z",
                "expires_at": "2026-11-26T10:05:00Z",
                "renew_count": 0,
            },
            "priority": 50,
            "attempt": 1,
            "dispatched_at": "2026-11-26T10:00:00Z",
            "accept_deadline_at": "2026-11-26T10:00:30Z",
        },
        "task": {
            "task_id": "task-1001",
            "contract_version": "0.4.0",
            "task_type": "noop",
            "workflow_id": "workflow-1001",
            "workflow_run_id": "run-1001",
            "node_id": "node-a",
            "task_input": {"value": 42},
            "required_capabilities": [{"capability_type": "noop"}],
            "priority": 50,
            "task_group": "analysis",
            "timeout_ms": 30000,
            "dispatch_id": "dispatch-1001",
            "idempotency_key": "assign-1001-task-1001",
            "created_at": "2026-11-26T10:00:00Z",
            "expires_at": "2026-11-26T10:05:00Z",
        },
    }
    document.update(overrides)
    return document


class TestProtocolBuilders:
    def test_registration_and_heartbeat_contract_shapes(self):
        advertisement = protocol.build_capability_advertisement(
            worker_id="worker-001",
            worker_instance_id="worker-instance-001",
            agent_id="neotask",
            agent_version="1.0.0",
            capability_types=["noop"],
            reported_at="2026-12-21T00:00:00Z",
        )
        assert advertisement["capabilities"] == [
            {"capability_type": "noop", "capability_version": "1.0.0"}
        ]
        registration = protocol.build_runtime_registration(
            registration_id="registration-001",
            neotask_instance_id="neotask-001",
            worker_id="worker-001",
            worker_instance_id="worker-instance-001",
            runtime_version="2.0.0",
            advertisements=[advertisement],
            registered_at="2026-12-21T00:00:00Z",
        )
        assert registration["contract_version"] == protocol.CONTRACT_VERSION
        assert registration["registration_id"] == "registration-001"
        assert registration["advertisements"][0]["agent_id"] == "neotask"

        heartbeat = protocol.build_worker_heartbeat(
            heartbeat_id="heartbeat-1",
            worker_id="worker-001",
            worker_instance_id="worker-instance-001",
            sequence=1,
            sent_at="2026-12-21T00:00:01Z",
            active_execution_count=1,
            queued_execution_count=2,
        )
        assert heartbeat["subject_type"] == "WORKER_INSTANCE"
        assert heartbeat["subject_id"] == "worker-instance-001"
        assert heartbeat["worker_status"] == "READY"
        assert heartbeat["active_execution_count"] == 1
        assert heartbeat["queued_execution_count"] == 2

    def test_utc_helpers_roundtrip(self):
        text = protocol.utc_now_iso(1766275200.0)
        assert text.endswith("Z")
        assert protocol.parse_utc_epoch(text) == pytest.approx(1766275200.0)


class TestAssignmentDispatch:
    def test_parse_and_submit_mapping(self):
        dispatch = protocol.parse_assignment_dispatch(
            dispatch_document(),
            worker_id="worker-001",
            worker_instance_id="worker-instance-001",
            neotask_instance_id="neotask-001",
            supported_capabilities=["noop"],
            now=protocol.parse_utc_epoch("2026-11-26T10:00:10Z"),
        )
        kwargs = dispatch.submit_kwargs()
        assert kwargs["task_id"] == "task-1001"
        assert kwargs["priority"].value == 2
        assert kwargs["ttl"] == 30
        assert kwargs["task_type"] == "noop"
        assert kwargs["group"] == "analysis"
        assert kwargs["idempotency_key"] == "assign-1001-task-1001"
        assert kwargs["data"]["value"] == 42
        meta = kwargs["data"]["__helpenx__"]
        assert meta["execution_id"] == "exec-1001"
        assert meta["assignment_id"] == "assign-1001"
        assert meta["assignment_generation"] == 7
        assert meta["fencing_token"] == 7
        assert meta["workflow_id"] == "workflow-1001"

        ack = protocol.build_assignment_acknowledgement(dispatch, status="ACCEPTED")
        assert ack["assignment_id"] == "assign-1001"
        assert ack["status"] == "ACCEPTED"
        assert ack["fencing_token"] == 7
        assert "rejection_code" not in ack

        rejected = protocol.build_assignment_acknowledgement(
            dispatch,
            status="REJECTED",
            rejection_code=protocol.REJECT_CAPABILITY_MISMATCH,
            rejection_message="missing",
        )
        assert rejected["rejection_code"] == protocol.REJECT_CAPABILITY_MISMATCH

    def test_rejects_target_expiry_capability_and_sandbox(self):
        now = protocol.parse_utc_epoch("2026-11-26T10:00:10Z")
        with pytest.raises(protocol.AssignmentError) as exc:
            protocol.parse_assignment_dispatch(
                dispatch_document(), worker_instance_id="other", now=now
            )
        assert exc.value.rejection_code == protocol.REJECT_INVALID_TARGET

        expired = copy.deepcopy(dispatch_document())
        expired["assignment"]["lease"]["expires_at"] = "2026-11-26T09:59:59Z"
        with pytest.raises(protocol.AssignmentError) as exc:
            protocol.parse_assignment_dispatch(expired, now=now)
        assert exc.value.rejection_code == protocol.REJECT_TASK_EXPIRED

        with pytest.raises(protocol.AssignmentError) as exc:
            protocol.parse_assignment_dispatch(
                dispatch_document(), supported_capabilities=["other"], now=now
            )
        assert exc.value.rejection_code == protocol.REJECT_CAPABILITY_MISMATCH

        wrong_type = dispatch_document()
        wrong_type["task"]["task_type"] = "shell"
        with pytest.raises(protocol.AssignmentError) as exc:
            protocol.parse_assignment_dispatch(wrong_type, supported_capabilities=["noop"], now=now)
        assert exc.value.rejection_code == protocol.REJECT_UNSUPPORTED_TASK_TYPE

        sandboxed = copy.deepcopy(dispatch_document())
        sandboxed["task"]["execution_trust"] = "UNTRUSTED"
        sandboxed["task"]["sandbox_policy"] = {"network": "deny"}
        with pytest.raises(protocol.AssignmentError) as exc:
            protocol.parse_assignment_dispatch(sandboxed, now=now)
        assert exc.value.rejection_code == protocol.REJECT_SANDBOX_UNAVAILABLE

    def test_reserved_task_input_rejected(self):
        document = dispatch_document()
        document["task"]["task_input"] = {"__helpenx__": {}}
        dispatch = protocol.parse_assignment_dispatch(
            document, now=protocol.parse_utc_epoch("2026-11-26T10:00:10Z")
        )
        with pytest.raises(protocol.AssignmentError) as exc:
            dispatch.submit_kwargs()
        assert exc.value.rejection_code == protocol.REJECT_INVALID_TASK


class TestExecutionPayloadMapping:
    def test_progress_payload(self):
        event = OutboundEvent(
            event_id="evt_1",
            sequence=4,
            event_type="task.progress",
            task_id="task-1001",
            execution_id="exec-1001",
            timestamp=1764237600.0,
            data={"progress": 0.5, "message": "half", "step": 1, "total_steps": 2},
        )
        payload = protocol.build_execution_progress_payload(event)
        assert payload["execution_id"] == "exec-1001"
        assert payload["progress_percent"] == 50.0
        assert payload["progress_stage"] == "step 1/2"
        assert payload["progress_message"] == "half"
        assert payload["sequence"] == 4

    def test_progress_requires_execution_id(self):
        event = OutboundEvent(
            event_id="evt_1",
            sequence=1,
            event_type="task.progress",
            task_id="task-1",
        )
        with pytest.raises(ValueError):
            protocol.build_execution_progress_payload(event)

    @pytest.mark.parametrize(
        ("event_type", "data", "status"),
        [
            ("task.completed", {"answer": 42}, "SUCCEEDED"),
            ("task.completed", {"result": {"answer": 42}, "cost": {"usd": 0.1}}, "SUCCEEDED"),
            ("task.completed", None, "SUCCEEDED"),
            (
                "task.failed",
                {"error": "boom", "error_info": {"code": "X", "retryable": True}},
                "FAILED",
            ),
            ("task.cancelled", {"error_info": {"code": "USER_CANCELLED"}}, "FAILED"),
        ],
    )
    def test_result_payload(self, event_type, data, status):
        event = OutboundEvent(
            event_id="evt_2",
            sequence=5,
            event_type=event_type,
            task_id="task-1001",
            execution_id="exec-1001",
            timestamp=1764237600.0,
            data=data,
        )
        payload = protocol.build_execution_result_payload(event)
        assert payload["result_status"] == status
        assert payload["execution_id"] == "exec-1001"
        assert payload["task_id"] == "task-1001"
        assert payload["reported_at"] == protocol.utc_now_iso(1764237600.0)
        if status == "SUCCEEDED":
            assert isinstance(payload["result_data"], dict)
            assert "error" not in payload
        else:
            assert set(payload["error"]) == {
                "error_code",
                "error_message",
                "retryable",
            }

    def test_result_rejects_unknown_event(self):
        event = OutboundEvent(
            event_id="evt_3",
            sequence=6,
            event_type="task.started",
            task_id="task-1001",
            execution_id="exec-1001",
        )
        with pytest.raises(ValueError):
            protocol.build_execution_result_payload(event)


class _FakeTransport:
    def __init__(self):
        self.published = []
        self.started = 0
        self.stopped = 0

    async def start(self):
        self.started += 1

    async def stop(self):
        self.stopped += 1

    async def publish(self, topic, *, message_id, message_type, subject, payload, headers=None):
        self.published.append(
            {
                "topic": topic,
                "message_id": message_id,
                "message_type": message_type,
                "subject": subject,
                "payload": payload,
            }
        )
        return str(len(self.published))


class TestNeoFlowAdapters:
    async def test_registry_registers_then_heartbeats_immediately(self):
        transport = _FakeTransport()
        registry = NeoFlowInstanceRegistry(
            transport,
            worker_id="worker-001",
            worker_instance_id="worker-instance-001",
            neotask_instance_id="neotask-001",
            agent_id="neotask",
            agent_version="1.0.0",
            capability_types=["noop"],
            runtime_version="2.0.0",
            registration_expires_seconds=30,
        )
        await registry.start()
        payload = RegistrationPayload(
            instance_id="neotask-001",
            version="2.0.0",
            resources={"queue": {"running": 2, "queued": 3}},
            capabilities={"storage": "sqlite"},
            heartbeat_at=1764237600.0,
        )
        await registry.report(payload)
        assert [entry["message_type"] for entry in transport.published] == [
            "runtime.register",
            "runtime.heartbeat",
        ]
        registration = transport.published[0]
        assert registration["topic"] == protocol.TOPIC_RUNTIME_REGISTER
        assert registration["message_id"] == registration["payload"]["registration_id"]
        heartbeat = transport.published[1]
        assert heartbeat["topic"] == protocol.TOPIC_RUNTIME_HEARTBEAT
        assert heartbeat["message_id"] == heartbeat["payload"]["heartbeat_id"]
        assert heartbeat["payload"]["sequence"] == 1
        assert heartbeat["payload"]["active_execution_count"] == 2
        assert heartbeat["payload"]["queued_execution_count"] == 3

        await registry.report(payload)
        assert len(transport.published) == 3
        assert transport.published[2]["payload"]["sequence"] == 2
        await registry.stop()

    async def test_registration_retry_reuses_identical_payload(self):
        transport = _FakeTransport()
        registry = NeoFlowInstanceRegistry(
            transport,
            worker_id="worker-001",
            worker_instance_id="worker-instance-001",
            neotask_instance_id="neotask-001",
            agent_id="neotask",
            agent_version="1.0.0",
            capability_types=["noop"],
            runtime_version="2.0.0",
        )
        await registry.start()

        original_publish = transport.publish
        attempts = []

        async def failing_publish(topic, **kwargs):
            attempts.append((topic, kwargs))
            if len(attempts) == 1:
                raise AdapterError(TargetErrorCode.NETWORK_ERROR, "down")
            return await original_publish(topic, **kwargs)

        transport.publish = failing_publish
        payload = RegistrationPayload(instance_id="neotask-001", version="2.0.0")
        with pytest.raises(RegistryUnavailableError):
            await registry.report(payload)
        await registry.report(payload)
        assert [entry["message_type"] for entry in transport.published] == [
            "runtime.register",
            "runtime.heartbeat",
        ]
        assert attempts[0][1]["payload"] == transport.published[0]["payload"]
        assert transport.published[1]["payload"]["sequence"] == 1
        await registry.stop()

    async def test_event_sink_maps_and_reports_retryable(self):
        transport = _FakeTransport()
        sink = NeoFlowEventSink(transport)
        await sink.start()
        event = OutboundEvent(
            event_id="evt_10",
            sequence=10,
            event_type="task.completed",
            task_id="task-1001",
            execution_id="exec-1001",
            data={"ok": True},
        )
        result = await sink.publish([event], target_id="neoflow")
        assert result.acked_event_ids == ("evt_10",)
        assert transport.published[0]["topic"] == protocol.TOPIC_EXECUTION_RESULT_IN
        assert transport.published[0]["message_type"] == protocol.TYPE_EXECUTION_SUCCEEDED
        assert transport.published[0]["message_id"] == "neotask:evt_10"

        other_transport = _FakeTransport()
        other_sink = NeoFlowEventSink(other_transport, producer_id="worker-002")
        await other_sink.publish([event], target_id="neoflow")
        assert other_transport.published[0]["message_id"] == "worker-002:evt_10"

        async def broken_publish(*args, **kwargs):
            raise AdapterError(TargetErrorCode.TIMEOUT, "slow")

        transport.publish = broken_publish
        failed = await sink.publish([event], target_id="neoflow")
        assert failed.retryable == {"evt_10": TargetErrorCode.NETWORK_ERROR}
        await sink.stop()

    async def test_event_sink_acks_unrelated_events(self):
        transport = _FakeTransport()
        sink = NeoFlowEventSink(transport)
        event = OutboundEvent(
            event_id="evt_11",
            sequence=11,
            event_type="task.created",
            task_id="task-1001",
        )
        result = await sink.publish([event], target_id="neoflow")
        assert result.acked_event_ids == ("evt_11",)
        assert transport.published == []

    def test_adapter_config_defaults(self):
        config = NeoFlowAdapterConfig(
            redis_url="redis://localhost:6379/0",
            worker_instance_id="worker-instance-001",
            capability_types=["noop"],
        )
        assert config.worker_id == "worker-instance-001"
        assert config.neotask_instance_id == "worker-instance-001"
        assert config.runtime_version
        assert config.prefix == "neoflow"
        assert config.environment == "development"


class TestRedisStreamParsing:
    def test_envelope_roundtrip_fields(self):
        message = RedisStreamTransport._to_source_message(
            topic="out:execution.assign.worker-instance-001",
            stream_key="neoflow:development:out:execution.assign.worker-instance-001",
            redis_id="1-0",
            fields={
                "message_id": "msg-1",
                "message_type": "execution.assign",
                "subject": "assign-1",
                "payload": json.dumps({"hello": "world"}),
                "headers": json.dumps({"trace_id": "t1"}),
            },
            redelivered=False,
        )
        assert isinstance(message, SourceMessage)
        assert message.delivery_id.endswith("|1-0")
        body = json.loads(message.body)
        assert body["payload"] == {"hello": "world"}
        assert body["headers"] == {"trace_id": "t1"}
        assert body["topic"] == "out:execution.assign.worker-instance-001"
        assert "payload_error" not in body

    def test_invalid_payload_marks_error(self):
        message = RedisStreamTransport._to_source_message(
            topic="t",
            stream_key="s",
            redis_id="2-0",
            fields={
                "message_id": "msg-2",
                "message_type": "execution.assign",
                "subject": "assign-1",
                "payload": "{bad",
                "headers": "{}",
            },
            redelivered=True,
        )
        body = json.loads(message.body)
        assert message.redelivered is True
        assert "payload_error" in body


def test_flow_task_source_topics():
    transport = RedisStreamTransport("redis://localhost:6379/0")
    source = NeoFlowTaskSource(transport, worker_instance_id="worker-instance-001")
    assert source.topics == (
        "out:execution.control.worker-instance-001",
        "out:execution.assign.worker-instance-001",
    )
    assert transport.stream_key("in:runtime.register") == (
        "neoflow:development:in:runtime.register"
    )
