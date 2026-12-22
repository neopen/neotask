"""v2.0 执行面主动端口：Lease 续期、Checkpoint 上报与 Inventory 上报测试。"""

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from neotask.flow import (
    ExecutionConfig,
    ExecutionReporter,
    InMemoryExecutionChannel,
    protocol,
)
from neotask.flow.adapters.redis_stream import NeoFlowExecutionChannel
from neotask.flow.config import FlowConfig
from neotask.flow.integration import FlowIntegration
from neotask.models.task import TaskStatus

BASE = 1_800_000_000.0


def _iso(epoch: float) -> str:
    return protocol.utc_now_iso(epoch)


def _meta(**overrides):
    meta = {
        "task_id": "task-1",
        "execution_id": "exec-1",
        "assignment_id": "assign-1",
        "assignment_generation": 3,
        "fencing_token": 3,
        "lease_id": "lease-1",
        "lease_issued_at": _iso(BASE),
        "lease_expires_at": _iso(BASE + 300),
    }
    meta.update(overrides)
    return meta


def _task(
    task_id="task-1",
    *,
    status=TaskStatus.RUNNING,
    meta=None,
    checkpoint_version=0,
    completed_at=None,
):
    data = {}
    if meta is not None:
        data["__helpenx__"] = meta
    return SimpleNamespace(
        task_id=task_id,
        data=data,
        status=status,
        checkpoint_version=checkpoint_version,
        completed_at=completed_at,
    )


class _FakeCheckpointRepo:
    def __init__(self, records=None):
        self.records = records or {}

    async def load(self, task_id, version):
        return self.records.get((task_id, version))

    async def load_latest(self, task_id):
        matches = [record for (tid, _), record in self.records.items() if tid == task_id]
        if not matches:
            return None
        return max(matches, key=lambda item: item.version)


class _FakeLifecycle:
    def __init__(self, tasks, checkpoint_repo=None):
        self.tasks = list(tasks)
        self._checkpoint_repo = checkpoint_repo or _FakeCheckpointRepo()

    async def list_tasks(self, status=None, limit=100, offset=0):
        values = list(self.tasks)
        if status is not None:
            values = [task for task in values if task.status == status]
        return values[offset : offset + limit]

    async def get_task(self, task_id, refresh=False):
        for task in self.tasks:
            if task.task_id == task_id:
                return task
        return None


class _FakePool:
    def __init__(self, tasks, checkpoint_repo=None):
        self._lifecycle = _FakeLifecycle(tasks, checkpoint_repo)
        self.event_bus = None


def _channel(**kwargs):
    defaults = {
        "worker_instance_id": "worker-instance-1",
        "neotask_instance_id": "neotask-1",
    }
    defaults.update(kwargs)
    return InMemoryExecutionChannel(**defaults)


def _config(channel, **overrides):
    defaults = {
        "transport": channel,
        "poll_interval_seconds": 0.05,
        "response_batch_size": 10,
        "response_block_seconds": 0.0,
        "inventory_interval_seconds": 30.0,
        "lease_retry_seconds": 1.0,
        "checkpoint_retry_seconds": 2.0,
    }
    defaults.update(overrides)
    return ExecutionConfig(**defaults)


def _response_envelope(message_type, payload, *, subject="assign-1", message_id="resp-1"):
    return json.dumps(
        {
            "message_id": message_id,
            "message_type": message_type,
            "subject": subject,
            "payload": payload,
            "headers": {},
            "topic": "out:test",
        }
    )


def _reporter(pool, channel, **config_overrides):
    return ExecutionReporter(
        pool,
        _config(channel, **config_overrides),
        worker_instance_id="worker-instance-1",
        neotask_instance_id="neotask-1",
        clock=lambda: BASE,
    )


class TestLeaseRenewalPort:
    async def test_renews_at_two_thirds_and_retries_same_renewal_id(self):
        task = _task(meta=_meta())
        channel = _channel()
        reporter = _reporter(_FakePool([task]), channel)

        await reporter.tick(now=BASE + 199.0, force_inventory=False)
        assert channel.lease_renewals == []

        await reporter.tick(now=BASE + 200.0, force_inventory=False)
        assert len(channel.lease_renewals) == 1
        first_message_id, first_payload = channel.lease_renewals[0]
        assert first_payload["assignment_id"] == "assign-1"
        assert first_payload["lease_id"] == "lease-1"
        assert first_payload["fencing_token"] == 3
        assert first_payload["worker_instance_id"] == "worker-instance-1"
        assert first_payload["neotask_instance_id"] == "neotask-1"
        assert first_payload["requested_at"] == _iso(BASE + 200.0)
        renewal_id = first_payload["renewal_id"]

        await reporter.tick(now=BASE + 200.5, force_inventory=False)
        assert len(channel.lease_renewals) == 1

        await reporter.tick(now=BASE + 201.1, force_inventory=False)
        assert len(channel.lease_renewals) == 2
        second_message_id, second_payload = channel.lease_renewals[1]
        assert second_payload["renewal_id"] == renewal_id
        assert second_message_id != first_message_id
        assert reporter.stats["lease_requests_sent"] == 1
        assert reporter.stats["lease_retries"] == 1

        channel.push_response(
            _response_envelope(
                protocol.TYPE_LEASE_RENEWED,
                {
                    "lease_id": "lease-1",
                    "assignment_id": "assign-1",
                    "fencing_token": 3,
                    "lease_status": "ACTIVE",
                    "owner": {
                        "worker_id": "worker-1",
                        "worker_instance_id": "worker-instance-1",
                    },
                    "issued_at": _iso(BASE),
                    "expires_at": _iso(BASE + 600),
                    "renew_count": 1,
                },
                subject="assign-1",
                message_id="lease-resp-1",
            )
        )
        await reporter.tick(now=BASE + 201.2, force_inventory=False)
        assert reporter.stats["lease_accepted"] == 1
        assert len(channel.acked_responses) == 1
        assert len(reporter.leases) == 1
        state = next(iter(reporter.leases.values()))
        assert state.expires_at == pytest.approx(BASE + 600)
        assert state.pending is None

        # 新有效期 2/3 处之前不重复发起续期
        await reporter.tick(now=BASE + 300.0, force_inventory=False)
        assert len(channel.lease_renewals) == 2

    async def test_rejected_lease_response_marks_expired(self):
        task = _task(meta=_meta())
        channel = _channel()
        reporter = _reporter(_FakePool([task]), channel)
        await reporter.tick(now=BASE + 210.0, force_inventory=False)
        assert len(channel.lease_renewals) == 1

        channel.push_response(
            _response_envelope(
                protocol.TYPE_LEASE_RENEWED,
                {
                    "error_code": "LEASE_NOT_ACTIVE",
                    "error_category": "AUTHORIZATION",
                    "message": "lease is not active",
                    "occurred_at": _iso(BASE + 210.5),
                    "classification": {
                        "error_category": "AUTHORIZATION",
                        "severity": "ERROR",
                        "retryable": False,
                    },
                    "context": {"component": "neoflow", "operation": "lease-renewal"},
                },
                subject="assign-1",
                message_id="lease-err-1",
            )
        )
        await reporter.tick(now=BASE + 210.6, force_inventory=False)
        state = next(iter(reporter.leases.values()))
        assert state.expired is True
        assert state.last_error == "LEASE_NOT_ACTIVE"
        assert reporter.stats["lease_rejected"] == 1
        assert reporter.stats["lease_expired"] == 0

        # 终态任务不再保留租约状态
        task.status = TaskStatus.SUCCESS
        await reporter.tick(now=BASE + 211.0, force_inventory=False)
        assert reporter.leases == {}


class TestCheckpointPort:
    async def test_reports_latest_checkpoint_and_retries_until_ack(self):
        task = _task(meta=_meta(), checkpoint_version=2)
        repo = _FakeCheckpointRepo(
            {
                ("task-1", 2): SimpleNamespace(
                    task_id="task-1",
                    version=2,
                    state={"x": 1},
                    created_at=datetime.fromtimestamp(BASE - 5, tz=timezone.utc),
                )
            }
        )
        channel = _channel()
        reporter = _reporter(_FakePool([task], repo), channel)

        await reporter.tick(now=BASE + 1.0, force_inventory=False)
        assert len(channel.checkpoints) == 1
        message_id, payload = channel.checkpoints[0]
        assert payload["checkpoint_id"] == "exec-1:checkpoint:2"
        assert payload["execution_id"] == "exec-1"
        assert payload["assignment_id"] == "assign-1"
        assert payload["fencing_token"] == 3
        assert payload["sequence"] == 2
        assert payload["state_version"] == 2
        assert payload["resource"]["resource_type"] == "OTHER"
        assert payload["resource"]["resource_version"] == "2"
        assert payload["resource"]["resource_id"] == "task-1:checkpoint:2"
        assert payload["created_at"] == _iso(BASE - 5)

        await reporter.tick(now=BASE + 1.5, force_inventory=False)
        assert len(channel.checkpoints) == 1

        await reporter.tick(now=BASE + 3.1, force_inventory=False)
        assert len(channel.checkpoints) == 2
        retry_message_id, retry_payload = channel.checkpoints[1]
        assert retry_message_id != message_id
        assert retry_payload["checkpoint_id"] == payload["checkpoint_id"]
        assert reporter.stats["checkpoints_retried"] == 1

        channel.push_response(
            _response_envelope(
                protocol.TYPE_CHECKPOINT_ACK,
                {
                    "report_id": retry_message_id,
                    "checkpoint_id": payload["checkpoint_id"],
                    "execution_id": "exec-1",
                    "assignment_id": "assign-1",
                    "fencing_token": 3,
                    "status": "ACCEPTED",
                    "acknowledged_at": _iso(BASE + 3.2),
                },
                subject=payload["checkpoint_id"],
                message_id="cp-ack-1",
            )
        )
        await reporter.tick(now=BASE + 3.3, force_inventory=False)
        assert reporter.stats["checkpoints_acked"] == 1
        assert len(channel.acked_responses) == 1

        await reporter.tick(now=BASE + 10.0, force_inventory=False)
        assert len(channel.checkpoints) == 2

        task.checkpoint_version = 3
        await reporter.tick(now=BASE + 10.5, force_inventory=False)
        assert len(channel.checkpoints) == 3
        assert channel.checkpoints[-1][1]["checkpoint_id"] == "exec-1:checkpoint:3"

    async def test_rejected_checkpoint_is_not_retried(self):
        task = _task(meta=_meta(), checkpoint_version=1)
        channel = _channel()
        reporter = _reporter(_FakePool([task]), channel)
        await reporter.tick(now=BASE + 1.0, force_inventory=False)
        assert len(channel.checkpoints) == 1
        message_id, payload = channel.checkpoints[0]
        channel.push_response(
            _response_envelope(
                protocol.TYPE_CHECKPOINT_ACK,
                {
                    "report_id": message_id,
                    "checkpoint_id": payload["checkpoint_id"],
                    "execution_id": "exec-1",
                    "status": "REJECTED",
                    "error": {"error_code": "CHECKPOINT_STALE"},
                    "acknowledged_at": _iso(BASE + 1.1),
                },
                message_id="cp-reject-1",
            )
        )
        await reporter.tick(now=BASE + 1.2, force_inventory=False)
        assert reporter.stats["checkpoints_rejected"] == 1
        await reporter.tick(now=BASE + 10.0, force_inventory=False)
        assert len(channel.checkpoints) == 1


class TestInventoryPort:
    async def test_inventory_reports_active_and_recent_terminal(self):
        tasks = [
            _task("running", status=TaskStatus.RUNNING, meta=_meta()),
            _task(
                "waiting",
                status=TaskStatus.WAITING,
                meta=_meta(
                    task_id="task-wait",
                    execution_id="exec-wait",
                    assignment_id="assign-wait",
                    fencing_token=4,
                    assignment_generation=4,
                ),
                checkpoint_version=1,
            ),
            _task(
                "done",
                status=TaskStatus.SUCCESS,
                meta=_meta(
                    task_id="task-done",
                    execution_id="exec-done",
                    assignment_id="assign-done",
                ),
                completed_at=datetime.fromtimestamp(BASE - 10, tz=timezone.utc),
            ),
            _task(
                "old",
                status=TaskStatus.FAILED,
                meta=_meta(
                    task_id="task-old",
                    execution_id="exec-old",
                    assignment_id="assign-old",
                ),
                completed_at=datetime.fromtimestamp(BASE - 1000, tz=timezone.utc),
            ),
            _task("plain", status=TaskStatus.RUNNING, meta=None),
        ]
        channel = _channel()
        reporter = _reporter(_FakePool(tasks), channel)
        await reporter.tick(now=BASE + 1.0)
        assert len(channel.inventories) == 1
        payload = channel.inventories[0]
        assert payload["worker_instance_id"] == "worker-instance-1"
        assert payload["neotask_instance_id"] == "neotask-1"
        assert payload["inventory_id"].startswith("inventory-worker-instance-1-")
        states = {entry["task_id"]: entry["state"] for entry in payload["executions"]}
        assert states == {
            "running": "RUNNING",
            "waiting": "WAITING",
            "done": "SUCCEEDED",
        }
        waiting = next(entry for entry in payload["executions"] if entry["task_id"] == "waiting")
        assert waiting["fencing_token"] == 4
        assert waiting["checkpoint_id"] == "exec-wait:checkpoint:1"

        await reporter.tick(now=BASE + 2.0)
        assert len(channel.inventories) == 1
        await reporter.tick(now=BASE + 32.0)
        assert len(channel.inventories) == 2

    async def test_malformed_response_is_dead_lettered(self):
        channel = _channel()
        reporter = _reporter(_FakePool([]), channel)
        channel.push_response("not-json", delivery_id="bad-1")
        channel.push_response(
            _response_envelope("execution.unknown", {}, message_id="bad-2"),
            delivery_id="bad-2",
        )
        await reporter.tick(now=BASE, force_inventory=False)
        assert len(channel.dead_letters) == 2
        assert len(channel.acked_responses) == 0
        assert reporter.stats["response_errors"] == 2


class TestProtocolAndAdapterChannel:
    def test_assignment_meta_includes_lease_timeline(self):
        document = {
            "assignment": {
                "assignment_id": "assign-1",
                "execution_id": "exec-1",
                "task_id": "task-1",
                "node_execution_id": "node-exec-1",
                "agent_id": "neotask",
                "agent_version": "1.0.0",
                "attempt": 1,
                "target": {
                    "worker_id": "worker-1",
                    "worker_instance_id": "worker-instance-1",
                },
                "lease": {
                    "lease_id": "lease-1",
                    "assignment_id": "assign-1",
                    "fencing_token": 2,
                    "lease_status": "ACTIVE",
                    "issued_at": _iso(BASE),
                    "expires_at": _iso(BASE + 300),
                    "renew_count": 0,
                },
                "accept_deadline_at": _iso(BASE + 30),
            },
            "task": {
                "task_id": "task-1",
                "contract_version": "0.4.0",
                "task_type": "noop",
                "workflow_id": "wf-1",
                "workflow_run_id": "run-1",
                "node_id": "node-a",
                "task_input": {"value": 1},
                "required_capabilities": [{"capability_type": "noop"}],
                "priority": 50,
                "timeout_ms": 30000,
                "dispatch_id": "dispatch-1",
                "idempotency_key": "key-1",
                "created_at": _iso(BASE),
            },
        }
        dispatch = protocol.parse_assignment_dispatch(document, now=BASE + 1)
        kwargs = dispatch.submit_kwargs()
        meta = kwargs["data"]["__helpenx__"]
        assert meta["lease_issued_at"] == _iso(BASE)
        assert meta["lease_expires_at"] == _iso(BASE + 300)
        assert meta["lease_renew_count"] == 0

    def test_builders_shape(self):
        renewal = protocol.build_lease_renewal_payload(
            renewal_id="renewal-1",
            lease_id="lease-1",
            assignment_id="assign-1",
            fencing_token=2,
            worker_instance_id="worker-instance-1",
            requested_at=_iso(BASE),
            requested_expires_at=_iso(BASE + 300),
        )
        assert set(renewal) == {
            "renewal_id",
            "lease_id",
            "assignment_id",
            "fencing_token",
            "worker_instance_id",
            "requested_at",
            "requested_expires_at",
        }
        checkpoint = protocol.build_checkpoint_payload(
            checkpoint_id="cp-1",
            execution_id="exec-1",
            assignment_id="assign-1",
            fencing_token=2,
            sequence=1,
            state_version=4,
            resource={"resource_id": "res-1", "resource_type": "OTHER"},
            created_at=_iso(BASE),
        )
        assert set(checkpoint) == {
            "checkpoint_id",
            "execution_id",
            "assignment_id",
            "fencing_token",
            "sequence",
            "state_version",
            "resource",
            "created_at",
        }
        inventory = protocol.build_inventory_payload(
            inventory_id="inv-1",
            worker_instance_id="worker-instance-1",
            reported_at=_iso(BASE),
            executions=[
                {
                    "task_id": "task-1",
                    "execution_id": "exec-1",
                    "assignment_id": "assign-1",
                    "fencing_token": 2,
                    "state": "RUNNING",
                }
            ],
        )
        assert inventory["executions"][0]["state"] == "RUNNING"
        assert inventory["worker_instance_id"] == "worker-instance-1"

    async def test_redis_execution_channel_topics_and_responses(self):
        transport = _FakeRedisTransport()
        channel = NeoFlowExecutionChannel(
            transport,  # type: ignore[arg-type]
            worker_instance_id="worker-instance-1",
            neotask_instance_id="neotask-1",
        )
        await channel.start()
        assert transport.start_count == 1

        await channel.publish_lease_renewal(
            {"assignment_id": "assign-1", "lease_id": "lease-1"},
            message_id="renew-msg-1",
        )
        await channel.publish_checkpoint({"checkpoint_id": "cp-1"}, message_id="cp-msg-1")
        await channel.publish_inventory({"inventory_id": "inv-1"})

        topics = [(topic, kwargs["message_type"]) for topic, kwargs in transport.published]
        assert topics == [
            ("in:execution.lease.renewal", "execution.lease.renewal"),
            ("in:execution.checkpoint", "execution.checkpoint.persisted"),
            ("in:runtime.inventory", "execution.inventory.reported"),
        ]

        from neotask.flow.models import SourceMessage

        pending = SourceMessage("s|1", "{}")
        fresh = SourceMessage("s|2", "{}")
        transport.pending = [pending]
        transport.fresh = [fresh]
        received = await channel.receive_responses(max_messages=5, block_seconds=0.0)
        assert received == [pending, fresh]
        assert transport.groups == [
            (
                "out:execution.lease.renew.worker-instance-1",
                "neotask-exec-worker-instance-1",
            ),
            (
                "out:execution.checkpoint.acknowledgement.worker-instance-1",
                "neotask-exec-worker-instance-1",
            ),
        ]

        await channel.ack_response(pending)
        assert transport.acked == [("s|1", "neotask-exec-worker-instance-1")]
        await channel.dead_letter_response(fresh, error_code="SCHEMA_INVALID", detail="bad")
        assert transport.dead_lettered[0][0] == "s|2"
        assert transport.dead_lettered[0][1] == "neotask-exec-worker-instance-1"

        await channel.stop()
        assert transport.stop_count == 1


class _FakeRedisTransport:
    def __init__(self):
        self.start_count = 0
        self.stop_count = 0
        self.published = []
        self.groups = []
        self.pending = []
        self.fresh = []
        self.acked = []
        self.dead_lettered = []

    async def start(self):
        self.start_count += 1

    async def stop(self):
        self.stop_count += 1

    async def publish(self, topic, **kwargs):
        self.published.append((topic, kwargs))
        return "1-0"

    async def ensure_group(self, topic, group):
        self.groups.append((topic, group))

    async def read_pending(self, topics, *, group, consumer, count):
        return list(self.pending)

    async def read_group(self, topics, *, group, consumer, count, block_ms=None):
        return list(self.fresh)

    async def ack(self, delivery_id, *, group):
        self.acked.append((delivery_id, group))

    async def dead_letter(self, delivery_id, *, group, error_code, detail="", redelivered_count=0):
        self.dead_lettered.append((delivery_id, group, error_code, detail))


class TestExecutionConfigAndIntegration:
    def test_execution_config_validation(self):
        with pytest.raises(ValueError):
            ExecutionConfig(transport=None)  # type: ignore[arg-type]
        channel = _channel()
        with pytest.raises(ValueError):
            ExecutionConfig(transport=channel, max_inventory_entries=1001)
        with pytest.raises(ValueError):
            ExecutionConfig(transport=channel, poll_interval_seconds=0)
        with pytest.raises(ValueError):
            FlowConfig()

    async def test_integration_creates_execution_reporter_only_when_configured(self, tmp_path):
        from neotask import TaskPool, TaskPoolConfig
        from neotask.models.config import EventStoreConfig, StorageType

        pool = TaskPool(
            config=TaskPoolConfig(
                storage_type=StorageType.SQLITE,
                sqlite_path=str(tmp_path / "tasks.db"),
                enable_metrics=False,
                enable_health_check=False,
                enable_reclaimer=False,
                enable_heartbeat=False,
                maintenance_enabled=False,
                event_store=EventStoreConfig(enabled=True),
                running_persist_delay=0.0,
            )
        )
        channel = _channel()
        integration = FlowIntegration.attach(
            pool,
            FlowConfig(
                execution=ExecutionConfig(
                    transport=channel,
                    poll_interval_seconds=0.05,
                    inventory_interval_seconds=0.1,
                )
            ),
        )
        pool.start()
        try:
            assert integration.execution_reporter is not None
            assert integration.consumer is None
            assert integration.reporter is None
            assert integration.registry_reporter is None
        finally:
            pool.shutdown(graceful=False, timeout=2)
        assert integration.execution_reporter is None
        assert channel.started is False
