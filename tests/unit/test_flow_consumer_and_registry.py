"""v2.0 TaskConsumer 与 RegistryReporter 行为测试。"""

import asyncio
import copy
import json
import time
from types import SimpleNamespace

from neotask.common.exceptions import (
    IdempotencyConflictError,
    QueueFullError,
)
from neotask.flow import (
    InboundConfig,
    InMemoryInstanceRegistry,
    InMemoryTaskSource,
    RegistryConfig,
    RegistryRejectedError,
    RegistryReporter,
    RegistryUnavailableError,
    TaskConsumer,
    protocol,
)
from neotask.models.task import TaskStatus


def dispatch_document():
    return {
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
            "capability_requirements": [{"capability_type": "noop"}],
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


def control_document(
    *,
    control_id="ctrl-1",
    command_type="CANCEL",
    message_type="execution.cancel",
    task_id="task-1001",
    assignment_id="assign-1001",
    fencing_token=7,
    apply_deadline="2026-11-26T10:01:00Z",
):
    return {
        "control_id": control_id,
        "message_type": message_type,
        "command_type": command_type,
        "target": {
            "subject_type": "EXECUTION",
            "subject_id": "exec-1001",
            "execution_id": "exec-1001",
            "task_id": task_id,
            "worker_instance_id": "worker-instance-001",
        },
        "assignment_id": assignment_id,
        "fencing_token": fencing_token,
        "apply_deadline_at": apply_deadline,
        "requested_at": "2026-11-26T10:00:05Z",
        "idempotency_key": "cancel-run-1",
    }


def neoframe(message_type, payload, *, message_id="msg-1", topic="stream"):
    return json.dumps(
        {
            "message_id": message_id,
            "message_type": message_type,
            "subject": message_id,
            "payload": payload,
            "headers": {},
            "topic": topic,
        }
    )


class RecordingSource(InMemoryTaskSource):
    def __init__(self):
        super().__init__()
        self.assignment_acks = []
        self.assignment_rejections = []
        self.control_acks = []
        self.control_results = []
        self._counts = {}

    def note_delivery(self, message):
        count = self._counts.get(message.delivery_id, 0) + 1
        self._counts[message.delivery_id] = count
        return count

    async def publish_assignment_ack(
        self, dispatch, *, status, rejection_code=None, rejection_message=None
    ):
        self.assignment_acks.append(
            {
                "assignment_id": dispatch.assignment_id,
                "status": status,
                "rejection_code": rejection_code,
            }
        )

    async def publish_assignment_rejection(self, **kwargs):
        self.assignment_rejections.append(kwargs)

    async def publish_control_ack(self, **kwargs):
        self.control_acks.append(kwargs)

    async def publish_control_result(self, **kwargs):
        self.control_results.append(kwargs)


class FakePool:
    def __init__(self):
        self.tasks = {}
        self.submit_calls = []
        self.cancelled = []
        self.submit_error = None
        self.paused = 0
        self.resumed = 0

    async def submit_async(self, **kwargs):
        self.submit_calls.append(kwargs)
        if self.submit_error is not None:
            raise self.submit_error
        task_id = kwargs["task_id"]
        if task_id in self.tasks:
            return task_id
        self.tasks[task_id] = SimpleNamespace(
            task_id=task_id,
            data=kwargs["data"],
            node_id="node-a",
            status=TaskStatus.PENDING,
        )
        return task_id

    async def cancel_async(self, task_id):
        task = self.tasks.get(task_id)
        if task is None or task.status.is_terminal():
            return False
        task.status = TaskStatus.CANCELLED
        self.cancelled.append(task_id)
        return True

    async def get_task_async(self, task_id):
        task = self.tasks.get(task_id)
        if task is None:
            return None
        return {
            "task_id": task_id,
            "status": task.status.value,
            "data": task.data,
        }

    async def pause_async(self):
        self.paused += 1

    async def resume_async(self):
        self.resumed += 1

    async def pause_task_async(self, task_id):
        task = self.tasks.get(task_id)
        if task is None or task.status not in (
            TaskStatus.PENDING,
            TaskStatus.RUNNING,
            TaskStatus.WAITING,
        ):
            return False
        task.status = TaskStatus.PAUSED
        return True

    async def resume_task_async(self, task_id):
        task = self.tasks.get(task_id)
        if task is None or task.status != TaskStatus.PAUSED:
            return False
        task.status = TaskStatus.PENDING
        return True


NOW = protocol.parse_utc_epoch("2026-11-26T10:00:10Z")


def make_consumer(pool, source, **overrides):
    defaults = {
        "worker_id": "worker-001",
        "worker_instance_id": "worker-instance-001",
        "neotask_instance_id": "neotask-001",
        "supported_capabilities": ["noop"],
        "now_fn": lambda: NOW,
    }
    defaults.update(overrides)
    return TaskConsumer(
        pool,
        InboundConfig(
            source=source,
            control_retry_max_attempts=defaults.pop("control_retry_max_attempts", 5),
            control_retry_window_seconds=10.0,
        ),
        **defaults,
    )


class TestTaskConsumerAssignments:
    async def test_assignment_accepted_and_duplicate_idempotent(self):
        pool = FakePool()
        source = RecordingSource()
        await source.start()
        consumer = make_consumer(pool, source)
        message = source.push(
            neoframe("execution.assign", dispatch_document(), message_id="assign-1")
        )

        assert await consumer.process_message(message) is True
        assert len(pool.tasks) == 1
        task = pool.tasks["task-1001"]
        assert task.data["value"] == 42
        meta = task.data["__helpenx__"]
        assert meta["execution_id"] == "exec-1001"
        assert meta["assignment_id"] == "assign-1001"
        assert meta["assignment_generation"] == 7
        assert source.assignment_acks == [
            {
                "assignment_id": "assign-1001",
                "status": "ACCEPTED",
                "rejection_code": None,
            }
        ]
        assert source.acknowledged == [message]

        # 重复投递同一条授权：幂等提交并再次确认，不重复创建任务
        assert await consumer.process_message(message) is True
        assert len(pool.submit_calls) == 2
        assert len(source.assignment_acks) == 2
        assert len(source.acknowledged) == 2

    async def test_assignment_expired_rejected_and_dead_lettered(self):
        pool = FakePool()
        source = RecordingSource()
        document = copy.deepcopy(dispatch_document())
        document["assignment"]["lease"]["expires_at"] = "2026-11-26T09:00:00Z"
        message = source.push(neoframe("execution.assign", document))

        consumer = make_consumer(pool, source)
        assert await consumer.process_message(message) is False
        assert pool.submit_calls == []
        assert source.assignment_rejections[0]["assignment_id"] == "assign-1001"
        assert source.assignment_rejections[0]["fencing_token"] == 7
        assert source.assignment_rejections[0]["rejection_code"] == "TASK_EXPIRED"
        dead = await source.list_dead_letters()
        assert dead[0].error_code == "TASK_EXPIRED"
        assert source.acknowledged == []

    async def test_assignment_capability_mismatch_rejected(self):
        pool = FakePool()
        source = RecordingSource()
        message = source.push(neoframe("execution.assign", dispatch_document(), message_id="a-2"))
        consumer = make_consumer(pool, source, supported_capabilities=["other"])
        assert await consumer.process_message(message) is False
        assert source.assignment_rejections[0]["rejection_code"] == "CAPABILITY_MISMATCH"
        assert await source.list_dead_letters()

    async def test_assignment_capacity_retry_then_reject(self):
        pool = FakePool()
        pool.submit_error = QueueFullError(1)
        source = RecordingSource()
        message = source.push(neoframe("execution.assign", dispatch_document(), message_id="a-3"))
        consumer = make_consumer(pool, source, control_retry_max_attempts=2)
        assert await consumer.process_message(message) is False
        assert len(source.retried) == 1
        assert source.retried[0][0] == message
        assert source.assignment_rejections == []

        assert await consumer.process_message(message) is False
        assert source.assignment_rejections[0]["rejection_code"] == "CAPACITY_EXCEEDED"
        dead = await source.list_dead_letters()
        assert dead[0].error_code == "INBOUND_RETRY_EXHAUSTED"

    async def test_assignment_idempotency_conflict_rejected(self):
        pool = FakePool()
        pool.submit_error = IdempotencyConflictError("key", "task-x", "a", "b")
        source = RecordingSource()
        message = source.push(neoframe("execution.assign", dispatch_document(), message_id="a-4"))
        consumer = make_consumer(pool, source)
        assert await consumer.process_message(message) is False
        assert source.assignment_rejections[0]["rejection_code"] == "IDEMPOTENCY_CONFLICT"

    async def test_invalid_json_dead_lettered(self):
        pool = FakePool()
        source = RecordingSource()
        message = source.push("{not-json")
        consumer = make_consumer(pool, source)
        assert await consumer.process_message(message) is False
        dead = await source.list_dead_letters()
        assert dead[0].error_code == "SCHEMA_INVALID"
        assert pool.submit_calls == []


class TestTaskConsumerControls:
    async def _seed_task(self, pool, source, consumer):
        message = source.push(
            neoframe("execution.assign", dispatch_document(), message_id="assign-c")
        )
        assert await consumer.process_message(message) is True

    async def test_cancel_running_task_ack_and_result(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        await self._seed_task(pool, source, consumer)
        message = source.push(neoframe("execution.cancel", control_document(), message_id="ctrl-1"))
        assert await consumer.process_message(message) is True
        assert pool.tasks["task-1001"].status == TaskStatus.CANCELLED
        assert source.control_acks[0]["accepted"] is True
        assert source.control_acks[0]["subject_id"] == "exec-1001"
        assert source.control_results[0]["result_status"] == "COMPLETED"
        assert source.acknowledged[-1] == message

    async def test_cancel_unknown_task_rejected(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        # 未知任务时不会校验 assignment 匹配；需要先判断任务存在
        message = source.push(neoframe("execution.cancel", control_document(), message_id="ctrl-2"))
        assert await consumer.process_message(message) is True
        assert source.control_acks[0]["accepted"] is False
        assert source.control_acks[0]["rejection_code"] == "TARGET_NOT_FOUND"
        assert source.control_results == []

    async def test_cancel_fencing_mismatch_rejected(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        await self._seed_task(pool, source, consumer)
        document = control_document(fencing_token=8)
        message = source.push(neoframe("execution.cancel", document, message_id="ctrl-3"))
        assert await consumer.process_message(message) is True
        assert source.control_acks[0]["accepted"] is False
        assert source.control_acks[0]["rejection_code"] == "INVALID_TARGET"
        assert pool.tasks["task-1001"].status == TaskStatus.PENDING

    async def test_pause_and_resume_running_task(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        await self._seed_task(pool, source, consumer)
        pause = source.push(
            neoframe(
                "execution.pause",
                control_document(
                    control_id="ctrl-4",
                    command_type="PAUSE",
                    message_type="execution.pause",
                ),
                message_id="ctrl-4",
            )
        )
        assert await consumer.process_message(pause) is True
        assert pool.tasks["task-1001"].status == TaskStatus.PAUSED
        assert source.control_acks[0]["accepted"] is True
        assert source.control_results[0]["result_status"] == "COMPLETED"

        resume = source.push(
            neoframe(
                "execution.resume",
                control_document(
                    control_id="ctrl-5",
                    command_type="RESUME",
                    message_type="execution.resume",
                ),
                message_id="ctrl-5",
            )
        )
        assert await consumer.process_message(resume) is True
        assert pool.tasks["task-1001"].status == TaskStatus.PENDING
        assert source.control_acks[1]["accepted"] is True
        assert source.control_results[1]["result_status"] == "COMPLETED"

    async def test_pause_already_paused_is_idempotent(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        await self._seed_task(pool, source, consumer)
        pool.tasks["task-1001"].status = TaskStatus.PAUSED
        document = control_document(
            control_id="ctrl-6",
            command_type="PAUSE",
            message_type="execution.pause",
        )
        message = source.push(neoframe("execution.pause", document, message_id="ctrl-6"))
        assert await consumer.process_message(message) is True
        assert source.control_acks[0]["accepted"] is True
        assert source.control_results[0]["result_status"] == "COMPLETED"

    async def test_resume_active_task_is_not_applicable(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        await self._seed_task(pool, source, consumer)
        document = control_document(
            control_id="ctrl-7",
            command_type="RESUME",
            message_type="execution.resume",
        )
        message = source.push(neoframe("execution.resume", document, message_id="ctrl-7"))
        assert await consumer.process_message(message) is True
        assert source.control_acks[0]["accepted"] is True
        assert source.control_results[0]["result_status"] == "NOT_APPLICABLE"

    async def test_expired_control_rejected(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        await self._seed_task(pool, source, consumer)
        document = control_document(apply_deadline="2026-11-26T09:00:00Z")
        message = source.push(neoframe("execution.cancel", document, message_id="ctrl-5"))
        assert await consumer.process_message(message) is True
        assert source.control_acks[0]["accepted"] is False
        assert source.control_acks[0]["rejection_code"] == "INVALID_STATE"
        assert pool.tasks["task-1001"].status == TaskStatus.PENDING

    async def test_cancel_already_terminal_result_not_applicable(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        await self._seed_task(pool, source, consumer)
        pool.tasks["task-1001"].status = TaskStatus.SUCCESS
        message = source.push(neoframe("execution.cancel", control_document(), message_id="ctrl-6"))
        assert await consumer.process_message(message) is True
        assert source.control_acks[0]["accepted"] is True
        assert source.control_results[0]["result_status"] == "NOT_APPLICABLE"


class TestTaskConsumerGenericEnvelopes:
    async def test_generic_task_submit_and_cancel(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        submit = {
            "message_id": "m-submit",
            "message_type": "task.submit",
            "schema_version": 1,
            "sent_at": 1764237600.0,
            "task": {
                "task_id": "generic-1",
                "data": json.dumps({"value": 7}),
                "priority": 1,
            },
        }
        message = source.push(json.dumps(submit), delivery_id="generic-d1")
        assert await consumer.process_message(message) is True
        assert "generic-1" in pool.tasks
        assert source.acknowledged == [message]

        cancel = {
            "message_id": "m-cancel",
            "message_type": "control.cancel",
            "schema_version": 1,
            "sent_at": 1764237600.0,
            "control": {"task_id": "generic-1"},
        }
        cancel_message = source.push(json.dumps(cancel), delivery_id="generic-d2")
        assert await consumer.process_message(cancel_message) is True
        assert pool.tasks["generic-1"].status == TaskStatus.CANCELLED

    async def test_generic_pause_and_resume(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        pause = {
            "message_id": "m-pause",
            "message_type": "control.pause",
            "schema_version": 1,
            "sent_at": 1764237600.0,
            "control": {},
        }
        resume = dict(pause, message_id="m-resume")
        resume["message_type"] = "control.resume"
        assert await consumer.process_message(source.push(json.dumps(pause))) is True
        assert await consumer.process_message(source.push(json.dumps(resume))) is True
        assert pool.paused == 1
        assert pool.resumed == 1

    async def test_generic_task_level_pause_and_resume(self):
        pool = FakePool()
        source = RecordingSource()
        consumer = make_consumer(pool, source)
        await consumer._pool.submit_async(task_id="generic-pause", data={})
        pause = {
            "message_id": "m-pause-task",
            "message_type": "control.pause",
            "schema_version": 1,
            "sent_at": 1764237600.0,
            "control": {"task_id": "generic-pause"},
        }
        resume = dict(pause, message_id="m-resume-task")
        resume["message_type"] = "control.resume"
        assert await consumer.process_message(source.push(json.dumps(pause))) is True
        assert pool.tasks["generic-pause"].status == TaskStatus.PAUSED
        assert await consumer.process_message(source.push(json.dumps(resume))) is True
        assert pool.tasks["generic-pause"].status == TaskStatus.PENDING
        assert pool.paused == 0
        assert pool.resumed == 0


class _HeartbeatPool:
    def __init__(self):
        self.summary = {
            "workers": 2,
            "worker_concurrency": 4,
            "running": 1,
            "waiting": 2,
            "failed": 0,
            "retry_queue": 3,
            "prefetched": 0,
            "storage": "sqlite",
        }

    async def _heartbeat_summary_async(self):
        return dict(self.summary)


async def _wait_for(predicate, timeout=1.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return predicate()


class TestRegistryReporter:
    async def test_register_heartbeat_draining_and_stopped(self):
        transport = InMemoryInstanceRegistry()
        reporter = RegistryReporter(
            _HeartbeatPool(),
            RegistryConfig(
                transport=transport,
                instance_id="inst-001",
                heartbeat_interval_seconds=0.03,
                collect_resources=True,
            ),
        )
        await reporter.on_start()
        assert reporter.running is True
        assert transport.reports[0].status == "active"
        assert transport.reports[0].instance_id == "inst-001"
        assert transport.reports[0].resources["queue"]["running"] == 1
        assert transport.reports[0].resources["queue"]["queued"] == 5
        assert await _wait_for(lambda: len(transport.reports) >= 2)
        assert all(report.status == "active" for report in transport.reports)

        await reporter.on_shutdown_begin()
        assert transport.reports[-1].status == "draining"
        await reporter.on_stop()
        assert transport.reports[-1].status == "stopped"
        assert reporter.running is False

    async def test_unavailable_error_does_not_escape_or_stop_loop(self):
        transport = InMemoryInstanceRegistry()
        transport.fail_next(RegistryUnavailableError())
        reporter = RegistryReporter(
            _HeartbeatPool(),
            RegistryConfig(
                transport=transport,
                heartbeat_interval_seconds=0.02,
                collect_resources=False,
            ),
        )
        await reporter.on_start()
        assert reporter.running is True
        assert reporter.report_count == 0
        assert reporter.last_error is not None
        assert await _wait_for(lambda: len(transport.reports) >= 1)
        await reporter.on_stop()
        assert reporter.report_count >= 2
        assert transport.reports[-1].status == "stopped"

    async def test_rejected_stops_future_reports(self):
        transport = InMemoryInstanceRegistry()
        transport.fail_next(RegistryRejectedError())
        reporter = RegistryReporter(
            _HeartbeatPool(),
            RegistryConfig(
                transport=transport,
                heartbeat_interval_seconds=0.01,
                collect_resources=False,
            ),
        )
        await reporter.on_start()
        assert reporter.rejected is True
        await asyncio.sleep(0.05)
        assert reporter.report_count == 0
        await reporter.on_stop()
        assert reporter.report_count == 0

    async def test_payload_without_resources_when_disabled(self):
        transport = InMemoryInstanceRegistry()
        reporter = RegistryReporter(
            _HeartbeatPool(),
            RegistryConfig(
                transport=transport,
                instance_id="inst-002",
                collect_resources=False,
                labels={"region": "cn"},
            ),
            version="2.0.0-test",
        )
        payload = await reporter.build_payload("active")
        assert payload.resources is None
        assert payload.labels == {"region": "cn"}
        assert payload.version == "2.0.0-test"
        assert payload.capabilities["storage"] == "sqlite"
