"""v2.0 C1：入站信封校验、任务 JSON 映射与提交错误分类测试。"""

import json

import pytest

from neotask import (
    IdempotencyConflictError,
    InvalidPriorityError,
    InvalidTaskFieldError,
    QueueFullError,
    TaskAlreadyExistsError,
    TaskPool,
    TaskPoolConfig,
)
from neotask.common.exceptions import (
    ParentTaskNotFoundError,
    ParentTaskNotSuccessError,
    UnknownGroupError,
)
from neotask.flow.errors import InboundErrorCode, InboundValidationError
from neotask.flow.inbound import (
    build_submit_kwargs,
    classify_submit_exception,
    decode_message_body,
    validate_envelope,
)


def _envelope(**overrides):
    base = {
        "message_id": "msg-1",
        "message_type": "task.submit",
        "schema_version": 1,
        "sent_at": 1790000000.0,
        "task": {"task_id": "t1", "data": "{}"},
    }
    base.update(overrides)
    return base


def _full_task_json():
    return {
        "task_id": "t1",
        "data": json.dumps({"input": 1, "__helpenx__": {"trace": "x"}}),
        "status": "pending",
        "priority": 1,
        "progress": 0.0,
        "progress_message": "",
        "progress_step": None,
        "progress_total_steps": None,
        "node_id": "",
        "retry_count": 0,
        "ttl": 120,
        "created_at": "2026-12-21T00:00:00+00:00",
        "started_at": "",
        "completed_at": "",
        "result": "",
        "error": "",
        "failure_reason": "",
        "task_group": "g1",
        "task_type": "video_generation",
        "batch_id": "b1",
        "tags": ["a", "b"],
        "metadata": {"k": "v"},
        "max_retries": 2,
        "retry_delay": 1.5,
        "retry_backoff": "exponential",
        "retry_max_delay": 30.0,
        "error_info": None,
        "checkpoint_version": 0,
        "parent_task_id": "p1",
        "parent_trigger": "success",
        "estimated_cost": 0.0,
        "cost_tracking": "",
        "max_cost": 0.5,
        "max_tokens": 1000,
        "queue_wait_ms": None,
        "duration_ms": None,
        "lock_fence": None,
        "executor_options": {"pool": 2},
    }


class TestEnvelope:
    def test_valid_task_envelope(self):
        envelope = validate_envelope(
            _envelope(
                trace_id="trace-1",
                partition_key="t1",
                idempotency_key="idem-1",
            )
        )
        assert envelope.message_type == "task.submit"
        assert envelope.trace_id == "trace-1"
        assert envelope.partition_key == "t1"
        assert envelope.idempotency_key == "idem-1"
        assert envelope.task["task_id"] == "t1"

    def test_decode_message_body_rejects_invalid(self):
        with pytest.raises(InboundValidationError) as excinfo:
            decode_message_body(b"\xff\xfe")
        assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID
        with pytest.raises(InboundValidationError) as excinfo:
            decode_message_body("{not json")
        assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID
        assert decode_message_body(b'{"a": 1}') == {"a": 1}

    def test_rejects_bad_fields(self):
        with pytest.raises(InboundValidationError) as excinfo:
            validate_envelope("not-object")
        assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID
        with pytest.raises(InboundValidationError) as excinfo:
            validate_envelope(_envelope(schema_version=2))
        assert excinfo.value.code == InboundErrorCode.UNSUPPORTED_VERSION
        with pytest.raises(InboundValidationError) as excinfo:
            validate_envelope(_envelope(schema_version=True))
        assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID
        with pytest.raises(InboundValidationError) as excinfo:
            validate_envelope(_envelope(message_type="unknown.type"))
        assert excinfo.value.code == InboundErrorCode.CONTROL_UNSUPPORTED
        with pytest.raises(InboundValidationError) as excinfo:
            validate_envelope(_envelope(task=None))
        assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID
        with pytest.raises(InboundValidationError) as excinfo:
            validate_envelope(_envelope(idempotency_key=""))
        assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID

    def test_control_messages(self):
        cancel = validate_envelope(
            _envelope(
                message_type="control.cancel",
                task={"unused": True},
                control={"task_id": "t1", "reason": "user"},
            )
        )
        assert cancel.control == {"task_id": "t1", "reason": "user"}
        with pytest.raises(InboundValidationError) as excinfo:
            validate_envelope(
                _envelope(
                    message_type="control.cancel",
                    control={"reason": "missing-task-id"},
                )
            )
        assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID

        pause = validate_envelope(
            _envelope(message_type="control.pause", control={})
        )
        assert pause.message_type == "control.pause"
        task_pause = validate_envelope(
            _envelope(
                message_type="control.pause",
                control={"task_id": "t1"},
            )
        )
        assert task_pause.control == {"task_id": "t1"}
        with pytest.raises(InboundValidationError) as excinfo:
            validate_envelope(
                _envelope(
                    message_type="control.pause",
                    control={"task_id": 42},
                )
            )
        assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID


class TestBuildSubmitKwargs:
    def test_maps_all_writable_fields(self):
        kwargs = build_submit_kwargs(_full_task_json(), idempotency_key="idem-1")
        assert kwargs["task_id"] == "t1"
        assert kwargs["data"] == {"input": 1, "__helpenx__": {"trace": "x"}}
        assert kwargs["priority"] == 1
        assert kwargs["ttl"] == 120
        assert kwargs["group"] == "g1"
        assert kwargs["task_type"] == "video_generation"
        assert kwargs["batch_id"] == "b1"
        assert kwargs["tags"] == ["a", "b"]
        assert kwargs["metadata"] == {"k": "v"}
        assert kwargs["max_retries"] == 2
        assert kwargs["retry_delay"] == 1.5
        assert kwargs["retry_policy"] == {
            "backoff": "exponential",
            "max_delay": 30.0,
        }
        assert kwargs["parent_task_id"] == "p1"
        assert kwargs["parent_trigger"] == "success"
        assert kwargs["max_cost"] == 0.5
        assert kwargs["max_tokens"] == 1000
        assert kwargs["executor_options"] == {"pool": 2}
        assert kwargs["idempotency_key"] == "idem-1"
        for read_only in (
            "status",
            "progress",
            "result",
            "error",
            "node_id",
            "retry_count",
            "lock_fence",
            "checkpoint_version",
        ):
            assert read_only not in kwargs

    def test_omits_defaults_and_readonly(self):
        kwargs = build_submit_kwargs(
            {
                "task_id": "t1",
                "data": "{}",
                "status": "success",
                "retry_backoff": "",
                "retry_max_delay": None,
                "parent_task_id": "",
                "parent_trigger": "none",
            }
        )
        assert kwargs["task_id"] == "t1"
        assert kwargs["data"] == {}
        assert kwargs["parent_trigger"] == "none"
        assert "max_retries" not in kwargs
        assert "retry_policy" not in kwargs
        assert "priority" not in kwargs
        assert "ttl" not in kwargs

    def test_retry_policy_linear_when_only_max_delay(self):
        kwargs = build_submit_kwargs(
            {"task_id": "t1", "data": "{}", "retry_backoff": "", "retry_max_delay": 10}
        )
        assert kwargs["retry_policy"] == {"backoff": "linear", "max_delay": 10}

    def test_rejects_invalid_task_fields(self):
        bad_cases = [
            "not-object",
            {"data": "{}"},
            {"task_id": "", "data": "{}"},
            {"task_id": "t1", "data": {"not": "string"}},
            {"task_id": "t1", "data": "[]"},
            {"task_id": "t1", "data": "{bad"},
            {"task_id": "t1", "data": "{}", "priority": 4},
            {"task_id": "t1", "data": "{}", "priority": True},
            {"task_id": "t1", "data": "{}", "retry_backoff": "random"},
        ]
        for task_json in bad_cases:
            with pytest.raises(InboundValidationError) as excinfo:
                build_submit_kwargs(task_json)
            assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID

    def test_assignment_fields_must_be_valid_pair(self):
        valid = build_submit_kwargs(
            {
                "task_id": "t1",
                "data": json.dumps(
                    {
                        "__helpenx__": {
                            "assignment_id": "asg-1",
                            "assignment_generation": 2,
                        }
                    }
                ),
            }
        )
        assert valid["data"]["__helpenx__"]["assignment_generation"] == 2

        bad_metas = [
            {"assignment_id": "asg-1"},
            {"assignment_generation": 1},
            {"assignment_id": "", "assignment_generation": 1},
            {"assignment_id": "x" * 256, "assignment_generation": 1},
            {"assignment_id": "asg-1", "assignment_generation": 0},
            {"assignment_id": "asg-1", "assignment_generation": True},
            {"assignment_id": "asg-1", "assignment_generation": "2"},
        ]
        for meta in bad_metas:
            with pytest.raises(InboundValidationError) as excinfo:
                build_submit_kwargs(
                    {
                        "task_id": "t1",
                        "data": json.dumps({"__helpenx__": meta}),
                    }
                )
            assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID

    def test_rejects_invalid_idempotency_key(self):
        with pytest.raises(InboundValidationError) as excinfo:
            build_submit_kwargs({"task_id": "t1", "data": "{}"}, idempotency_key="")
        assert excinfo.value.code == InboundErrorCode.SCHEMA_INVALID

    async def test_mapped_kwargs_submit_to_pool(self):
        pool = TaskPool(
            config=TaskPoolConfig(
                storage_type="memory",
                enable_metrics=False,
                enable_health_check=False,
                enable_reclaimer=False,
                enable_heartbeat=False,
                maintenance_enabled=False,
            )
        )
        pool.start()
        try:
            kwargs = build_submit_kwargs(
                {
                    "task_id": "mapped-1",
                    "data": '{"n": 7}',
                    "priority": 1,
                    "task_type": "demo",
                    "tags": ["x"],
                }
            )
            task_id = await pool.submit_async(**kwargs)
            assert task_id == "mapped-1"
            view = (await pool.wait_all_async([task_id], timeout=5))[0]
            assert view["status"] == "success"
            assert view["task_type"] == "demo"
        finally:
            pool.shutdown(graceful=False, timeout=1)


class TestClassifySubmitException:
    def test_duplicate_is_ack_without_code(self):
        result = classify_submit_exception(TaskAlreadyExistsError("t1"))
        assert result.ack is True
        assert result.error_code is None
        assert result.dead_letter is False

    def test_idempotency_conflict_is_audited(self):
        result = classify_submit_exception(
            IdempotencyConflictError("k", "t1", "v1:a", "v1:b")
        )
        assert result.ack is True
        assert result.error_code == InboundErrorCode.IDEMPOTENCY_CONFLICT
        assert result.audit is True

    def test_validation_errors_become_dead_letters(self):
        for exc in (
            InvalidTaskFieldError("x", "bad"),
            InvalidPriorityError(9),
            UnknownGroupError("unknown group"),
            ParentTaskNotFoundError("p1"),
            ParentTaskNotSuccessError("p1", "failed"),
            InboundValidationError(
                InboundErrorCode.SCHEMA_INVALID, "bad"
            ),
        ):
            result = classify_submit_exception(exc)
            assert result.ack is True
            assert result.error_code == InboundErrorCode.SCHEMA_INVALID
            assert result.dead_letter is True

    def test_capacity_and_unknown_are_retryable(self):
        for exc in (
            QueueFullError(1),
            InboundValidationError(InboundErrorCode.CAPACITY_REJECTED, "full"),
            RuntimeError("storage down"),
        ):
            result = classify_submit_exception(exc)
            assert result.ack is False
            assert result.error_code == InboundErrorCode.CAPACITY_REJECTED
            assert result.retryable is True
