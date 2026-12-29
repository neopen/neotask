"""HelpenX 共享契约适配层测试。"""

import json

import pytest

from neotask import (
    HELPENX_CONTRACT_VERSION,
    HelpenXContractAdapter,
    TaskPool,
    TaskPoolConfig,
    TaskPriority,
    TaskStatus,
    report_failure,
)
from neotask.contracts import (
    CONTRACT_VERSION,
    HELPENX_META_KEY,
    build_human_interaction,
    build_human_interaction_submission,
    expire_human_interaction,
    map_event,
    map_priority_to_contract,
    map_priority_to_neotask,
    map_status_from_contract,
    map_status_to_contract,
    map_task_error,
    normalize_contract_priority,
)


async def _handler(data):
    """测试执行器：支持业务失败与回显输入。"""
    if data.get("fail"):
        report_failure("qa_failed", "质量门禁失败")
        return {"success": False}
    return {"echo": data.get("script", ""), "success": True}


@pytest.fixture
async def pool():
    config = TaskPoolConfig.memory()
    config.max_retries = 0
    config.retry_delay = 0
    instance = TaskPool(_handler, config=config)
    instance.start()
    try:
        yield instance
    finally:
        instance.shutdown()


def _contract_task(**overrides):
    task = {
        "task_id": "task-neoflow-001",
        "contract_version": CONTRACT_VERSION,
        "task_type": "storyboard.generation",
        "task_origin": "NEOFLOW",
        "workflow_id": "workflow-1",
        "workflow_run_id": "workflow-run-1",
        "node_id": "node-1",
        "task_input": {"script": "第一场 夜晚 街道"},
        "required_capabilities": ["storyboard.generation"],
        "priority": 75,
        "timeout_ms": 5000,
        "dispatch_id": "dispatch-1",
        "idempotency_key": "idempotency-1",
        "created_at": "2026-12-18T00:00:00Z",
    }
    task.update(overrides)
    return task


def test_status_and_priority_mapping():
    """状态与优先级按共享契约规范词表双向映射。"""
    assert map_status_to_contract(TaskStatus.PENDING) == "PENDING"
    assert map_status_to_contract(TaskStatus.SUCCESS) == "SUCCEEDED"
    assert map_status_to_contract(TaskStatus.PAUSED) == "PAUSED"
    assert map_status_to_contract("paused") == "PAUSED"
    assert map_status_from_contract("SUCCEEDED") == "success"
    assert map_status_from_contract("PAUSED") == TaskStatus.PAUSED.value
    assert map_status_from_contract("paused") == TaskStatus.PAUSED.value
    with pytest.raises(ValueError, match="unknown contract task status"):
        map_status_from_contract("UNKNOWN")
    with pytest.raises(ValueError):
        map_status_to_contract("broken")

    assert map_priority_to_neotask(0) is TaskPriority.CRITICAL
    assert map_priority_to_neotask(24) is TaskPriority.CRITICAL
    assert map_priority_to_neotask(25) is TaskPriority.HIGH
    assert map_priority_to_neotask(49) is TaskPriority.HIGH
    assert map_priority_to_neotask(50) is TaskPriority.NORMAL
    assert map_priority_to_neotask(74) is TaskPriority.NORMAL
    assert map_priority_to_neotask(75) is TaskPriority.LOW
    assert map_priority_to_neotask(100) is TaskPriority.LOW
    assert normalize_contract_priority("HIGH") == 35
    assert normalize_contract_priority("20") == 20
    assert map_priority_to_contract(0) == 10
    assert map_priority_to_contract(3) == 85
    for invalid in (101, -1, "URGENT", True, None):
        with pytest.raises(ValueError):
            normalize_contract_priority(invalid)
    with pytest.raises(ValueError):
        map_priority_to_contract(4)


def test_module_constants_and_exports():
    """适配层随 NeoTask 顶层导出当前契约版本。"""
    assert CONTRACT_VERSION == "0.4.0"
    assert HELPENX_CONTRACT_VERSION == CONTRACT_VERSION


async def test_submit_embedded_forwards_task_budget(pool):
    """嵌入式提交透传任务级 max_tokens / max_cost 到原生任务预算字段。"""
    adapter = HelpenXContractAdapter(pool)

    task_id = adapter.submit_embedded(
        "script.analysis",
        {"script": "第一场 夜晚 街道"},
        max_tokens=1234,
        max_cost=0.5,
    )

    native = pool.get_task(task_id)
    assert native is not None
    assert native["max_tokens"] == 1234
    assert native["max_cost"] == 0.5

    async_id = await adapter.submit_embedded_async(
        "script.analysis",
        {"script": "第二场 清晨 客厅"},
        max_tokens=2048,
    )
    native_async = pool.get_task(async_id)
    assert native_async is not None
    assert native_async["max_tokens"] == 2048
    assert native_async["max_cost"] is None

    with pytest.raises(ValueError, match="max_tokens"):
        adapter.submit_embedded("script.analysis", {"script": "x"}, max_tokens=True)
    with pytest.raises(ValueError, match="max_cost"):
        adapter.submit_embedded("script.analysis", {"script": "x"}, max_cost=-1.0)


async def test_submit_embedded_synthesizes_metadata_and_outputs(pool):
    """嵌入式任务生成完整合成元数据，并映射 State / Execution / Agent Result。"""
    adapter = HelpenXContractAdapter(pool, node_id="embedded-test-node")

    task_id = adapter.submit_embedded(
        "script.analysis",
        {"script": "第一场 夜晚 街道"},
        required_capabilities=[
            "script.analysis",
            {
                "capability_type": "storyboard.generation",
                "version_constraint": ">=1.0.0",
            },
        ],
        priority=25,
        timeout_ms=1500,
        agent_id="penshot",
        agent_version="1.0.0",
        edition="community",
        batch_id="batch-001",
    )

    assert task_id.startswith("task-")
    native = pool.get_task(task_id)
    assert native is not None
    assert native["task_type"] == "script.analysis"
    assert native["priority"] == 1
    assert native["batch_id"] == "batch-001"
    assert native["ttl"] == 2

    data = json.loads(native["data"])
    meta = data[HELPENX_META_KEY]
    assert data["script"] == "第一场 夜晚 街道"
    assert meta["contract_version"] == "0.4.0"
    assert meta["task_id"] == task_id
    assert meta["task_type"] == "script.analysis"
    assert meta["task_origin"] == "EMBEDDED"
    assert meta["workflow_id"] == "embedded.workflow"
    assert meta["workflow_run_id"] == f"embedded.run-{task_id}"
    assert meta["node_id"] == "embedded-test-node"
    assert meta["dispatch_id"].startswith("dispatch-")
    assert meta["idempotency_key"] == f"embedded-{task_id}"
    assert meta["priority"] == 25
    assert meta["timeout_ms"] == 1500
    assert meta["execution_id"] == f"execution-{task_id}"
    assert len(meta["required_capabilities"]) == 2
    assert meta["agent"] == {
        "agent_id": "penshot",
        "agent_version": "1.0.0",
        "edition": "community",
    }

    contract_task = adapter.get_contract_task(task_id)
    assert contract_task is not None
    assert contract_task["task_id"] == task_id
    assert contract_task["task_origin"] == "EMBEDDED"
    assert contract_task["task_input"] == {"script": "第一场 夜晚 街道"}
    assert contract_task["dispatch_id"] == meta["dispatch_id"]
    assert contract_task["workflow_id"] == "embedded.workflow"
    assert contract_task["priority"] == 25

    await pool.wait_all_async([task_id], timeout=10)

    state = adapter.get_task_state(task_id, reported_at="2026-12-18T00:00:00Z")
    assert state is not None
    assert state["task_id"] == task_id
    assert state["contract_version"] == "0.4.0"
    assert state["task_status"] == "SUCCEEDED"
    assert state["task_origin"] == "EMBEDDED"
    assert state["priority"] == 25
    assert state["progress_percent"] == 100.0
    assert state["retry_count"] == 0
    assert state["created_at"].endswith("Z")
    assert state["reported_at"] == "2026-12-18T00:00:00Z"
    assert state["execution_id"] == f"execution-{task_id}"
    assert state["node_id"] == "embedded-test-node"

    execution = adapter.get_execution_result(task_id)
    assert execution is not None
    assert execution["execution_id"] == f"execution-{task_id}"
    assert execution["task_id"] == task_id
    assert execution["result_status"] == "SUCCEEDED"
    assert execution["result_data"] == {
        "echo": "第一场 夜晚 街道",
        "success": True,
    }
    assert execution["reported_at"].endswith("Z")

    agent_result = adapter.get_agent_result(task_id)
    assert agent_result is not None
    assert agent_result["agent"] == {
        "agent_id": "penshot",
        "agent_version": "1.0.0",
        "edition": "community",
    }
    assert agent_result["result_type"] == "script.analysis"
    assert agent_result["result_data"] == execution["result_data"]
    assert agent_result["produced_at"].endswith("Z")
    assert adapter.get_error(task_id) is None


async def test_submit_task_neoflo_keeps_ids_and_is_idempotent(pool):
    """NeoFlow 模式保留平台身份字段，重复提交视为幂等成功。"""
    adapter = HelpenXContractAdapter(pool)
    task = _contract_task()

    submitted = adapter.submit_task(task)
    assert submitted == "task-neoflow-001"
    assert adapter.submit_task(task) == "task-neoflow-001"

    native = pool.get_task(submitted)
    assert native is not None
    assert native["priority"] == 3
    assert native["task_type"] == "storyboard.generation"
    assert json.loads(native["data"])[HELPENX_META_KEY]["task_origin"] == "NEOFLOW"

    contract_task = adapter.get_contract_task(submitted)
    assert contract_task is not None
    assert contract_task["workflow_id"] == "workflow-1"
    assert contract_task["workflow_run_id"] == "workflow-run-1"
    assert contract_task["node_id"] == "node-1"
    assert contract_task["dispatch_id"] == "dispatch-1"
    assert contract_task["priority"] == 75
    assert contract_task["timeout_ms"] == 5000

    await pool.wait_all_async([submitted], timeout=10)
    state = adapter.get_task_state(submitted)
    assert state is not None
    assert state["task_origin"] == "NEOFLOW"
    assert state["task_status"] == "SUCCEEDED"
    assert state["priority"] == 75


async def test_native_pool_task_defaults_to_neoflo_state(pool):
    """未经适配层提交的原生任务按 NEOFLOW 缺省语义映射状态。"""
    adapter = HelpenXContractAdapter(pool)
    task_id = pool.submit({"x": 1}, task_id="native-001", priority=0)
    await pool.wait_all_async([task_id], timeout=10)

    state = adapter.get_task_state(task_id)
    assert state is not None
    assert state["task_id"] == "native-001"
    assert state["task_origin"] == "NEOFLOW"
    assert state["priority"] == 10
    assert state["task_status"] == "SUCCEEDED"


def test_invalid_inputs_are_rejected(pool):
    """保留键、非法类型、越界优先级与缺失字段均明确拒绝。"""
    adapter = HelpenXContractAdapter(pool)

    with pytest.raises(ValueError):
        adapter.submit_embedded("script.analysis", {HELPENX_META_KEY: {}})
    with pytest.raises(ValueError):
        adapter.submit_embedded("script.analysis", {"__checkpoint__": {}})
    with pytest.raises(ValueError):
        adapter.submit_embedded("Script Analysis", {"script": "x"})
    with pytest.raises(ValueError):
        adapter.submit_embedded("script.analysis", {"script": "x"}, priority=101)
    with pytest.raises(ValueError):
        adapter.submit_embedded(
            "script.analysis",
            {"script": "x"},
            required_capabilities=[{"capability_type": "script.analysis", "extra": 1}],
        )
    with pytest.raises(ValueError):
        adapter.submit_embedded(
            "script.analysis", {"script": "x"}, agent_id="penshot", agent_version="1.0"
        )
    with pytest.raises(ValueError):
        adapter.submit_task({"task_id": "only-id"})


async def test_failure_maps_to_error_and_failed_execution_result(pool):
    """业务失败映射为规范 Error 与失败 Execution Result。"""
    adapter = HelpenXContractAdapter(pool)
    task_id = adapter.submit_embedded("storyboard.generation", {"fail": True})

    await pool.wait_all_async([task_id], timeout=10)

    state = adapter.get_task_state(task_id)
    assert state is not None
    assert state["task_status"] == "FAILED"
    assert state["failure_reason"] == "qa_failed"

    error = adapter.get_error(task_id)
    assert error is not None
    assert error["error_code"] == "BUSINESS_FAILURE"
    assert error["error_category"] == "PERMANENT"
    assert "质量门禁失败" in error["message"]
    assert error["classification"] == {
        "error_category": "PERMANENT",
        "severity": "ERROR",
        "retryable": False,
    }
    assert error["context"]["component"] == "NeoTask"
    assert error["context"]["task_id"] == task_id
    assert error["details"]["failure_reason"] == "qa_failed"
    assert error["occurred_at"].endswith("Z")

    execution = adapter.get_execution_result(task_id)
    assert execution is not None
    assert execution["result_status"] == "FAILED"
    assert execution["error"]["error_code"] == "BUSINESS_FAILURE"
    assert "质量门禁失败" in execution["error"]["error_message"]
    assert execution["error"]["retryable"] is False
    assert adapter.get_agent_result(task_id) is None


def test_map_task_error_handles_timeout_and_cancel():
    """等待超时与取消映射到正确错误分类。"""
    timeout_error = map_task_error(
        {
            "task_id": "task-1",
            "status": "failed",
            "error": "等待人工信号超时",
            "failure_reason": "waiting_timeout",
            "error_info": {"code": "WAITING_TIMEOUT", "retryable": False},
            "data": "{}",
            "completed_at": "2026-12-18T00:00:00+00:00",
        }
    )
    assert timeout_error["error_category"] == "TIMEOUT"
    assert timeout_error["error_code"] == "WAITING_TIMEOUT"
    assert timeout_error["classification"]["retryable"] is False

    cancel_error = map_task_error(
        {"task_id": "task-2", "status": "cancelled", "data": "{}", "error": ""}
    )
    assert cancel_error["error_code"] == "TASK_CANCELLED"
    assert cancel_error["error_category"] == "CANCELLATION"


def test_event_and_human_interaction_mapping():
    """事件、人工介入请求、提交与超时均映射为规范结构。"""
    envelope = map_event(
        {
            "event_type": "task.completed",
            "task_id": "task-1",
            "data": {"progress": 1.0},
            "timestamp": 1766016000.0,
            "sequence": 3,
            "node_id": "node-1",
            "event_id": "evt-001",
        }
    )
    assert envelope["event_id"] == "evt-001"
    assert envelope["contract_version"] == "0.4.0"
    assert envelope["event_type"] == "task.completed"
    assert envelope["producer"]["producer_type"] == "NEOTASK"
    assert envelope["subject"] == {
        "subject_type": "TASK",
        "subject_id": "task-1",
        "task_id": "task-1",
        "node_id": "node-1",
    }
    assert envelope["occurred_at"].endswith("Z")
    assert envelope["payload"] == {"progress": 1.0}
    assert envelope["sequence"] == 3

    interaction = build_human_interaction(
        interaction_id="hi-001",
        execution_id="execution-001",
        assignment_id="execution-001",
        prompt="请确认分镜风格",
        interaction_type="APPROVAL",
        deadline_at="2026-12-18T01:00:00Z",
    )
    assert interaction["interaction_status"] == "PENDING"
    assert interaction["requested_by"] == {"actor_id": "neotask", "actor_type": "SYSTEM"}
    assert interaction["deadline_at"].endswith("Z")
    assert expire_human_interaction(interaction)["interaction_status"] == "EXPIRED"

    submission = build_human_interaction_submission(
        interaction_id="hi-001",
        payload={"approved": True},
        submission_type="APPROVAL",
    )
    assert submission["interaction_id"] == "hi-001"
    assert submission["submission_type"] == "APPROVAL"
    assert submission["submitted_by"] == {"actor_id": "user", "actor_type": "USER"}


def test_get_human_interaction_expires_waiting_timeout():
    """任务等待超时后，适配层返回 EXPIRED 状态的 HumanInteraction。"""

    class _StubPool:
        def __init__(self, task):
            self._task = task

        def get_task(self, task_id):
            return dict(self._task) if task_id == self._task["task_id"] else None

    data = json.dumps({HELPENX_META_KEY: {"execution_id": "execution-timeout"}})
    waiting = HelpenXContractAdapter(
        _StubPool({"task_id": "task-wait", "status": "waiting", "data": data})
    ).get_human_interaction("task-wait", prompt="请确认分镜风格", interaction_type="APPROVAL")
    assert waiting is not None
    assert waiting["interaction_status"] == "PENDING"
    assert waiting["execution_id"] == "execution-timeout"

    expired = HelpenXContractAdapter(
        _StubPool(
            {
                "task_id": "task-timeout",
                "status": "failed",
                "failure_reason": "waiting_timeout",
                "error_info": {"code": "WAITING_TIMEOUT"},
                "data": data,
            }
        )
    ).get_human_interaction("task-timeout", prompt="请确认分镜风格", interaction_type="APPROVAL")
    assert expired is not None
    assert expired["interaction_status"] == "EXPIRED"
    assert expired["execution_id"] == "execution-timeout"
