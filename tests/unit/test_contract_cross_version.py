"""NeoTask 1.x / 2.x 跨版本兼容测试。"""

import json
from pathlib import Path

import pytest

from neotask import HELPENX_CONTRACT_VERSION, HelpenXContractAdapter
from neotask.contracts import (
    CONTRACT_VERSION,
    build_contract_task,
    build_task_state,
    map_event,
    map_status_from_contract,
)
from neotask.models.event import EventRecord
from neotask.models.task import Task, TaskStatus

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "contract_compat"


def _load_fixture(name):
    """读取冻结的跨版本数据样本。"""
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


class _TaskStubPool:
    """仅提供 get_task 的任务池替身，用于验证适配层读取历史数据。"""

    def __init__(self, task):
        self._task = task

    def get_task(self, task_id):
        if task_id != self._task["task_id"]:
            return None
        return self._task


def test_shared_contract_baseline():
    """1.x 与 2.x 共用同一固定版本的 HelpenX Shared Contracts。"""
    assert CONTRACT_VERSION == "0.4.0"
    assert HELPENX_CONTRACT_VERSION == CONTRACT_VERSION


def test_reads_2x_common_task_result_event_and_adapter_outputs():
    """1.x 可读取 2.x 产生的非 PAUSED、非 flow 任务、结果与事件。"""
    raw_task = _load_fixture("v2_common_task.json")
    expected_result = _load_fixture("v1_result.json")

    task = Task.from_dict(raw_task)
    assert task.task_id == raw_task["task_id"]
    assert task.status is TaskStatus.SUCCESS
    assert task.result == expected_result
    assert task.data["script"] == "第一场 夜晚 街道"

    contract_task = build_contract_task(raw_task)
    assert contract_task is not None
    assert contract_task["contract_version"] == "0.4.0"
    assert contract_task["task_type"] == "script.analysis"
    assert contract_task["task_origin"] == "EMBEDDED"
    assert contract_task["task_input"] == {"script": "第一场 夜晚 街道"}

    state = build_task_state(raw_task, reported_at="2026-12-18T00:00:01Z")
    assert state["task_status"] == "SUCCEEDED"
    assert state["task_origin"] == "EMBEDDED"
    assert state["priority"] == 50
    assert state["reported_at"] == "2026-12-18T00:00:01Z"

    adapter = HelpenXContractAdapter(_TaskStubPool(raw_task), node_id="compat-node")
    execution = adapter.get_execution_result(raw_task["task_id"])
    assert execution is not None
    assert execution["result_status"] == "SUCCEEDED"
    assert execution["result_data"] == expected_result

    agent_result = adapter.get_agent_result(raw_task["task_id"])
    assert agent_result is not None
    assert agent_result["agent"]["agent_id"] == "penshot"
    assert agent_result["result_type"] == "script.analysis"
    assert agent_result["result_data"] == expected_result

    event_payload = _load_fixture("v2_common_event.json")
    record = EventRecord.from_dict(event_payload)
    assert record.event_type == "task.completed"
    assert record.data == expected_result
    envelope = map_event(record)
    assert envelope["contract_version"] == "0.4.0"
    assert envelope["event_type"] == "task.completed"
    assert envelope["producer"]["producer_type"] == "NEOTASK"
    assert envelope["subject"]["task_id"] == raw_task["task_id"]
    assert envelope["subject"]["node_id"] == "compat-node"
    assert envelope["payload"] == expected_result


def test_1x_explicitly_rejects_paused_contract_and_storage_statuses():
    """1.x 不伪造 PAUSED：适配层与任务还原入口均明确拒绝。"""
    assert not hasattr(TaskStatus, "PAUSED")
    for value in ("PAUSED", "paused"):
        with pytest.raises(ValueError, match=r"PAUSED requires NeoTask 2\.0"):
            map_status_from_contract(value)
    with pytest.raises(ValueError, match=r"PAUSED requires NeoTask 2\.0"):
        TaskStatus.from_value("paused")
    with pytest.raises(ValueError, match=r"PAUSED requires NeoTask 2\.0"):
        TaskStatus.from_value(" PAUSED ")
    with pytest.raises(ValueError, match=r"PAUSED requires NeoTask 2\.0"):
        Task.from_dict(_load_fixture("v2_paused_task.json"))
