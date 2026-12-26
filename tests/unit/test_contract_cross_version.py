"""NeoTask 2.x / 1.x 跨版本兼容测试。"""

import json
from pathlib import Path

from neotask import HELPENX_CONTRACT_VERSION, HelpenXContractAdapter
from neotask.contracts import (
    CONTRACT_VERSION,
    build_contract_task,
    build_task_state,
    map_event,
    map_status_from_contract,
    map_status_to_contract,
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


def test_reads_1x_task_result_and_event_and_adapter_outputs():
    """2.x 可读取 1.x 产生的任务、结果、事件并生成 0.4.0 契约输出。"""
    raw_task = _load_fixture("v1_task.json")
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

    event_payload = _load_fixture("v1_event.json")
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


def test_2x_reads_and_maps_own_common_and_paused_fixtures():
    """2.x 读取 2.x 非 PAUSED 样本与 PAUSED 样本均保持契约一致。"""
    common = Task.from_dict(_load_fixture("v2_common_task.json"))
    assert common.status is TaskStatus.SUCCESS
    assert common.result == _load_fixture("v1_result.json")

    paused = Task.from_dict(_load_fixture("v2_paused_task.json"))
    assert paused.status is TaskStatus.PAUSED
    assert map_status_to_contract(paused.status) == "PAUSED"
    assert map_status_from_contract("PAUSED") == TaskStatus.PAUSED.value
    assert map_status_from_contract("paused") == TaskStatus.PAUSED.value

    envelope = map_event(EventRecord.from_dict(_load_fixture("v2_common_event.json")))
    assert envelope["event_type"] == "task.completed"
    assert envelope["payload"] == common.result
