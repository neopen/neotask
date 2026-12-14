"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_worker_supervisor.py
@Description: v1.9 多进程 supervisor 校验与指标聚合
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import json

import pytest

from neotask.cli.commands.worker import main as worker_main
from neotask.worker.process_supervisor import aggregate_metrics, validate_workers


def test_validate_workers_rejects_multi_process_non_redis():
    with pytest.raises(ValueError):
        validate_workers("sqlite", 2)
    with pytest.raises(ValueError):
        validate_workers("memory", 2)
    with pytest.raises(ValueError):
        validate_workers("redis", 0)
    validate_workers("redis", 3)
    validate_workers("sqlite", 1)


def test_aggregate_metrics_sums_process_and_takes_shared_from_control():
    snapshots = {
        0: {
            "node_id": "control",
            "pending": 5,
            "running": 1,
            "waiting": 0,
            "completed": 10,
            "failed": 1,
            "cancelled": 0,
            "active_workers": 2,
            "worker_concurrency": 2,
            "retry_queue_size": 0,
            "queue_depth_by_priority": {0: 1, 2: 4, "system": 2},
            "storage_healthy": True,
            "lock_metrics": {
                "renew_fail": {"transient": 1},
                "regrab_total": 1,
                "lost_total": 0,
                "lost_uncertain_total": 0,
                "stale_fence_total": 0,
            },
            "internal_requeues": {"signal": 1},
        },
        1: {
            "pending": 5,
            "running": 1,
            "completed": 7,
            "failed": 2,
            "active_workers": 3,
            "worker_concurrency": 3,
            "lock_metrics": {
                "renew_fail": {"transient": 2, "missing": 1},
                "regrab_total": 2,
                "lost_total": 1,
                "lost_uncertain_total": 0,
                "stale_fence_total": 1,
            },
            "internal_requeues": {"signal": 2, "recovery": 1},
        },
    }
    result = aggregate_metrics(
        snapshots,
        [{"index": 0, "role": "control"}, {"index": 1, "role": "worker"}],
    )
    aggregate = result["aggregate"]
    assert aggregate["pending"] == 5
    assert aggregate["completed"] == 17
    assert aggregate["failed"] == 3
    assert aggregate["active_workers"] == 5
    assert aggregate["queue_depth_by_priority"] == {0: 1, 2: 4, "system": 2}
    assert aggregate["lock_metrics"]["renew_fail"] == {
        "transient": 3,
        "missing": 1,
    }
    assert aggregate["lock_metrics"]["regrab_total"] == 3
    assert aggregate["lock_metrics"]["lost_total"] == 1
    assert aggregate["lock_metrics"]["stale_fence_total"] == 1
    assert aggregate["internal_requeues"] == {
        "signal": 3,
        "recovery": 1,
    }


def test_worker_status_reads_state_file(tmp_path, capsys):
    state = tmp_path / "state.json"
    state.write_text(
        json.dumps(
            {
                "updated_at": "2026-12-13T00:00:00+08:00",
                "processes": [
                    {"index": 0, "role": "control", "pid": 1, "alive": True, "restarts": 0},
                    {"index": 1, "role": "worker", "pid": 2, "alive": True, "restarts": 1},
                ],
                "aggregate": {"pending": 3, "completed": 9},
            }
        ),
        encoding="utf-8",
    )
    assert worker_main(["status", "--state-file", str(state)]) == 0
    output = capsys.readouterr().out
    assert "control" in output
    assert "pending: 3" in output
    assert "completed: 9" in output


def test_worker_cli_usage_errors():
    with pytest.raises(SystemExit) as exc:
        worker_main(["--executor", "x:y", "--workers", "2", "--storage", "sqlite"])
    assert exc.value.code == 2
    with pytest.raises(SystemExit) as exc:
        worker_main(["--executor", "x:y", "--storage", "redis"])
    assert exc.value.code == 2
