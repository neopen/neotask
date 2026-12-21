"""v2.0 C1 D11：结果视图回传 assignment_id / assignment_generation。"""

from neotask.core.wait import build_result_view
from neotask.models.task import Task


def _task(data):
    task = Task(task_id="t1", data=data)
    task.task_type = "demo"
    return task


class TestResultViewAssignmentEcho:
    def test_echoes_valid_assignment_fields(self):
        task = _task(
            {
                "input": 1,
                "__helpenx__": {
                    "assignment_id": "asg-1",
                    "assignment_generation": 2,
                },
            }
        )
        view = build_result_view(task)
        assert view["assignment_id"] == "asg-1"
        assert view["assignment_generation"] == 2
        assert "data" not in view

    def test_omits_fields_without_metadata(self):
        view = build_result_view(_task({"input": 1}))
        assert "assignment_id" not in view
        assert "assignment_generation" not in view

    def test_omits_invalid_assignment_metadata(self):
        for meta in (
            {"assignment_id": "asg-1"},
            {"assignment_generation": 1},
            {"assignment_id": "asg-1", "assignment_generation": 0},
            {"assignment_id": "asg-1", "assignment_generation": True},
            {"assignment_id": "", "assignment_generation": 1},
            {"assignment_id": "x" * 256, "assignment_generation": 1},
        ):
            view = build_result_view(_task({"__helpenx__": meta}))
            assert "assignment_id" not in view
            assert "assignment_generation" not in view

    async def test_wait_view_includes_assignment_fields(self):
        from neotask import TaskPool, TaskPoolConfig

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
            task_id = pool.submit(
                {
                    "input": 1,
                    "__helpenx__": {
                        "assignment_id": "asg-9",
                        "assignment_generation": 3,
                    },
                }
            )
            view = pool.wait_all([task_id], timeout=5)[0]
            assert view["assignment_id"] == "asg-9"
            assert view["assignment_generation"] == 3
        finally:
            pool.shutdown(graceful=False, timeout=1)
