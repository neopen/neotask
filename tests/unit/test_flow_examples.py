"""v2.0 执行面接入示例 40-41 实跑与输出断言。"""

from __future__ import annotations

import contextlib
import importlib.util
import io
from pathlib import Path

_EXAMPLES_DIR = Path(__file__).resolve().parents[2] / "examples"


def _run_example(filename: str) -> str:
    path = _EXAMPLES_DIR / filename
    spec = importlib.util.spec_from_file_location(path.stem, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        module.main()
    return output.getvalue()


def test_flow_mixed_transport_example():
    output = _run_example("40_flow_mixed_transport.py")
    assert "webhook-demo" in output
    assert "task.completed" in output
    assert "断言通过" in output


def test_flow_port_resilience_example():
    output = _run_example("41_flow_port_resilience.py")
    assert "broken-webhook" in output
    assert "dead=" in output
    assert "断言通过" in output
