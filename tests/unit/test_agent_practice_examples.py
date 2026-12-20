"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_agent_practice_examples.py
@Description: v1.13 C4 智能体实践示例 37-39 实跑与输出断言
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/20
"""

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


def test_streaming_results_example():
    output = _run_example("37_streaming_results.py")
    assert "fast -> fail -> mid -> slow" in output
    assert "HANDLER_ERROR" in output
    assert "断言通过" in output


def test_budget_guard_example():
    output = _run_example("38_budget_guard.py")
    assert "BUDGET_EXCEEDED" in output
    assert "estimated_cost 0.36 > max_cost 0.25" in output
    assert "tokens 220 > max_tokens 200" in output
    assert "断言通过" in output


def test_retry_classification_example():
    output = _run_example("39_retry_classification.py")
    assert "NON_RETRYABLE_ERROR" in output
    assert "BUSINESS_FAILURE" in output
    assert "断言通过" in output
