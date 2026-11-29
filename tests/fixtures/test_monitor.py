"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_monitor.py
@Description: 监控相关 fixtures
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/29
"""

import pytest

from neotask.monitor.metrics import MetricsCollector


@pytest.fixture
def metrics_collector():
    """指标收集器"""
    return MetricsCollector(window_size=100)