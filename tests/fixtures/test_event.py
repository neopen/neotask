"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_event.py
@Description: 事件总线相关 fixtures
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/29
"""

import pytest

from neotask.event.bus import EventBus


@pytest.fixture
async def event_bus():
    """事件总线（异步 fixture）"""
    bus = EventBus()
    await bus.start()
    yield bus
    await bus.stop()