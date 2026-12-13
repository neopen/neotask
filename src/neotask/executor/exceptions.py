"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: exceptions.py
@Description: Executor module exceptions.
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""


class ExecutorError(Exception):
    """Base exception for executor errors."""
    pass


class ExecutionTimeoutError(ExecutorError):
    """Raised when task execution times out."""
    pass


class ExecutionCancelledError(ExecutorError):
    """Raised when task execution is cancelled."""
    pass


class InvalidExecutorError(ExecutorError):
    """Raised when executor is invalid."""
    pass


class ExecutorNotFoundError(InvalidExecutorError):
    """Raised when a referenced custom executor is not registered."""

    def __init__(self, name: str, available: list):
        self.name = name
        self.available = available
        super().__init__(
            f"Unknown executor: {name!r}. "
            f"Built-in: async, thread, process, class, auto. "
            f"Registered: {', '.join(available) or '(none)'}"
        )
