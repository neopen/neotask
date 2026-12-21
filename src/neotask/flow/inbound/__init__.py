"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: __init__.py
@Description: v2.0 执行面接入入站映射与校验
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from neotask.flow.inbound.consumer import TaskConsumer
from neotask.flow.inbound.mapping import (
    SUPPORTED_MESSAGE_TYPES,
    SUPPORTED_SCHEMA_VERSION,
    SubmitErrorDisposition,
    ValidatedEnvelope,
    build_submit_kwargs,
    classify_submit_exception,
    decode_message_body,
    validate_envelope,
)

__all__ = [
    "SUPPORTED_MESSAGE_TYPES",
    "SUPPORTED_SCHEMA_VERSION",
    "SubmitErrorDisposition",
    "TaskConsumer",
    "ValidatedEnvelope",
    "build_submit_kwargs",
    "classify_submit_exception",
    "decode_message_body",
    "validate_envelope",
]
