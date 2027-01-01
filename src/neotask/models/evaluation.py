"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: evaluation.py
@Description: v1.14 Evals 评估结果归一化与校验（不解释分数，不做范围裁剪）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/27
"""

import math
from typing import Any, Dict, Iterable, Optional

from neotask.common.exceptions import InvalidTaskFieldError

EVALUATION_LABEL_MAX_COUNT = 16
EVALUATION_LABEL_MAX_LENGTH = 64
EVALUATION_EVALUATOR_MAX_LENGTH = 128


def normalize_evaluation(
        score: Any,
        *,
        labels: Optional[Iterable[str]] = None,
        evaluator: Optional[str] = "",
) -> Dict[str, Any]:
    """归一化一次评估上报：``{score, labels, evaluator}``。

    ``score`` 仅要求为有限数字（不解释分数范围）；``labels`` 去首尾空白、去重并保留
    首次出现顺序；``evaluator`` 标识可为空串。非法值抛 ``InvalidTaskFieldError``。
    """
    if isinstance(score, bool) or not isinstance(score, (int, float)):
        raise InvalidTaskFieldError("evaluation", "score must be a finite number")
    try:
        numeric_score = float(score)
    except (OverflowError, ValueError) as exc:
        raise InvalidTaskFieldError(
            "evaluation", "score must be a finite number"
        ) from exc
    if not math.isfinite(numeric_score):
        raise InvalidTaskFieldError("evaluation", "score must be a finite number")

    if labels is None:
        raw_labels: Iterable[Any] = ()
    elif isinstance(labels, (str, bytes)):
        raise InvalidTaskFieldError(
            "evaluation", "labels must be a sequence of strings"
        )
    else:
        raw_labels = labels

    normalized_labels = []
    seen = set()
    for label in raw_labels:
        if not isinstance(label, str):
            raise InvalidTaskFieldError(
                "evaluation", "each label must be a string"
            )
        text = label.strip()
        if not text:
            continue
        if len(text) > EVALUATION_LABEL_MAX_LENGTH:
            raise InvalidTaskFieldError(
                "evaluation",
                f"each label must be at most {EVALUATION_LABEL_MAX_LENGTH} characters",
            )
        if text in seen:
            continue
        seen.add(text)
        normalized_labels.append(text)
    if len(normalized_labels) > EVALUATION_LABEL_MAX_COUNT:
        raise InvalidTaskFieldError(
            "evaluation",
            f"at most {EVALUATION_LABEL_MAX_COUNT} labels are allowed",
        )

    if evaluator is None:
        normalized_evaluator = ""
    elif not isinstance(evaluator, str):
        raise InvalidTaskFieldError("evaluation", "evaluator must be a string")
    else:
        normalized_evaluator = evaluator.strip()
        if len(normalized_evaluator) > EVALUATION_EVALUATOR_MAX_LENGTH:
            raise InvalidTaskFieldError(
                "evaluation",
                "evaluator must be at most "
                f"{EVALUATION_EVALUATOR_MAX_LENGTH} characters",
            )

    return {
        "score": numeric_score,
        "labels": normalized_labels,
        "evaluator": normalized_evaluator,
    }
