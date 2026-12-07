#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Serializable correlation expressions, including legacy relative paths."""

from __future__ import annotations

import ast
from collections.abc import Mapping
from copy import deepcopy
from typing import Any

from SpiffWorkflow.bpmn.script_engine.python_environment import TaskDataEnvironment

from m8flow_core.errors import ValidationError

CorrelationExpression = str | dict[str, str]
CorrelationPaths = dict[str, CorrelationExpression]


def python_expression(body: str) -> CorrelationExpression:
    try:
        ast.parse(body, mode="eval")
    except SyntaxError as exc:
        raise ValidationError("Invalid Python correlation expression") from exc
    return {"language": "python", "body": body}


def evaluate_expression(
    data: Mapping[str, Any], expression: CorrelationExpression
) -> Any:
    if isinstance(expression, str):
        value: Any = data
        for part in expression.split("/"):
            value = value.get(part) if isinstance(value, Mapping) else None
        return value
    if expression.get("language") != "python" or not expression.get("body"):
        raise ValidationError("Unsupported persisted correlation expression")
    try:
        # Use the same Python environment as workflow expressions, with detached
        # input so correlation cannot mutate a message or a waiting task's data.
        return TaskDataEnvironment().evaluate(expression["body"], deepcopy(dict(data)))
    except (KeyError, IndexError, NameError, AttributeError, TypeError):
        return None
    except Exception as exc:
        raise ValidationError(
            "Could not evaluate Python correlation expression"
        ) from exc
