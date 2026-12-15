#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""BPMN policy for manually retrying failed task runs."""

from __future__ import annotations

import re
from collections.abc import Mapping

from defusedxml import ElementTree

from m8flow_core.errors import ValidationError

M8FLOW_BPMN_NAMESPACE = "urn:m8flow:bpmn:extensions"
DEFAULT_MANUAL_RETRIES = 3
_BPMN_NAMESPACE = "http://www.omg.org/spec/BPMN/20100524/MODEL"
_RETRYABLE_TASKS = {"serviceTask", "scriptTask"}
_INTEGER = re.compile(r"[0-9]+\Z")


def manual_retry_limits(source_bpmn_xml: str | bytes) -> dict[str, int]:
    """Validate and return per-BPMN-task manual retry overrides."""
    try:
        root = ElementTree.fromstring(source_bpmn_xml)
    except Exception as exc:
        raise ValidationError(f"BPMN XML is not parseable: {exc}") from exc
    limits: dict[str, int] = {}
    for task in root.iter():
        if not isinstance(task.tag, str):
            continue
        kind = task.tag.rsplit("}", 1)[-1]
        task_id = task.get("id")
        extension = task.find(f"{{{_BPMN_NAMESPACE}}}extensionElements")
        if extension is None:
            continue
        values = extension.findall(f"{{{M8FLOW_BPMN_NAMESPACE}}}manualRetries")
        if values and kind not in _RETRYABLE_TASKS:
            raise ValidationError(
                "m8flow:manualRetries is supported only on Service Tasks "
                "and Script Tasks"
            )
        if kind not in _RETRYABLE_TASKS:
            continue
        if len(values) > 1:
            raise ValidationError(
                f"Task {task_id!r} has more than one m8flow:manualRetries value"
            )
        if not values:
            continue
        text = values[0].text or ""
        value = text.strip()
        if not _INTEGER.fullmatch(value):
            raise ValidationError(
                f"Task {task_id!r} m8flow:manualRetries must be a non-negative integer"
            )
        try:
            retry_limit = int(value)
        except ValueError as exc:
            raise ValidationError(
                f"Task {task_id!r} m8flow:manualRetries must be a supported "
                "non-negative integer"
            ) from exc
        if task_id:
            limits[task_id] = retry_limit
    return limits


def validate_manual_retry_bpmn(source_bpmn_xml: str | bytes) -> None:
    """Validate all ``m8flow:manualRetries`` properties in BPMN XML."""
    manual_retry_limits(source_bpmn_xml)


def retryable_bpmn_task_ids(source_bpmn_xml: str | bytes) -> frozenset[str]:
    try:
        root = ElementTree.fromstring(source_bpmn_xml)
    except Exception as exc:
        raise ValidationError(f"Invalid BPMN XML: {exc}") from exc
    return frozenset(
        task_id
        for task in root.iter()
        if isinstance(task.tag, str)
        and task.tag.rsplit("}", 1)[-1] in _RETRYABLE_TASKS
        and (task_id := task.get("id")) is not None
    )


def manual_retry_limit_for_task(
    source_bpmn_xml: str | bytes,
    task_id: str,
    *,
    task_definition: Mapping[str, object] | None = None,
) -> int:
    """Resolve an override from pinned BPMN, defaulting when it is absent."""
    del task_definition  # The source XML is the authoritative pinned definition.
    return manual_retry_limits(source_bpmn_xml).get(task_id, DEFAULT_MANUAL_RETRIES)
