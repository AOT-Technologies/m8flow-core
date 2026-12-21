#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""BPMN policy for manually retrying failed task runs."""

from __future__ import annotations

import re
from functools import lru_cache

from defusedxml import ElementTree

from m8flow_core.errors import ValidationError

M8FLOW_BPMN_NAMESPACE = "urn:m8flow:bpmn:extensions"
DEFAULT_MANUAL_RETRIES = 3
MANUAL_RETRY_CHECKPOINT_KEY = "m8f_manual_retry_checkpoint"
_BPMN_NAMESPACE = "http://www.omg.org/spec/BPMN/20100524/MODEL"
_RETRYABLE_TASKS = {"serviceTask", "scriptTask"}
_INTEGER = re.compile(r"[0-9]+\Z")


@lru_cache(maxsize=256)
def _manual_retry_policy(
    source_bpmn_xml: str | bytes,
) -> tuple[frozenset[str], tuple[tuple[str, int], ...]]:
    """Parse a pinned BPMN retry policy once, with bounded process memory."""
    try:
        root = ElementTree.fromstring(source_bpmn_xml)
    except Exception as exc:
        raise ValidationError(f"BPMN XML is not parseable: {exc}") from exc
    retryable_task_ids: set[str] = set()
    limits: dict[str, int] = {}
    for task in root.iter():
        if not isinstance(task.tag, str):
            continue
        kind = task.tag.rsplit("}", 1)[-1]
        task_id = task.get("id")
        if kind in _RETRYABLE_TASKS and task_id:
            retryable_task_ids.add(task_id)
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
    return frozenset(retryable_task_ids), tuple(limits.items())


def manual_retry_limits(source_bpmn_xml: str | bytes) -> dict[str, int]:
    """Validate and return per-BPMN-task manual retry overrides."""
    _, limits = _manual_retry_policy(source_bpmn_xml)
    return dict(limits)


def validate_manual_retry_bpmn(source_bpmn_xml: str | bytes) -> None:
    """Validate all ``m8flow:manualRetries`` properties in BPMN XML."""
    manual_retry_limits(source_bpmn_xml)


def retryable_bpmn_task_ids(source_bpmn_xml: str | bytes) -> frozenset[str]:
    """Return retryable tasks, reusing the bounded cache for pinned BPMN."""
    retryable_task_ids, _ = _manual_retry_policy(source_bpmn_xml)
    return retryable_task_ids


def manual_retry_task_limits(source_bpmn_xml: str | bytes) -> dict[str, int]:
    """Return effective limits for retryable tasks, including the default."""
    retryable_task_ids, overrides = _manual_retry_policy(source_bpmn_xml)
    override_by_task = dict(overrides)
    return {
        task_id: override_by_task.get(task_id, DEFAULT_MANUAL_RETRIES)
        for task_id in retryable_task_ids
    }


def manual_retry_limit_for_task(
    source_bpmn_xml: str | bytes,
    task_id: str,
) -> int:
    """Resolve an override from pinned BPMN, defaulting when it is absent."""
    return manual_retry_limits(source_bpmn_xml).get(task_id, DEFAULT_MANUAL_RETRIES)
