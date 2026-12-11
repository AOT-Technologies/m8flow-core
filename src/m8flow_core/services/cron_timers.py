#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Camunda-style cron parsing and UTC schedule calculation for BPMN timers."""

from __future__ import annotations

import ast
import re
from bisect import bisect_right
from datetime import UTC, datetime, timedelta

from croniter import CroniterBadDateError, CroniterError, croniter  # type: ignore[import-untyped]
from SpiffWorkflow.bpmn.specs.event_definitions.timer import CycleTimerEventDefinition

from m8flow_core.errors import ValidationError

_YEAR_MIN = 1970
_YEAR_MAX = 2199
_WEEKDAY_NAMES = ("SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT")


def normalize_cron_expression(expression: str) -> str:
    """Remove BPMN expression quotes and validate six or seven cron fields."""
    normalized = expression.strip()
    if (
        len(normalized) >= 2
        and normalized[0] == normalized[-1]
        and normalized[0] in "'\""
    ):
        normalized = normalized[1:-1].strip()

    fields = normalized.split()
    if len(fields) not in (6, 7):
        raise ValidationError(
            "Cron timeCycle must have six required fields and an optional year field"
        )

    if fields[3] != "?" and fields[5] != "?":
        raise ValidationError(
            "Cron requires '?' in the day-of-month or day-of-week field"
        )

    if fields[4] != "?" and "?" in fields[4]:
        raise ValidationError(
            "Cron '?' is only supported as a whole day-of-month field"
        )

    if fields[5] != "?" and "?" in fields[5]:
        raise ValidationError("Cron '?' is only supported as a whole day-of-week field")

    if fields[5] != "?":
        fields[5] = _normalize_weekdays(fields[5])
    base = _croniter_expression(fields)
    if not croniter.is_valid(base, second_at_beginning=True):
        raise ValidationError(
            f"Invalid or unsupported Camunda cron expression: {normalized!r}"
        )
    if len(fields) == 7:
        _parse_years(fields[6])
    return " ".join(fields)


def is_cron_expression(expression: str) -> bool:
    """Recognize cron-shaped static values without consuming script expressions."""
    value = expression.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
        candidate = value[1:-1].strip()
        # An outer quote pair around a cron literal is common in BPMN
        # expressions. A conditional expression can also begin and end with
        # quotes, though; its branch literals remain inside the candidate.
        if "'" in candidate or '"' in candidate:
            return False
        value = candidate

    fields = value.split()
    if not fields:
        return False
    try:
        ast.parse(value, mode="eval")
    except (SyntaxError, ValueError):
        pass
    else:
        # Cron fields are not valid Python expressions, while BPMN timeCycle
        # expressions can use operators that also appear in cron fields, such
        # as ``*``. Recognize valid expressions before applying cron heuristics.
        return False

    has_expression_syntax = any(
        character in value for character in "()=:+[]{}"
    ) or bool(re.search(r"\b(if|else|and|or|not|is|in|True|False|None)\b", value))
    # BPMN timeCycle values can be expressions whose first token happens to
    # look like a cron field (for example, ``0 if flag else 'R/PT5M'``).
    # Expression syntax takes precedence so Spiff can evaluate those values.
    if has_expression_syntax:
        return False

    return (
        value.startswith("@")
        or len(fields) in (6, 7)
        or (len(fields) > 1 and bool(re.match(r"^[0-9*?,]", fields[0])))
    )


def next_cron_datetime(expression: str, after: datetime) -> datetime | None:
    """Return the next UTC fire time strictly after ``after``.

    BPMN cron schedules use UTC, avoiding host-local timezone and DST variation.
    """
    normalized = normalize_cron_expression(expression)
    fields = normalized.split()
    base = _croniter_expression(fields)
    last_weekday = fields[3] == "LW"
    years = _parse_years(fields[6]) if len(fields) == 7 else None
    reference = after.astimezone(UTC) if after.tzinfo else after.replace(tzinfo=UTC)

    try:
        iterator = croniter(
            base,
            reference,
            ret_type=datetime,
            second_at_beginning=True,
            day_or=False,
            max_years_between_matches=_YEAR_MAX - _YEAR_MIN + 1,
        )
        for _ in range(5000):
            candidate_value = iterator.get_next(datetime)
            if not isinstance(candidate_value, datetime):
                raise ValidationError("Cron parser returned a non-datetime occurrence")
            candidate = candidate_value
            candidate = candidate.astimezone(UTC)
            if years is None or candidate.year in years:
                if last_weekday:
                    if candidate.weekday() == 5:
                        candidate -= timedelta(days=1)
                    elif candidate.weekday() == 6:
                        candidate -= timedelta(days=2)
                if candidate > reference:
                    return candidate
                continue
            next_index = bisect_right(sorted(years), candidate.year)
            allowed = sorted(years)
            if next_index == len(allowed):
                return None
            next_year = allowed[next_index]
            iterator = croniter(
                base,
                datetime(next_year - 1, 12, 31, 23, 59, 59, tzinfo=UTC),
                ret_type=datetime,
                second_at_beginning=True,
                day_or=False,
                max_years_between_matches=_YEAR_MAX - _YEAR_MIN + 1,
            )
        raise ValidationError("Cron expression has too many unmatched year candidates")
    except (CroniterBadDateError, CroniterError, ValueError, OverflowError) as exc:
        raise ValidationError(
            f"Invalid or unsupported Camunda cron expression: {normalized!r}"
        ) from exc


def utc_now() -> datetime:
    """Clock seam for deterministic timer scheduling and tests."""
    return datetime.now(UTC)


def _croniter_expression(fields: list[str]) -> str:
    """Translate Camunda-only day forms for croniter validation/calculation."""
    croniter_fields = fields[:6]
    for index in (3, 5):
        if croniter_fields[index] == "?":
            croniter_fields[index] = "*"
    if croniter_fields[3] == "LW":
        croniter_fields[3] = "L"
    return " ".join(croniter_fields)


class CronCycleTimerEventDefinition(CycleTimerEventDefinition):
    """Spiff recurring timer backed by a persisted Camunda cron expression."""

    def cycle_complete(self, my_task: object) -> bool:
        event_value = my_task._get_internal_data("event_value")  # type: ignore[attr-defined]
        if isinstance(event_value, dict) and event_value.get("cycles") == 0:
            my_task.internal_data.pop("event_value", None)  # type: ignore[attr-defined]
            my_task.internal_data["event_fired"] = True  # type: ignore[attr-defined]
            return False

        occurrence_only = False
        if event_value is None:
            next_at = next_cron_datetime(self.expression, utc_now())
            if next_at is None:
                task_workflow = getattr(my_task, "workflow", None)
                top_workflow = getattr(task_workflow, "top_workflow", task_workflow)
                occurrence_start_name = getattr(
                    top_workflow,
                    "_m8f_timer_start_occurrence_task_spec_name",
                    None,
                )
                task_spec = getattr(my_task, "task_spec", None)
                if getattr(task_spec, "name", None) != occurrence_start_name:
                    raise ValidationError(
                        f"Cron timeCycle {self.expression!r} has no future occurrence"
                    )
                # A final scheduled occurrence still needs the start task
                # primed before the runtime forces that occurrence due.
                next_at = datetime.max.replace(tzinfo=UTC)
                occurrence_only = True
            event_value = {
                "cycles": -1,
                "cron": normalize_cron_expression(self.expression),
                "next": next_at.isoformat(),
                "timezone": "UTC",
            }
            if occurrence_only:
                event_value["timer_start_occurrence_once"] = True

        next_value = event_value.get("next")
        if not isinstance(next_value, str):
            raise ValidationError("Cron timer state is missing its next timestamp")
        next_at = datetime.fromisoformat(next_value)
        if next_at.tzinfo is None:
            next_at = next_at.replace(tzinfo=UTC)

        ready = next_at <= utc_now()
        if ready:
            if event_value.get("timer_start_occurrence_once"):
                event_value["cycles"] = 0
            else:
                following_at = next_cron_datetime(self.expression, next_at)
                event_value["cycles"] = -1 if following_at is not None else 0
                if following_at is not None:
                    event_value["next"] = following_at.isoformat()
        my_task._set_internal_data(event_value=event_value)  # type: ignore[attr-defined]
        return ready


def _normalize_weekdays(field: str) -> str:
    """Convert Camunda/Quartz 1=Sunday..7=Saturday to croniter weekday names."""
    if "#" in field and "," in field:
        raise ValidationError(
            "Cron day-of-week '#' syntax cannot be combined with a list"
        )

    def weekday(value: str) -> str:
        if value.isdigit():
            number = int(value)
            if not 1 <= number <= 7:
                raise ValidationError("Cron day-of-week values must be between 1 and 7")
            return _WEEKDAY_NAMES[number - 1]
        return value.upper()

    normalized_terms: list[str] = []
    for term in field.split(","):
        if "#" in term:
            day, ordinal = term.split("#", 1)
            if not ordinal.isdigit() or not 1 <= int(ordinal) <= 5:
                raise ValidationError("Cron weekday ordinals must be between 1 and 5")
            normalized_terms.append(f"{weekday(day)}#{ordinal}")
        elif term.endswith("L"):
            raise ValidationError(
                "Cron last-weekday ('L' in day-of-week) syntax is not supported"
            )
        elif "/" in term:
            span, step = term.split("/", 1)
            if span == "*":
                normalized_terms.append(f"*/{step}")
            elif "-" in span:
                start, end = span.split("-", 1)
                normalized_terms.append(f"{weekday(start)}-{weekday(end)}/{step}")
            else:
                normalized_terms.append(f"{weekday(span)}/{step}")
        elif "-" in term:
            start, end = term.split("-", 1)
            normalized_terms.append(f"{weekday(start)}-{weekday(end)}")
        elif term == "*":
            normalized_terms.append(term)
        else:
            normalized_terms.append(weekday(term))
    return ",".join(normalized_terms)


def _parse_years(field: str) -> set[int]:
    """Expand Camunda's optional numeric year list/range/step field."""
    allowed: set[int] = set()
    for term in field.split(","):
        if not term:
            raise ValidationError("Cron year field contains an empty list item")
        if "/" in term:
            span, raw_step = term.split("/", 1)
            if not raw_step.isdigit() or int(raw_step) < 1:
                raise ValidationError("Cron year steps must be positive integers")
            step = int(raw_step)
        else:
            span, step = term, 1

        if span == "*":
            start, end = _YEAR_MIN, _YEAR_MAX
        elif re.fullmatch(r"\d{4}-\d{4}", span):
            start_text, end_text = span.split("-")
            start, end = int(start_text), int(end_text)
        elif span.isdigit():
            start = int(span)
            end = _YEAR_MAX if "/" in term else start
        else:
            raise ValidationError(f"Unsupported cron year field: {field!r}")

        if start < _YEAR_MIN or end > _YEAR_MAX or start > end:
            raise ValidationError("Cron year values must be between 1970 and 2199")
        allowed.update(range(start, end + 1, step))
    if not allowed:
        raise ValidationError("Cron year field does not select any years")
    return allowed
