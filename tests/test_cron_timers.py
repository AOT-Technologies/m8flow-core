#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from datetime import UTC, datetime, timedelta, timezone

import pytest

from m8flow_core.errors import ValidationError
from m8flow_core.services.cron_timers import (
    next_cron_datetime,
    normalize_cron_expression,
)
from m8flow_core.services.scheduler_runtime import (
    _next_timer_start_task_payload_after_fire,
)


def test_camunda_minute_cron_returns_next_matching_time_in_utc() -> None:
    assert next_cron_datetime(
        "0 0/1 * * * ?",
        datetime(2026, 12, 9, 8, 0, 0, tzinfo=UTC),
    ) == datetime(2026, 12, 9, 8, 1, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("expression", "after", "expected"),
    [
        # These vectors follow the field/operator semantics documented by
        # Camunda 7.23's CronExpression:
        # https://github.com/camunda/camunda-bpm-platform/blob/7.23.0/engine/src/main/java/org/camunda/bpm/engine/impl/calendar/CronExpression.java
        (
            "0,30 * * * * ?",
            datetime(2026, 1, 1, 8, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 1, 8, 0, 30, tzinfo=UTC),
        ),
        (
            "0-10 * * * * ?",
            datetime(2026, 1, 1, 8, 0, 10, tzinfo=UTC),
            datetime(2026, 1, 1, 8, 1, 0, tzinfo=UTC),
        ),
        (
            "0/15 * * * * ?",
            datetime(2026, 1, 1, 8, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 1, 8, 0, 15, tzinfo=UTC),
        ),
        (
            "0 5,10 8 ? * *",
            datetime(2026, 1, 1, 8, 4, 0, tzinfo=UTC),
            datetime(2026, 1, 1, 8, 5, 0, tzinfo=UTC),
        ),
        (
            "0 0 8-10 ? * *",
            datetime(2026, 1, 1, 8, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 1, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 22-2 ? * *",
            datetime(2026, 1, 1, 23, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 2, 0, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 1,15 * ?",
            datetime(2026, 1, 1, 9, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 15, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 5-10 * ?",
            datetime(2026, 1, 10, 9, 0, 0, tzinfo=UTC),
            datetime(2026, 2, 5, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 1/10 * ?",
            datetime(2026, 1, 1, 9, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 11, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 L * ?",
            datetime(2026, 1, 1, 9, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 31, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 15W * ?",
            datetime(2026, 2, 1, tzinfo=UTC),
            datetime(2026, 2, 16, 9, 0, 0, tzinfo=UTC),
        ),
        # January 2026 ends on Saturday; May 2026 ends on Sunday.
        (
            "0 0 9 LW * ?",
            datetime(2026, 1, 1, tzinfo=UTC),
            datetime(2026, 1, 30, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 LW * ?",
            datetime(2026, 5, 1, tzinfo=UTC),
            datetime(2026, 5, 29, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 1 JAN,MAR ?",
            datetime(2026, 1, 1, 9, 0, 0, tzinfo=UTC),
            datetime(2026, 3, 1, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 1 JAN-MAR ?",
            datetime(2026, 3, 1, 9, 0, 0, tzinfo=UTC),
            datetime(2027, 1, 1, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 1 NOV-FEB ?",
            datetime(2026, 12, 1, 9, 0, 0, tzinfo=UTC),
            datetime(2027, 1, 1, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 1 JAN/2 ?",
            datetime(2026, 1, 1, 9, 0, 0, tzinfo=UTC),
            datetime(2026, 3, 1, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 ? * MON,WED,FRI",
            datetime(2026, 1, 5, 9, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 7, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 ? * MON-FRI",
            datetime(2026, 1, 9, 9, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 12, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 ? * 6-2",
            datetime(2026, 1, 6, 10, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 9, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 ? * FRI-MON",
            datetime(2026, 1, 12, 10, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 16, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 ? * FRI-MON/2",
            datetime(2026, 1, 9, 10, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 11, 9, 0, 0, tzinfo=UTC),
        ),
        # Camunda numbers use Sunday=1; this overflowing range selects Friday
        # and Sunday when stepped by two.
        (
            "0 0 9 ? * 6-2/2",
            datetime(2026, 1, 6, 10, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 9, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 9 ? * 6#3",
            datetime(2026, 1, 1, tzinfo=UTC),
            datetime(2026, 1, 16, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 0 1 1 ? 2027,2029",
            datetime(2027, 1, 1, tzinfo=UTC),
            datetime(2029, 1, 1, 0, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 0 1 1 ? 2027-2029",
            datetime(2027, 1, 1, tzinfo=UTC),
            datetime(2028, 1, 1, 0, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 0 1 1 ? 2027/2",
            datetime(2027, 1, 1, tzinfo=UTC),
            datetime(2029, 1, 1, 0, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 0 1 1 ? *",
            datetime(1970, 1, 1, tzinfo=UTC),
            datetime(1971, 1, 1, 0, 0, 0, tzinfo=UTC),
        ),
        (
            "0 0 0 1 1 ? 1970",
            datetime(1969, 12, 31, 23, 59, 59, tzinfo=UTC),
            datetime(1970, 1, 1, tzinfo=UTC),
        ),
        (
            "0 0 0 1 1 ? 2199",
            datetime(2198, 12, 31, 23, 59, 59, tzinfo=UTC),
            datetime(2199, 1, 1, tzinfo=UTC),
        ),
        (
            "0 0 0 1 1 ? 2199",
            datetime(2199, 1, 1, tzinfo=UTC),
            None,
        ),
    ],
)
def test_camunda_7_23_cron_conformance_vectors(
    expression: str, after: datetime, expected: datetime | None
) -> None:
    assert next_cron_datetime(expression, after) == expected


def test_cron_schedule_calculation_normalizes_worker_timezone_to_utc() -> None:
    pacific_standard_time = timezone(timedelta(hours=-8))
    assert next_cron_datetime(
        "0 0 9 ? * MON-FRI",
        datetime(2026, 12, 9, 0, 30, tzinfo=pacific_standard_time),
    ) == datetime(2026, 12, 9, 9, 0, tzinfo=UTC)


def test_numeric_camunda_weekdays_use_sunday_as_one() -> None:
    assert next_cron_datetime(
        "0 0 9 ? * 2-6",
        datetime(2026, 12, 13, 8, 0, 0, tzinfo=UTC),  # Sunday
    ) == datetime(2026, 12, 14, 9, 0, 0, tzinfo=UTC)  # Monday


@pytest.mark.parametrize(
    ("weekday_field", "normalized_weekdays", "after", "expected"),
    [
        (
            "7/2",
            "SAT",
            datetime(2026, 1, 4, 10, tzinfo=UTC),
            datetime(2026, 1, 10, 9, tzinfo=UTC),
        ),
        (
            "2-7/2",
            "MON,WED,FRI",
            datetime(2026, 1, 4, 10, tzinfo=UTC),
            datetime(2026, 1, 5, 9, tzinfo=UTC),
        ),
        (
            "*/2",
            "SUN,TUE,THU,SAT",
            datetime(2026, 1, 4, 10, tzinfo=UTC),
            datetime(2026, 1, 6, 9, tzinfo=UTC),
        ),
        (
            "SAT/2",
            "SAT",
            datetime(2026, 1, 4, 10, tzinfo=UTC),
            datetime(2026, 1, 10, 9, tzinfo=UTC),
        ),
        (
            "FRI/2",
            "FRI",
            datetime(2026, 1, 9, 10, tzinfo=UTC),
            datetime(2026, 1, 16, 9, tzinfo=UTC),
        ),
        (
            "6-2/2",
            "FRI,SUN",
            datetime(2026, 1, 6, 10, tzinfo=UTC),
            datetime(2026, 1, 9, 9, tzinfo=UTC),
        ),
    ],
)
def test_numeric_camunda_weekday_steps_use_one_based_range(
    weekday_field: str,
    normalized_weekdays: str,
    after: datetime,
    expected: datetime,
) -> None:
    expression = f"0 0 9 ? * {weekday_field}"
    assert normalize_cron_expression(expression) == f"0 0 9 ? * {normalized_weekdays}"
    assert (
        next_cron_datetime(
            expression,
            after,
        )
        == expected
    )


def test_weekday_at_nine_and_numeric_weekday_ordinal() -> None:
    assert next_cron_datetime(
        "0 0 9 ? * MON-FRI",
        datetime(2026, 12, 12, 10, 0, tzinfo=UTC),  # Saturday
    ) == datetime(2026, 12, 14, 9, 0, 0, tzinfo=UTC)
    assert next_cron_datetime(
        "0 0 9 ? * 6#3",
        datetime(2026, 1, 1, tzinfo=UTC),
    ) == datetime(2026, 1, 16, 9, 0, 0, tzinfo=UTC)  # Third Friday


def test_camunda_nearest_weekday_modifier_is_supported() -> None:
    assert next_cron_datetime(
        "0 0 9 15W * ?",
        datetime(2026, 2, 1, tzinfo=UTC),
    ) == datetime(2026, 2, 16, 9, 0, 0, tzinfo=UTC)


def test_day_of_month_cron_modifiers_are_case_insensitive() -> None:
    assert normalize_cron_expression("0 0 9 15w * ?") == "0 0 9 15W * ?"
    assert next_cron_datetime(
        "0 0 9 15w * ?",
        datetime(2026, 2, 1, tzinfo=UTC),
    ) == datetime(2026, 2, 16, 9, 0, 0, tzinfo=UTC)
    assert next_cron_datetime(
        "0 0 9 lw * ?",
        datetime(2026, 1, 1, tzinfo=UTC),
    ) == datetime(2026, 1, 30, 9, 0, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("expression", "after", "expected"),
    [
        # The first of January 2022 was Saturday; 1W must not cross backward
        # into the previous month.
        (
            "0 0 9 1W * ?",
            datetime(2022, 1, 1, tzinfo=UTC),
            datetime(2022, 1, 3, 9, tzinfo=UTC),
        ),
        # The last day of January 2026 was Saturday; 31W selects Friday 30th.
        (
            "0 0 9 31W * ?",
            datetime(2026, 1, 1, tzinfo=UTC),
            datetime(2026, 1, 30, 9, tzinfo=UTC),
        ),
    ],
)
def test_camunda_nearest_weekday_modifier_stays_within_month(
    expression: str, after: datetime, expected: datetime
) -> None:
    assert next_cron_datetime(expression, after) == expected


@pytest.mark.parametrize(
    ("after", "expected"),
    [
        (datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 30, 9, tzinfo=UTC)),
        (datetime(2027, 1, 1, tzinfo=UTC), datetime(2027, 1, 29, 9, tzinfo=UTC)),
    ],
)
def test_camunda_last_weekday_modifier_is_supported(
    after: datetime, expected: datetime
) -> None:
    assert next_cron_datetime("0 0 9 LW * ?", after) == expected

    # If the adjusted day has passed, skip to the following month's last
    # weekday instead of returning the preceding Friday in the past.
    assert next_cron_datetime(
        "0 0 9 LW * ?",
        datetime(2026, 1, 30, 10, tzinfo=UTC),
    ) == datetime(2026, 2, 27, 9, tzinfo=UTC)


@pytest.mark.parametrize(
    ("after", "expected"),
    [
        (
            datetime(2026, 1, 30, 2, 0, 0, tzinfo=UTC),  # Saturday month-end
            datetime(2026, 1, 30, 2, 0, 1, tzinfo=UTC),
        ),
        (
            datetime(2026, 5, 29, 2, 0, 0, tzinfo=UTC),  # Sunday month-end
            datetime(2026, 5, 29, 2, 0, 1, tzinfo=UTC),
        ),
    ],
)
def test_dense_last_weekday_cron_advances_past_weekend_month_end(
    after: datetime, expected: datetime
) -> None:
    assert (
        next_cron_datetime(
            "* * * LW * ?",
            after,
        )
        == expected
    )


@pytest.mark.parametrize(
    ("after", "expected"),
    [
        (
            datetime(2026, 1, 31, 2, 0, 0, tzinfo=UTC),  # Saturday month-end
            datetime(2026, 2, 27, 0, 0, 0, tzinfo=UTC),
        ),
        (
            datetime(2026, 5, 30, 2, 0, 0, tzinfo=UTC),  # Saturday before Sunday end
            datetime(2026, 6, 30, 0, 0, 0, tzinfo=UTC),
        ),
        (
            datetime(2026, 5, 31, 2, 0, 0, tzinfo=UTC),  # Sunday month-end
            datetime(2026, 6, 30, 0, 0, 0, tzinfo=UTC),
        ),
    ],
)
def test_dense_last_weekday_cron_skips_exhausted_weekend_month(
    after: datetime, expected: datetime
) -> None:
    assert next_cron_datetime("* * * LW * ?", after) == expected


def test_cron_optional_year_field_supports_camunda_year_range() -> None:
    assert next_cron_datetime(
        "0 0 0 1 1 ? 2199",
        datetime(2198, 12, 31, 23, 59, 59, tzinfo=UTC),
    ) == datetime(2199, 1, 1, 0, 0, 0, tzinfo=UTC)


def test_cron_recurrence_advances_from_due_occurrence_after_delayed_poll() -> None:
    payload = _next_timer_start_task_payload_after_fire(
        {
            "event_value": {
                "cycles": -1,
                "cron": "0 0/1 * * * ?",
                "next": "2026-12-09T08:01:00+00:00",
                "timezone": "UTC",
            },
            "run_at_in_seconds": 0,
            "task_guid": "timer-task",
            "task_spec_name": "TimerStart",
            "task_spec_type": "StartEvent",
        }
    )

    assert payload is not None
    assert payload["event_value"]["next"] == "2026-12-09T08:02:00+00:00"


@pytest.mark.parametrize(
    "expression",
    [
        "0 * * * ?",  # missing required seconds field
        "60 0/1 * * * ?",  # seconds out of range
        "0 0 9 ? * 8",  # Camunda weekday out of range
        "0 0 9 ? * 8/2",  # stepped weekday out of range
        "0 0 9 ? * */0",  # non-positive weekday step
        "0 0 0 1 1 ? 2200",  # outside the Camunda year range
        "0 0 0 1 1 ? 2028L",  # unsupported year modifier
        "0 0 9 1,? * *",  # invalid/question modifier placement
        "0 0 9 1,? * ?",  # partial day-of-month question marker
        "0 0 9 ? ? MON",  # question marker in the month field
        "0 0 9 ? * 6L",  # unsupported last-weekday modifier
        "0 0 9 ? * 6l",  # unsupported modifier is also rejected lowercase
        "0 0 9 1 * MON",  # day-of-month and day-of-week both specified
        "0 0 9 1 * *",  # neither day field has a no-specific-value marker
        "0 0 9 ? * ?",  # both day fields use the no-specific-value marker
        "0 0 9 ? * MON#1,FRI#3",  # multiple '#' expressions in one field
        "@daily",  # unsupported cron macro
    ],
)
def test_invalid_or_unsupported_cron_fails_with_validation_error(
    expression: str,
) -> None:
    with pytest.raises(ValidationError, match="(?i)cron"):
        normalize_cron_expression(expression)
