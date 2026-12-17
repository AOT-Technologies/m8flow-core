#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from unittest.mock import Mock

import pytest
from m8flow_core import api

from m8flow_sample_app.workflows.instances import get_task_retry_availability


def test_retry_availability_uses_core_query(monkeypatch: pytest.MonkeyPatch) -> None:
    session = Mock()
    expected = api.TaskRetryAvailability(available=True)
    execute_query = Mock(return_value=expected)
    monkeypatch.setattr(api, "execute_query", execute_query)

    assert (
        get_task_retry_availability(
            session,
            tenant_id="tenant-a",
            process_instance_id=14,
            user_id=7,
            task_run_id="task-run-1",
        )
        == expected
    )
    execute_query.assert_called_once_with(
        session,
        api.GetTaskRetryAvailabilityQuery(
            tenant_id="tenant-a",
            process_instance_id=14,
            task_run_id="task-run-1",
            user_id=7,
        ),
    )


def test_retry_availability_hides_action_when_not_authorized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = Mock()

    def reject_query(*_args, **_kwargs):
        raise api.AuthorizationError("task.retry denied")

    monkeypatch.setattr(api, "execute_query", reject_query)

    assert (
        get_task_retry_availability(
            session,
            tenant_id="tenant-a",
            process_instance_id=14,
            user_id=7,
            task_run_id="task-run-1",
        )
        is None
    )
