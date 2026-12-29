#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""M8Flow policy for uncaught error and escalation events.

BPMN 2.0.2 leaves the process behaviour unspecified when no catcher matches.
M8Flow's policy: an uncaught escalation is ignored and the flow continues; an
uncaught error end event puts the instance into error, like any other error.
"""

from __future__ import annotations

import pytest
from SpiffWorkflow.util.task import TaskState
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.process_instance_event import ProcessInstanceEventModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services.error_escalation_runtime import ERROR_DETAILS_KEY
from m8flow_core.services.workflow_engine import _restore_workflow
from test_bpmn_error_escalation_runtime import (
    REVIEW,
    _complete_review,
    _pending,
    _start,
    _status,
    _task_states,
)
from test_bpmn_error_escalation_standards import (
    ERROR,
    MAIN_START,
    _bpmn,
    _error_end,
    _escalation_then_continue,
    _flow,
    _markers,
    _process,
    _run,
    _run_uncaught,
    _script,
    _work,
)


def test_uncaught_escalation_is_ignored_and_the_flow_continues():
    workflow = _run(_process(_work(_escalation_then_continue())))
    assert workflow.completed
    assert _markers(workflow) == {"before_throw", "after_inner", "main_done"}


def test_uncaught_error_end_event_stops_the_flow():
    workflow = _run_uncaught(_process(_work(_error_end(ERROR("ErrA")))))
    [after] = [t for t in workflow.get_tasks() if t.task_spec.name == "After"]
    assert after.state != TaskState.COMPLETED


def _review_then(thrower: str) -> str:
    return _bpmn(
        f"{MAIN_START}{REVIEW}{_work(thrower)}"
        f'{_script("After", "main_done = True")}<bpmn:endEvent id="EndEvent" />'
        f"{_flow('f1', 'Mark', 'Review')}{_flow('f2', 'Review', 'Work')}"
        f"{_flow('f3', 'Work', 'After')}{_flow('f4', 'After', 'EndEvent')}"
    )


def _event_types(session: Session, instance) -> set[str]:
    return set(
        session.scalars(
            select(ProcessInstanceEventModel.event_type).where(
                ProcessInstanceEventModel.process_instance_id == instance.id
            )
        )
    )


def test_uncaught_error_end_event_puts_the_instance_into_error(
    session: Session,
) -> None:
    tenant, user, instance = _start(session, _review_then(_error_end(ERROR("ErrA"))))

    with pytest.raises(Exception, match="Error 'A' was not caught"):
        _complete_review(session, tenant, user)

    assert _status(session, tenant, instance) == api.ProcessInstanceStatus.error
    states = _task_states(session, instance)
    # Core closes every unfinished task of a failed instance, the failed one too.
    assert states["Work::Boom"] == states["After"] == {"TERMINATED"}
    restored = _restore_workflow(
        session.get(type(instance), instance.id).workflow_state_json
    )
    [boom] = [t for t in restored.get_tasks() if t.task_spec.name == "Boom"]
    assert boom.state == TaskState.ERROR
    assert boom.internal_data[ERROR_DETAILS_KEY]["code"] == "A"
    assert {"process_instance_error", "task_failed"} <= _event_types(session, instance)


def test_uncaught_escalation_is_persisted_as_a_completed_instance(
    session: Session,
) -> None:
    """Through the API: the instance, its tasks and its work item stay clean."""
    tenant, user, instance = _start(session, _review_then(_escalation_then_continue()))

    _complete_review(session, tenant, user)

    assert _status(session, tenant, instance) == api.ProcessInstanceStatus.complete
    assert _pending(session, tenant, user) == []
    states = _task_states(session, instance)
    for name in {"Review", "Work", "Work::Boom", "Work::AfterInner", "After"}:
        assert states[name] == {"COMPLETED"}, name
    assert all(state_set <= {"COMPLETED"} for state_set in states.values()), states
    work_items = session.scalars(
        select(WorkItemModel).where(WorkItemModel.process_instance_id == instance.id)
    ).all()
    assert [(item.completed, item.completed_by_user_id) for item in work_items] == [
        (True, user.id)
    ]
    event_types = _event_types(session, instance)
    assert {"process_instance_error", "task_failed"}.isdisjoint(event_types)
    assert "process_instance_completed" in event_types
