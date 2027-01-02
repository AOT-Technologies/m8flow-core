#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Ad-hoc subprocesses: tasks offered together, done in any order."""

from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from m8flow_core import api
from m8flow_core.models.scheduler_job import SchedulerJobModel
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel
from m8flow_core.models.work_item import WorkItemModel
from m8flow_core.services import process_definitions
from m8flow_core.services.authorization import ROLE_ADMIN, ensure_v1_role
from m8flow_core.services.call_activities import CallActivityDefinition
from m8flow_core.services.workflow_engine import (
    _WORKFLOW_SERIALIZER,
    _RuntimeSpiffBpmnParser,
)

SAMPLE = (
    Path(__file__).parent / "fixtures" / "ad_hoc" / "row54-adhoc-subprocess.bpmn"
).read_text(encoding="utf-8")

_DEFINITIONS = (
    '<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" '
    'id="Defs" targetNamespace="http://bpmn.io/schema/bpmn">{process}'
    '<bpmn:error id="Err" errorCode="BAD"/></bpmn:definitions>'
)
DOCS = ("Adhoc_docs", {"docs_verified": True})
CHECK = ("Adhoc_bg", {"background_checked": True})
NOTES = ("Adhoc_notes", {"notes": "fine", "notes_added": True})


def _user(name: str, extra: str = "") -> str:
    return f'<bpmn:userTask id="{name}">{extra}</bpmn:userTask>'


def _script(name: str, code: str) -> str:
    return (
        f'<bpmn:scriptTask id="{name}"><bpmn:script>{code}</bpmn:script>'
        "</bpmn:scriptTask>"
    )


def _flow(source: str, target: str) -> str:
    return (
        f'<bpmn:sequenceFlow id="f_{source}_{target}" sourceRef="{source}" '
        f'targetRef="{target}"/>'
    )


def _ad_hoc(
    body: str, condition: str | None = None, name: str = "adhoc", attrs: str = ""
) -> str:
    completion = (
        f"<bpmn:completionCondition>{condition}</bpmn:completionCondition>"
        if condition is not None
        else ""
    )
    return (
        f'<bpmn:adHocSubProcess id="{name}" {attrs}>{body}{completion}'
        "</bpmn:adHocSubProcess>"
    )


def _process(
    ad_hoc: str, *, prep: str = "done = 0", check: str = "pass", extra: str = ""
) -> str:
    """start, a script, the ad-hoc subprocess, a script, a user task ``after``."""
    return _DEFINITIONS.format(
        process='<bpmn:process id="main" isExecutable="true">'
        '<bpmn:startEvent id="begin"/>'
        + _script("prep", prep)
        + ad_hoc
        + _script("check", check)
        + _user("after")
        + '<bpmn:endEvent id="finish"/>'
        + _flow("begin", "prep")
        + _flow("prep", "adhoc")
        + _flow("adhoc", "check")
        + _flow("check", "after")
        + _flow("after", "finish")
        + extra
        + "</bpmn:process>"
    )


def _expect(condition: str) -> str:
    """A script that fails unless ``condition`` holds for the process data."""
    return f"assert {condition}, dict(globals())"


class _Run:
    def __init__(
        self, session: Session, source: str, *, called: str | None = None, **start: Any
    ) -> None:
        self.session = session
        session.add(M8flowTenantModel(id="adhoc", name="Ad hoc", slug="adhoc"))
        self.user = UserModel(
            username="worker",
            email="worker@example.com",
            service="http://localhost/realms/adhoc",
            service_id="worker",
            display_name="Worker",
            created_at=datetime.now(UTC),
            updated_at=datetime.now(UTC),
        )
        session.add(self.user)
        session.flush()
        ensure_v1_role(
            session, tenant_id="adhoc", role_name=ROLE_ADMIN, user_ids=[self.user.id]
        )
        definition = api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                tenant_id="adhoc",
                bpmn_identifier="adhoc",
                user_id=self.user.id,
                source_bpmn_xml=source,
            ),
        )
        if called is not None:
            start["call_activity_resolver"] = lambda _context: CallActivityDefinition(
                process_id="called", bpmn_xml=called
            )
        self.instance_id = api.execute_command(
            session,
            api.InitializeProcessInstanceFromDefinitionCommand(
                tenant_id="adhoc",
                bpmn_process_definition_id=definition.id,
                process_initiator_id=self.user.id,
                **start,
            ),
        ).id

    def _pending(self) -> list[WorkItemModel]:
        items = api.execute_query(
            self.session,
            api.GetPendingTasksQuery(tenant_id="adhoc", user_id=self.user.id),
        )
        return sorted(items, key=lambda item: item.id)

    def offered(self) -> list[str]:
        return sorted(item.task_name.split(" ")[0] for item in self._pending())

    def complete(self, name: str, data: dict[str, Any] | None = None) -> None:
        item = next(
            item for item in self._pending() if item.task_name.split(" ")[0] == name
        )
        ids: dict[str, Any] = {
            "tenant_id": "adhoc",
            "work_item_id": item.id,
            "user_id": self.user.id,
        }
        api.execute_command(self.session, api.ClaimTaskCommand(**ids))
        api.execute_command(
            self.session, api.CompleteTaskCommand(**ids, task_data=data or {})
        )

    def status(self) -> str:
        return str(
            api.execute_query(
                self.session,
                api.GetProcessInstanceQuery(
                    tenant_id="adhoc", process_instance_id=self.instance_id
                ),
            ).status
        )

    def outcomes(self) -> dict[str, str]:
        return {
            item.task_name: item.task_status
            for item in self.session.scalars(select(WorkItemModel))
        }


@pytest.mark.parametrize(
    "order",
    [
        [CHECK, DOCS],
        [DOCS, CHECK],
        [NOTES, CHECK, DOCS],
        [DOCS, NOTES, CHECK],
    ],
)
def test_sample_offers_all_tasks_and_ends_on_its_condition(
    session: Session, order: list[tuple[str, dict[str, Any]]]
) -> None:
    run = _Run(session, SAMPLE)
    left = ["Adhoc_bg", "Adhoc_docs", "Adhoc_notes"]
    assert run.offered() == left

    for name, data in order:
        assert run.offered() == left
        run.complete(name, data)
        left.remove(name)

    assert run.offered() == ["Task_done"]
    notes = "COMPLETED" if NOTES in order else "CANCELLED"
    assert run.outcomes()["Adhoc_notes"] == notes
    run.complete("Task_done")
    assert run.status() == "complete"


def test_condition_is_checked_after_each_task_not_at_the_end_of_a_path(
    session: Session,
) -> None:
    body = _user("first") + _user("next") + _user("other") + _flow("first", "next")
    run = _Run(session, _process(_ad_hoc(body, "done == 1")))
    assert run.offered() == ["first", "other"]

    run.complete("first", {"done": 1})

    assert run.offered() == ["after"]
    assert run.outcomes() == {
        "first": "COMPLETED",
        "other": "CANCELLED",
        "after": "READY",
    }


def test_condition_that_holds_from_the_start_ends_after_one_task(
    session: Session,
) -> None:
    run = _Run(session, _process(_ad_hoc(_user("a") + _user("b"), "done == 0")))
    assert run.offered() == ["a", "b"]
    run.complete("b")
    assert run.offered() == ["after"]


@pytest.mark.parametrize("condition", [None, " ", "done &gt; 5"])
def test_subprocess_ends_when_every_task_is_done(
    session: Session, condition: str | None
) -> None:
    run = _Run(session, _process(_ad_hoc(_user("a") + _user("b"), condition)))
    run.complete("a", {"done": 1})
    assert run.offered() == ["b"]
    run.complete("b", {"done": 2})
    assert run.offered() == ["after"]


@pytest.mark.parametrize("value", ["false", "0"])
def test_remaining_tasks_stay_open_when_they_are_not_cancelled(
    session: Session, value: str
) -> None:
    source = SAMPLE.replace(
        'cancelRemainingInstances="true"', f'cancelRemainingInstances="{value}"'
    )
    run = _Run(session, source)
    run.complete(*CHECK)
    run.complete(*DOCS)
    assert run.offered() == ["Adhoc_notes"]
    run.complete(*NOTES)
    assert run.offered() == ["Task_done"]


def test_unset_variable_in_the_condition_means_not_yet(session: Session) -> None:
    ad_hoc = _ad_hoc(_user("a") + _user("b") + _user("c"), "x and y")
    run = _Run(session, _process(ad_hoc))
    run.complete("b", {"y": True})
    assert run.offered() == ["a", "c"]
    run.complete("a", {"x": True})
    assert run.offered() == ["after"]


def test_condition_may_span_lines_and_read_the_business_key(session: Session) -> None:
    condition = "\n  business_key == 'K-1'\n    and done == 1\n"
    run = _Run(
        session,
        _process(_ad_hoc(_user("a") + _user("b"), condition)),
        business_key="K-1",
    )
    run.complete("a", {"done": 1})
    assert run.offered() == ["after"]


def test_condition_that_fails_is_not_met_and_loses_no_submission(
    session: Session, caplog: pytest.LogCaptureFixture
) -> None:
    source = _process(
        _ad_hoc(_user("a") + _user("b") + _user("c"), "amount &gt; 1"),
        prep="amount = None",
        check=_expect("(amount, note) == (5, 'kept')"),
    )
    run = _Run(session, source)
    run.complete("a", {"note": "kept"})
    assert run.status() == "user_input_required"
    assert run.offered() == ["b", "c"]
    assert "'adhoc'" in caplog.text
    assert "TypeError" in caplog.text
    run.complete("b", {"amount": 5})
    assert run.offered() == ["after"]


def test_subprocess_ends_if_the_condition_fails_after_its_last_step(
    session: Session,
) -> None:
    body = _user("gate") + _script("s", "late = 1") + _flow("gate", "s")
    run = _Run(session, _process(_ad_hoc(body, "late &gt; 'x'")))
    run.complete("gate")
    assert run.offered() == ["after"]


def test_scripts_run_once_and_see_each_others_values(session: Session) -> None:
    run = _Run(
        session,
        _process(
            _ad_hoc(
                _script("s1", "done = done + 1; log = log + ['x']")
                + _script("s2", "done = done + 1; log = log + ['x']"),
                "done == 2",
            ),
            prep="done = 0; log = []",
            check=_expect("done == 2 and log == ['x', 'x']"),
        ),
    )
    assert run.offered() == ["after"]


def test_script_can_meet_the_condition_and_cancel_an_open_task(
    session: Session,
) -> None:
    run = _Run(
        session, _process(_ad_hoc(_user("a") + _script("s", "done = 1"), "done == 1"))
    )
    assert run.offered() == ["after"]


def test_deleted_variable_does_not_come_back(session: Session) -> None:
    body = _user("gate") + _script("drop", "del tmp") + _flow("gate", "drop")
    nested = (
        '<bpmn:subProcess id="slow"><bpmn:startEvent id="ns"/>'
        + _user("inner")
        + '<bpmn:endEvent id="ne"/>'
        + _flow("ns", "inner")
        + _flow("inner", "ne")
        + "</bpmn:subProcess>"
    )
    run = _Run(
        session,
        _process(
            _ad_hoc(body + _user("a") + nested),
            prep="tmp = 1; kept = 2",
            check=_expect("'tmp' not in globals() and (kept, new) == (2, 3)"),
        ),
    )
    run.complete("gate")
    run.complete("a", {"new": 3})
    run.complete("inner")
    assert run.offered() == ["after"]


def test_declared_outputs_remove_nothing(session: Session) -> None:
    """A step that returns only its declared outputs did not delete the rest."""
    step = (
        '<bpmn:userTask id="a"><bpmn:ioSpecification><bpmn:dataOutput id="out"/>'
        "</bpmn:ioSpecification></bpmn:userTask>"
    )
    source = _process(
        _ad_hoc(step), prep="kept = 2", check=_expect("(kept, out) == (2, 1)")
    )
    run = _Run(session, source)
    run.complete("a", {"out": 1})
    assert run.offered() == ["after"]


def test_value_removed_from_a_list_does_not_come_back(session: Session) -> None:
    clear = _user("clear") + _script("empty", "items = []") + _flow("clear", "empty")
    run = _Run(
        session,
        _process(
            _ad_hoc(_user("a") + clear),
            prep="items = [1, 2]",
            check=_expect("items == []"),
        ),
    )
    run.complete("a")
    run.complete("clear")
    assert run.offered() == ["after"]


_NESTED = {
    "subprocess": '<bpmn:subProcess id="slow"><bpmn:startEvent id="ns"/>'
    + _user("inner")
    + '<bpmn:endEvent id="ne"/>'
    + _flow("ns", "inner")
    + _flow("inner", "ne")
    + "</bpmn:subProcess>",
    "ad-hoc": _ad_hoc(_user("inner"), name="slow"),
    "call": '<bpmn:callActivity id="slow" calledElement="called"/>',
    "loop": _user(
        "inner",
        "<bpmn:multiInstanceLoopCharacteristics><bpmn:loopCardinality>1"
        "</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>",
    ),
}
_CALLED = _DEFINITIONS.format(
    process='<bpmn:process id="called" isExecutable="true">'
    '<bpmn:startEvent id="cs"/>'
    + _user("inner")
    + '<bpmn:endEvent id="ce"/>'
    + _flow("cs", "inner")
    + _flow("inner", "ce")
    + "</bpmn:process>"
)


@pytest.mark.parametrize("kind", list(_NESTED))
def test_longer_activity_does_not_bring_back_old_values(
    session: Session, kind: str
) -> None:
    """``slow`` starts with done == 0 and ends after a script set it to 1."""
    other = _user("gate") + _script("set", "done = 1") + _flow("gate", "set")
    run = _Run(
        session,
        _process(
            _ad_hoc(_NESTED[kind] + other, "done == 1 and seen"),
            prep="done = 0; seen = False",
            check=_expect("done == 1 and seen"),
        ),
        called=_CALLED if kind == "call" else None,
    )
    assert run.offered() == ["gate", "inner"]
    run.complete("gate")
    assert run.offered() == ["inner"]
    run.complete("inner", {"seen": True})
    assert run.offered() == ["after"]


@pytest.mark.parametrize("kind", ["subprocess", "ad-hoc", "call", "loop"])
def test_open_nested_work_is_cancelled(session: Session, kind: str) -> None:
    run = _Run(
        session,
        _process(_ad_hoc(_NESTED[kind] + _user("a"), "done == 1")),
        called=_CALLED if kind == "call" else None,
    )
    run.complete("a", {"done": 1})
    assert run.offered() == ["after"]
    assert Counter(run.outcomes().values())["CANCELLED"] == 1
    run.complete("after")
    assert run.status() == "complete"


def test_loop_with_its_own_completion_condition_is_offered_once(
    session: Session,
) -> None:
    loop = (
        "<bpmn:multiInstanceLoopCharacteristics><bpmn:loopCardinality>3"
        "</bpmn:loopCardinality><bpmn:completionCondition>"
        "nrOfCompletedInstances &gt;= 2</bpmn:completionCondition>"
        "</bpmn:multiInstanceLoopCharacteristics>"
    )
    run = _Run(session, _process(_ad_hoc(_user("vote", loop) + _user("a"))))
    assert run.offered() == ["a", "vote", "vote", "vote"]
    run.complete("vote")
    run.complete("vote")
    assert run.offered() == ["a"]
    run.complete("a")
    assert run.offered() == ["after"]


def test_gateways_and_joins_inside(session: Session) -> None:
    gateways = (
        '<bpmn:parallelGateway id="split"/><bpmn:parallelGateway id="join"/>'
        + _user("l")
        + _user("r")
        + _user("joined")
        + _flow("split", "l")
        + _flow("split", "r")
        + _flow("l", "join")
        + _flow("r", "join")
        + _flow("join", "joined")
    )
    run = _Run(
        session,
        _process(
            _ad_hoc(gateways + _user("a")),
            check=_expect("(done, left) == (3, 1)"),
        ),
    )
    assert run.offered() == ["a", "l", "r"]
    run.complete("l", {"left": 1})
    run.complete("a", {"done": 2})
    run.complete("r")
    assert run.offered() == ["joined"]
    run.complete("joined", {"done": 3})
    assert run.offered() == ["after"]


def test_error_boundary_on_an_inner_task_and_on_the_subprocess(
    session: Session,
) -> None:
    def boundary(name: str, host: str) -> str:
        return (
            f'<bpmn:boundaryEvent id="{name}" attachedToRef="{host}">'
            '<bpmn:errorEventDefinition errorRef="Err"/></bpmn:boundaryEvent>'
        )

    inner = (
        _user("go")
        + _script("fails", "raise BpmnError('BAD')")
        + _flow("go", "fails")
        + boundary("caught", "fails")
        + _user("repair")
        + _flow("caught", "repair")
        + _user("stop")
        + _script("fatal", "raise BpmnError('BAD')")
        + _flow("stop", "fatal")
    )
    run = _Run(
        session,
        _process(
            _ad_hoc(inner),
            extra=boundary("outer", "adhoc")
            + _user("handle")
            + _flow("outer", "handle")
            + _flow("handle", "finish"),
        ),
    )
    run.complete("go")
    assert run.offered() == ["repair", "stop"]
    run.complete("stop")
    assert run.offered() == ["handle"]
    run.complete("handle")
    assert run.status() == "complete"


def test_each_visit_offers_the_tasks_again(session: Session) -> None:
    gateway = (
        '<bpmn:exclusiveGateway id="again" default="f_again_leave"/>'
        + _user("leave")
        + '<bpmn:endEvent id="finish"/>'
        + _flow("again", "leave")
        + _flow("leave", "finish")
        + '<bpmn:sequenceFlow id="back" sourceRef="again" targetRef="prep">'
        "<bpmn:conditionExpression>rounds &lt; 2</bpmn:conditionExpression>"
        "</bpmn:sequenceFlow>"
    )
    source = _DEFINITIONS.format(
        process='<bpmn:process id="main" isExecutable="true">'
        '<bpmn:startEvent id="begin"/>'
        + _script("prep", "ok = False\nrounds = globals().get('rounds', 0) + 1")
        + _ad_hoc(_user("a") + _user("b"), "ok")
        + gateway
        + _flow("begin", "prep")
        + _flow("prep", "adhoc")
        + _flow("adhoc", "again")
        + "</bpmn:process>"
    )
    run = _Run(session, source)
    for _ in range(2):
        assert run.offered() == ["a", "b"]
        run.complete("a")
        assert run.offered() == ["b"]
        run.complete("b", {"ok": True})
    assert run.offered() == ["leave"]


def test_runs_inside_a_called_process(session: Session) -> None:
    called = SAMPLE.replace("bpmn2_row54_adhoc_subprocess", "called")
    parent = _process('<bpmn:callActivity id="adhoc" calledElement="called"/>')
    run = _Run(session, parent, called=called)
    assert run.offered() == ["Adhoc_bg", "Adhoc_docs", "Adhoc_notes"]
    run.complete(*CHECK)
    run.complete(*DOCS)
    assert run.offered() == ["Task_done"]


_LOOP = (
    "<bpmn:multiInstanceLoopCharacteristics{attrs}><bpmn:loopCardinality>2"
    "</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>"
)


@pytest.mark.parametrize("sequential", [True, False])
def test_loop_over_the_subprocess(session: Session, sequential: bool) -> None:
    loop = _LOOP.format(attrs=' isSequential="true"' if sequential else "")
    body = _user("a") + _user("b") + loop
    run = _Run(session, _process(_ad_hoc(body, "ok"), prep="ok = False"))
    assert run.offered() == (["a", "b"] if sequential else ["a", "a", "b", "b"])
    run.complete("a", {"ok": True})
    assert run.offered() == ["a", "b"]
    run.complete("a", {"ok": True})
    assert run.offered() == ["after"]


def test_data_object_written_inside_meets_the_condition(session: Session) -> None:
    writes = (
        '<bpmn:dataObject id="obj"/>'
        '<bpmn:dataObjectReference id="ref" dataObjectRef="obj"/>'
        '<bpmn:scriptTask id="w"><bpmn:dataOutputAssociation id="out">'
        "<bpmn:targetRef>ref</bpmn:targetRef></bpmn:dataOutputAssociation>"
        "<bpmn:script>obj = 1</bpmn:script></bpmn:scriptTask>"
    )
    run = _Run(session, _process(_ad_hoc(writes + _user("a"), "obj == 1")))
    assert run.offered() == ["after"]


_TIMER = (
    "<bpmn:timerEventDefinition><bpmn:timeDate>'{year}-01-01T00:00:00+00:00'"
    "</bpmn:timeDate></bpmn:timerEventDefinition>"
)


def _wait(year: int) -> str:
    return (
        '<bpmn:intermediateCatchEvent id="wait">'
        + _TIMER.format(year=year)
        + "</bpmn:intermediateCatchEvent>"
        + _script("late", "done = 1")
        + _flow("wait", "late")
    )


def test_timer_inside_counts_when_it_fires(session: Session) -> None:
    run = _Run(session, _process(_ad_hoc(_wait(2000) + _user("a"), "done == 1")))
    api.run_due_scheduler_jobs(session, tenant_id="adhoc")
    assert run.offered() == ["after"]


def test_open_timers_are_dropped_when_the_subprocess_ends(session: Session) -> None:
    boundary = (
        '<bpmn:boundaryEvent id="deadline" attachedToRef="adhoc">'
        + _TIMER.format(year=2099)
        + "</bpmn:boundaryEvent>"
        + _user("escalate")
        + _flow("deadline", "escalate")
    )
    ad_hoc = _ad_hoc(_wait(2099) + _user("a"), "done == 2")
    run = _Run(session, _process(ad_hoc, extra=boundary))
    jobs = select(SchedulerJobModel)
    assert session.scalars(jobs).all()
    run.complete("a", {"done": 2})
    assert run.offered() == ["after"]
    assert not session.scalars(jobs).all()


def test_deadline_on_the_subprocess_cancels_its_tasks(session: Session) -> None:
    boundary = (
        '<bpmn:boundaryEvent id="deadline" attachedToRef="adhoc">'
        + _TIMER.format(year=2000)
        + "</bpmn:boundaryEvent>"
        + _user("escalate")
        + _flow("deadline", "escalate")
    )
    run = _Run(session, _process(_ad_hoc(_user("a") + _user("b")), extra=boundary))
    api.run_due_scheduler_jobs(session, tenant_id="adhoc")
    assert run.offered() == ["escalate"]


def test_suspended_instance_keeps_its_offers_after_resume(session: Session) -> None:
    run = _Run(session, SAMPLE)
    run.complete(*CHECK)
    ids: dict[str, Any] = {
        "tenant_id": "adhoc",
        "process_instance_id": run.instance_id,
        "user_id": run.user.id,
    }
    api.execute_command(session, api.SuspendProcessInstanceCommand(**ids))
    api.execute_command(session, api.ResumeProcessInstanceCommand(**ids))
    run.complete(*DOCS)
    assert run.offered() == ["Task_done"]


@pytest.mark.parametrize(
    ("body", "condition", "attrs", "message"),
    [
        (_user("a"), None, 'ordering="Sequential"', "ordering='Sequential'"),
        ("", None, "", "no activity"),
        ('<bpmn:startEvent id="s"/>' + _user("a"), None, "", "start or end events"),
        ('<bpmn:endEvent id="e"/>' + _user("a"), None, "", "start or end events"),
        (_user("a"), "done ==", "", "completionCondition"),
        pytest.param(
            _user("a"), "-" * 200_000 + "1", "", "completionCondition", id="nested"
        ),
        (
            _user("a") + _user("b") + _flow("a", "b") + _flow("b", "a"),
            None,
            "",
            "can never start: 'a', 'b'",
        ),
        (
            _user("c") + _user("a") + _flow("a", "a"),
            None,
            "",
            "can never start: 'a'",
        ),
        (
            _user("a")
            + '<bpmn:subProcess id="h" triggeredByEvent=" 1 ">'
            + '<bpmn:startEvent id="s"/></bpmn:subProcess>',
            None,
            "",
            "event subprocess",
        ),
        (
            _user("a") + '<bpmn:scriptTask id="undo" isForCompensation="1"/>',
            None,
            "",
            "compensation handler",
        ),
    ],
)
def test_unsupported_forms_are_refused_by_name(
    session: Session, body: str, condition: str | None, attrs: str, message: str
) -> None:
    source = _process(_ad_hoc(body, condition, attrs=attrs))
    for refuse in (api.validate_ad_hoc_bpmn, lambda xml: _Run(session, xml)):
        with pytest.raises(api.ValidationError, match="'adhoc'") as error:
            refuse(source)
        assert message in str(error.value)


def test_condition_too_deep_for_python_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The depth Python can read depends on its version and the stack size.
    def too_deep(*args: object, **kwargs: object) -> None:
        raise RecursionError

    monkeypatch.setattr(
        "m8flow_core.services.ad_hoc_runtime.ast", SimpleNamespace(parse=too_deep)
    )
    with pytest.raises(api.ValidationError, match="invalid completionCondition"):
        api.validate_ad_hoc_bpmn(_process(_ad_hoc(_user("a"), "a.b")))


def test_validator_accepts_supported_models_and_refuses_broken_xml() -> None:
    api.validate_ad_hoc_bpmn(SAMPLE)
    api.validate_ad_hoc_bpmn(SAMPLE.encode("utf-8"))
    with pytest.raises(api.ValidationError):
        api.validate_ad_hoc_bpmn("<broken")


def test_spec_stored_by_an_earlier_release_is_connected() -> None:
    """Spiff kept a loop with a completion condition aside, without a start."""
    parser = _RuntimeSpiffBpmnParser()
    parser.add_bpmn_str(_process(_ad_hoc(_user("vote") + _user("a"))).encode())
    parser.get_spec("main")
    registry = _WORKFLOW_SERIALIZER.registry
    stored = registry.convert(parser.get_subprocess_specs("main")["adhoc"])
    stored["task_specs"]["Start"]["outputs"] = ["a"]
    stored["task_specs"]["vote"]["inputs"] = []
    stored["conditional_paths"] = ["vote"]

    restored = registry.restore(stored)

    assert sorted(spec.name for spec in restored.start.outputs) == ["a", "vote"]


def _optional(ad_hoc: str, go: bool) -> str:
    """The ad-hoc subprocess on a branch that is taken only if ``go``."""
    return _DEFINITIONS.format(
        process='<bpmn:process id="main" isExecutable="true">'
        '<bpmn:startEvent id="begin"/>'
        + _user("first")
        + '<bpmn:exclusiveGateway id="g" default="f_g_after"/>'
        + ad_hoc
        + _user("after")
        + '<bpmn:endEvent id="finish"/>'
        + _flow("begin", "first")
        + _flow("first", "g")
        + '<bpmn:sequenceFlow id="go" sourceRef="g" targetRef="adhoc">'
        f"<bpmn:conditionExpression>{go}</bpmn:conditionExpression>"
        "</bpmn:sequenceFlow>"
        + _flow("g", "after")
        + _flow("adhoc", "after")
        + _flow("after", "finish")
        + "</bpmn:process>"
    )


_UNSUPPORTED = {
    "sequential": _ad_hoc(_user("a"), attrs='ordering="Sequential"'),
    "condition": _ad_hoc(_user("a"), "done =="),
}


@pytest.mark.parametrize("kind", list(_UNSUPPORTED))
def test_stored_model_with_an_unsupported_form_fails_only_when_reached(
    session: Session, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    with monkeypatch.context() as earlier_release:
        earlier_release.setattr(
            process_definitions, "validate_ad_hoc_bpmn", lambda _source: None
        )
        run = _Run(session, _optional(_UNSUPPORTED[kind], go=False))
    run.complete("first")
    assert run.offered() == ["after"]


def test_reaching_an_unsupported_form_keeps_the_submission(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        process_definitions, "validate_ad_hoc_bpmn", lambda _source: None
    )
    run = _Run(session, _optional(_UNSUPPORTED["sequential"], go=True))
    with pytest.raises(Exception, match="'adhoc' must offer"):
        run.complete("first")
    assert run.status() == "error"
    assert run.outcomes() == {"first": "COMPLETED"}


def test_stored_source_can_be_imported_again_under_another_version(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _optional(_UNSUPPORTED["sequential"], go=False)
    with monkeypatch.context() as earlier_release:
        earlier_release.setattr(
            process_definitions, "validate_ad_hoc_bpmn", lambda _source: None
        )
        run = _Run(session, source)
    ids: dict[str, Any] = {
        "tenant_id": "adhoc",
        "bpmn_identifier": "adhoc",
        "user_id": run.user.id,
    }
    api.execute_command(
        session,
        api.ImportBpmnProcessDefinitionCommand(
            **ids, source_bpmn_xml=source, process_xml_digest="release-1"
        ),
    )
    with pytest.raises(api.ValidationError, match="'adhoc' must offer"):
        api.execute_command(
            session,
            api.ImportBpmnProcessDefinitionCommand(
                **ids, source_bpmn_xml=source.replace("after", "later")
            ),
        )


def _as_earlier_release(monkeypatch: pytest.MonkeyPatch) -> None:
    """Store states like Spiff's own converter, which lost both settings."""
    converters = _WORKFLOW_SERIALIZER.registry.convert_to_dict
    convert = converters["AdHocSubprocessSpec"]

    def to_dict(spec: Any) -> dict[str, Any]:
        stored = convert(spec)
        stored.pop("problem", None)
        return {**stored, "cancel_remaining": True}

    monkeypatch.setitem(converters, "AdHocSubprocessSpec", to_dict)


@pytest.mark.parametrize("attrs", ["", 'cancelRemainingInstances="false"'])
def test_instance_started_by_an_earlier_release_keeps_the_modeled_setting(
    session: Session, monkeypatch: pytest.MonkeyPatch, attrs: str
) -> None:
    source = _optional(
        _ad_hoc(_user("a") + _user("b"), "done == 1", attrs=attrs), go=True
    )
    with monkeypatch.context() as earlier_release:
        _as_earlier_release(earlier_release)
        run = _Run(session, source)
    run.complete("first")
    run.complete("a", {"done": 1})
    assert run.offered() == (["b"] if attrs else ["after"])


def test_sequential_instance_started_by_an_earlier_release_is_refused(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    with monkeypatch.context() as earlier_release:
        _as_earlier_release(earlier_release)
        earlier_release.setattr(
            process_definitions, "validate_ad_hoc_bpmn", lambda _source: None
        )
        run = _Run(session, _optional(_UNSUPPORTED["sequential"], go=True))
    with pytest.raises(Exception, match="'adhoc' must offer"):
        run.complete("first")
    assert run.status() == "error"


def test_called_process_of_an_earlier_release_is_refused_when_reached(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its source is not stored with the instance, so its settings are unknown."""
    called = _CALLED.replace('<bpmn:userTask id="inner"></bpmn:userTask>', "{}")
    with monkeypatch.context() as earlier_release:
        _as_earlier_release(earlier_release)
        run = _Run(
            session,
            _optional('<bpmn:callActivity id="adhoc" calledElement="called"/>', True),
            called=called.format(_ad_hoc(_user("a"), name="inner")),
        )
    with pytest.raises(Exception, match="'inner' was stored by an earlier release"):
        run.complete("first")
    assert run.status() == "error"
