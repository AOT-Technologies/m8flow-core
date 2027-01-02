#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Compensation coordinator, serialized with the owning workflow.

The snapshot is the recovery image; journal tables are its queryable projection.
Both are written in the caller's transaction. No callback commits a transaction.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from copy import deepcopy
from typing import Any, cast
from uuid import NAMESPACE_URL, UUID, uuid5

from SpiffWorkflow.bpmn.serializer.helpers.encoder import create_encoder
from SpiffWorkflow.bpmn.specs.defaults import BoundaryEvent
from SpiffWorkflow.bpmn.specs.event_definitions.simple import CancelEventDefinition
from SpiffWorkflow.bpmn.specs.mixins.subworkflow_task import CallActivity
from SpiffWorkflow.bpmn.util import BpmnEvent
from SpiffWorkflow.bpmn.workflow import BpmnWorkflow
from SpiffWorkflow.util.task import TaskFilter, TaskState

from m8flow_core.errors import (
    CompensationExecutionError,
    InvalidStateError,
    NotFoundError,
    ServiceTaskExecutionError,
)
from m8flow_core.models.process_instance_event import TaskEventType
from m8flow_core.services.data_stores import (
    bind_data_store_specs,
    refresh_data_store_task,
)
from m8flow_core.services.error_escalation_runtime import clear_own_error_details
from m8flow_core.services.manual_task_retries import MANUAL_RETRY_CHECKPOINT_KEY


def coordinator(workflow: Any) -> CompensationCoordinator | None:
    return getattr(workflow, "_m8f_compensation", None)


def execution_workflows(workflow: Any) -> list[Any]:
    comp = coordinator(workflow)
    return [workflow, *comp.handlers.values()] if comp else [workflow]


def runtime_tasks(workflow: Any, **kwargs: Any) -> list[Any]:
    task_filter = TaskFilter(**kwargs)
    tasks: dict[UUID, Any] = {}
    include_finished_states = bool(task_filter.state & TaskState.FINISHED_MASK)
    for tree in execution_workflows(workflow):
        if not include_finished_states:
            for task in tree.get_tasks(**kwargs):
                tasks.setdefault(task.id, task)
            continue
        for scope in [tree, *tree.subprocesses.values()]:
            pending = [scope.task_tree]
            while pending:
                task = pending.pop()
                if task.id in tasks:
                    continue
                tasks[task.id] = task
                # Match Spiff's depth-first iterator order for callers that
                # select the first matching task.
                pending.extend(reversed(task.children))
    return [task for task in tasks.values() if task_filter.matches(task)]


def runtime_task(workflow: Any, task_id: UUID) -> Any:
    for tree in execution_workflows(workflow):
        for scope in [tree, *tree.subprocesses.values()]:
            task = scope.tasks.get(task_id)
            if task is not None:
                return task
    raise NotFoundError(f"Runtime task {task_id} was not found")


def runtime_completed(workflow: Any) -> bool:
    comp = coordinator(workflow)
    return workflow.completed and (not comp or not comp.pending)


def _in_called_process(workflow: Any) -> bool:
    """Whether ``workflow`` runs for a call activity, at any depth."""
    while (parent := workflow.parent_workflow) is not None:
        if isinstance(parent.tasks[workflow.parent_task_id].task_spec, CallActivity):
            return True
        workflow = parent
    return False


def connector_compensation_metadata(task: Any) -> dict[str, Any]:
    """Give each connector occurrence its own retry-stable deduplication key.

    A structural path also remains stable if creating a handler is rolled back;
    random task UUIDs in a newly created handler would not have that property.
    """
    context = getattr(task.workflow.top_workflow, "_m8f_compensation_context", None)
    if context is None:
        return {}
    path = []
    current = task
    while current is not None:
        path.append(current.task_spec.name)
        parent = current.parent
        if parent is None and current.workflow.parent_task_id is not None:
            parent = current.workflow.top_workflow.get_task_from_id(
                current.workflow.parent_task_id
            )
        current = parent
    context = dict(context)
    context["idempotency_key"] = str(
        uuid5(UUID(context["idempotency_key"]), "/".join(path))
    )
    return {"compensation": context}


class CompensationCoordinator:
    def __init__(
        self, workflow: Any, serializer: Any, state: dict[str, Any] | None = None
    ) -> None:
        self.workflow = workflow
        self.serializer = serializer
        if state is not None and state.get("version") != 1:
            raise InvalidStateError("Unsupported compensation snapshot version")
        self._encoder = create_encoder(serializer.registry)
        self.state = state or {
            "version": 1,
            "bindings": {},
            "templates": {},
            "scopes": {},
            "records": {},
            "runs": {},
            "sequence": 0,
        }
        self.handlers: dict[str, Any] = {}
        self.events: list[tuple[str, str]] = []
        self._bound: set[int] = set()
        self.bind(workflow)

    @property
    def pending(self) -> bool:
        return any(
            run["status"] in {"running", "failed"}
            for run in self.state["runs"].values()
        )

    def bind(self, workflow: Any) -> None:
        workflow._m8f_compensation = self
        binding = getattr(self.workflow, "_m8f_data_store_binding", (None, None))
        workflow._m8f_data_store_binding = binding
        bind_data_store_specs(
            [workflow.spec, *workflow.subprocess_specs.values()], *binding
        )
        for spec in [workflow.spec, *workflow.subprocess_specs.values()]:
            for task_spec in spec.task_specs.values():
                if id(task_spec) not in self._bound:
                    task_spec.completed_event.connect(self.completed)
                    self._bound.add(id(task_spec))

    def scope(self, workflow: Any) -> dict[str, Any]:
        scope_id = str(workflow.parent_task_id or workflow.task_tree.id)
        scopes = self.state["scopes"]
        if scope_id not in scopes:
            parent = workflow.parent_workflow
            handler_context = getattr(workflow, "_m8f_compensation_context", {})
            scopes[scope_id] = {
                "scope_id": scope_id,
                "parent_scope_id": (
                    self.scope(parent)["scope_id"]
                    if parent
                    else handler_context.get("scope_id")
                ),
                "activity_id": workflow.spec.name,
                "completed": False,
                "data": {},
            }
        return cast(dict[str, Any], scopes[scope_id])

    def completed(self, workflow: Any, task: Any) -> None:
        scope = self.scope(workflow)
        data = self.encode_payload(task.data)
        scope["data"] = data
        activity_id = getattr(task.task_spec, "bpmn_id", None)
        binding = self.state["bindings"].get(activity_id)
        if binding and _in_called_process(workflow):
            # Bindings name activities of this definition; a called process may
            # use the same id for its own work.
            binding = None
        child = workflow.top_workflow.subprocesses.get(task.id)
        child_scope = self.scope(child) if child is not None else None
        if child_scope is not None:
            child_scope["completed"] = True
            child_scope["data"] = data
        implicit = child_scope and any(
            record["scope_id"] == child_scope["scope_id"]
            for record in self.state["records"].values()
        )
        if not binding and not implicit:
            return
        key = str(task.id)
        if key in self.state["records"]:
            return
        self.state["sequence"] += 1
        self.state["records"][key] = {
            "source_task_guid": key,
            "activity_id": activity_id,
            "scope_id": scope["scope_id"],
            "completion_sequence": self.state["sequence"],
            "handler_id": binding["handler_id"] if binding else None,
            "handler_kind": binding.get("handler_kind") if binding else None,
            "handler_task_guid": None,
            "run_id": None,
            "throw_task_guid": None,
            "status": "available",
            "attempts": 0,
            "failure_details": None,
            "data": data,
        }

    def encode_payload(self, data: dict[str, Any]) -> dict[str, Any]:
        # Use the same encoding as Spiff task data (e.g. for UTC datetimes).
        clean = self.serializer.registry.clean(data)
        return cast(dict[str, Any], json.loads(json.dumps(clean, cls=self._encoder)))

    def trigger(self, task: Any) -> dict[str, Any]:
        existing = self.state["runs"].get(str(task.id))
        if existing is not None:
            return cast(dict[str, Any], existing)
        scope = self.scope(task.workflow)
        scope["data"] = self.encode_payload(task.data)
        selected = self._eligible(scope["scope_id"], task.task_spec.activity_ref)
        return self._begin_run(
            str(task.id),
            scope["scope_id"],
            selected,
            task.task_spec.wait_for_completion,
        )

    def cancel_transaction(self, task: Any) -> None:
        transaction_workflow = task.workflow
        transaction = transaction_workflow.parent_workflow.tasks[
            transaction_workflow.parent_task_id
        ]
        scope = self.scope(transaction_workflow)
        if any(
            run.get("cancel_boundary_guid") and run["scope_id"] == scope["scope_id"]
            for run in self.state["runs"].values()
        ):
            return
        boundaries = [
            sibling
            for sibling in transaction.parent.children
            if isinstance(sibling.task_spec, BoundaryEvent)
        ]
        boundary = next(
            (
                sibling
                for sibling in boundaries
                if isinstance(sibling.task_spec.event_definition, CancelEventDefinition)
            ),
            None,
        )
        if boundary is None or boundary.state != TaskState.WAITING:
            raise InvalidStateError(
                "The Transaction Cancel Boundary Event is not waiting"
            )

        scope["data"] = self.encode_payload(task.data)
        active = transaction_workflow.get_tasks(
            state=TaskState.READY | TaskState.WAITING | TaskState.STARTED
        )
        selected = self._eligible(scope["scope_id"], None)
        stopped_scopes = {scope["scope_id"]}
        for token in active:
            child_scope = token.workflow.top_workflow.subprocesses.get(token.id)
            if child_scope is not None and not child_scope.completed:
                scope_id = self.scope(child_scope)["scope_id"]
                stopped_scopes.add(scope_id)
                selected.extend(self._eligible(scope_id, None))
        selected.sort(key=lambda record: record["completion_sequence"], reverse=True)
        pending_runs = [
            key
            for key, run in self.state["runs"].items()
            if run["scope_id"] in stopped_scopes and run["status"] == "running"
        ]
        run = self._begin_run(str(task.id), scope["scope_id"], selected, True)
        run.update(
            cancel_boundary_guid=str(boundary.id),
            pending_runs=pending_runs,
            status="running",
        )
        # Keep the Cancel End started so the subprocess cannot finish normally.
        # The attached boundary will interrupt it after the undo work succeeds.
        for token in active:
            if token is not task and token.has_state(TaskState.NOT_FINISHED_MASK):
                token.cancel()
        for sibling in boundaries:
            if sibling is not boundary and sibling.state == TaskState.WAITING:
                sibling.cancel()

    def cancel_instance(self, key: str) -> dict[str, Any]:
        """Stop the main flow and undo its completed work, newest first.

        Selects every uncompensated record of the root scope and of each
        subprocess that is still running, so work done inside an active
        subprocess is undone too. A compensation run that a BPMN throw already
        started finishes before this one completes. ``key`` names the run; it
        stands in for the throw task that a BPMN-triggered run has.
        """
        existing = self.state["runs"].get(key)
        if existing is not None:
            return cast(dict[str, Any], existing)
        workflow = self.workflow
        trees = [workflow] + [
            subprocess
            for subprocess in workflow.subprocesses.values()
            if not subprocess.completed
        ]
        selected: list[dict[str, Any]] = []
        for tree in trees:
            scope = self.scope(tree)
            # Handlers read their activity's data over that of the open tokens.
            data: dict[str, Any] = {}
            for token in tree.get_tasks(
                state=TaskState.READY | TaskState.WAITING | TaskState.STARTED
            ):
                if token.workflow is tree:
                    data.update(token.data)
            if data:
                scope["data"] = self.encode_payload(data)
            selected.extend(self._eligible(scope["scope_id"], None))
        selected.sort(key=lambda record: record["completion_sequence"], reverse=True)
        pending_runs = [
            run_key
            for run_key, run in self.state["runs"].items()
            if run["status"] == "running"
        ]
        run = self._begin_run(key, self.scope(workflow)["scope_id"], selected, False)
        run.update(cancel_instance=True, pending_runs=pending_runs)
        if pending_runs:
            run["status"] = "running"
        workflow.cancel()
        return run

    @property
    def cancel_run(self) -> dict[str, Any] | None:
        """The run ``cancel_instance`` started, while the instance is cancelled."""
        return next(
            (run for run in self.state["runs"].values() if run.get("cancel_instance")),
            None,
        )

    def _begin_run(
        self, key: str, scope_id: str, selected: list[dict[str, Any]], wait: bool
    ) -> dict[str, Any]:
        run: dict[str, Any] = {
            "run_id": str(uuid5(NAMESPACE_URL, "m8flow:compensation:" + key)),
            "throw_task_guid": key,
            "scope_id": scope_id,
            "wait_for_completion": wait,
            "status": "running" if selected else "completed",
            "records": [],
        }
        self.state["runs"][key] = run

        def reserve(record: dict[str, Any]) -> None:
            record.update(status="queued", run_id=run["run_id"], throw_task_guid=key)
            if not record["handler_id"]:
                for child in self._eligible(record["source_task_guid"], None):
                    reserve(child)
            run["records"].append(record["source_task_guid"])

        for record in selected:
            reserve(record)
        return run

    def _eligible(
        self, scope_id: str, activity_ref: str | None
    ) -> list[dict[str, Any]]:
        return sorted(
            (
                record
                for record in self.state["records"].values()
                if record["scope_id"] == scope_id
                and record["status"] == "available"
                and (activity_ref is None or record["activity_id"] == activity_ref)
            ),
            key=lambda record: record["completion_sequence"],
            reverse=True,
        )

    def _start(self, record: dict[str, Any]) -> None:
        template = self.state["templates"][record["handler_id"]]
        spec = self.serializer.from_dict(deepcopy(template["spec"]))
        sub_specs = {
            key: self.serializer.from_dict(deepcopy(value))
            for key, value in template["subprocess_specs"].items()
        }
        bind_data_store_specs(
            [spec, *sub_specs.values()],
            *getattr(self.workflow, "_m8f_data_store_binding", (None, None)),
        )
        handler = BpmnWorkflow(
            spec, sub_specs, script_engine=self.workflow.script_engine
        )
        self.bind(handler)
        scope = self.state["scopes"][record["scope_id"]]
        # Inline compensation uses the completed parent's immutable snapshot.
        # Missing kind preserves the data semantics of existing boundary handlers.
        if record.get("handler_kind") == "event_subprocess":
            snapshot = record["data"]
        elif self.state["runs"][record["throw_task_guid"]].get("cancel_instance"):
            # No single token holds the data of every branch, so each handler
            # gets what its own activity left, plus anything set elsewhere.
            snapshot = {**scope["data"], **record["data"]}
        else:
            snapshot = scope["data"]
        data = self.serializer.registry.restore(deepcopy(snapshot))
        handler.data.update(deepcopy(data))
        handler.task_tree.data.update(data)
        self.handlers[record["source_task_guid"]] = handler
        target = next(
            task
            for task in handler.get_tasks()
            if getattr(task.task_spec, "bpmn_id", None) == record["handler_id"]
        )
        record["handler_task_guid"] = str(target.id)
        record["status"] = "running"
        record["attempts"] += 1
        self._context(record, handler)
        self.events.append((TaskEventType.compensation_started.value, str(target.id)))

    def _context(self, record: dict[str, Any], handler: Any) -> None:
        handler._m8f_compensation_context = {
            "source_task_guid": record["source_task_guid"],
            "scope_id": record["scope_id"],
            "run_id": record["run_id"],
            "idempotency_key": str(
                uuid5(
                    NAMESPACE_URL,
                    f"m8flow:undo:{record['source_task_guid']}:{record['handler_id']}",
                )
            ),
        }

    def run(
        self,
        *,
        retry_limits: Mapping[str, int] | None = None,
        retry_limits_by_scope: Mapping[str, Mapping[str, int]] | None = None,
        checkpoint_factory: Callable[[Any], str] | None = None,
        catch_error: Callable[[Any, Exception], bool] | None = None,
        advance_events: Callable[[Any], bool] | None = None,
    ) -> None:
        """Advance all execution trees cooperatively, stopping at external waits.

        ``catch_error`` gets a failure of the main flow and returns True when an
        error catcher took it. A failed handler always stops its run instead.
        ``advance_events`` checks the main flow's event subprocesses once nothing
        else can run, and returns True when another round is needed.
        """
        if any(run["status"] == "failed" for run in self.state["runs"].values()):
            return
        while True:
            progressed = False
            for run in list(self.state["runs"].values()):
                if run["status"] != "running":
                    continue
                if any(
                    self.state["runs"][key]["status"] != "completed"
                    for key in run.get("pending_runs", ())
                ):
                    continue
                pending = [
                    self.state["records"][key]
                    for key in run["records"]
                    if self.state["records"][key]["status"] != "completed"
                ]
                if not pending:
                    run["status"] = "completed"
                    if boundary_guid := run.get("cancel_boundary_guid"):
                        boundary = runtime_task(self.workflow, UUID(boundary_guid))
                        event = BpmnEvent(boundary.task_spec.event_definition)
                        boundary.task_spec.catch(boundary, event)
                        boundary.task_spec._update(boundary)
                    elif run["wait_for_completion"]:
                        throw = runtime_task(
                            self.workflow, UUID(run["throw_task_guid"])
                        )
                        if throw.state == TaskState.STARTED:
                            throw.complete()
                    progressed = True
                    continue
                record = pending[0]
                if not record["handler_id"]:
                    record["status"] = "completed"
                    progressed = True
                    continue
                if record["status"] == "queued":
                    self._start(record)
                    progressed = True
                handler = self.handlers[record["source_task_guid"]]
                try:
                    progressed = (
                        self._step(
                            handler,
                            retry_limits=retry_limits,
                            checkpoint_factory=checkpoint_factory,
                        )
                        or progressed
                    )
                except Exception as exc:
                    failure = self._fail(record, exc)
                    if isinstance(exc, ServiceTaskExecutionError):
                        raise
                    raise failure from exc
                if handler.completed:
                    self.scope(handler)["completed"] = True
                    record["status"] = "completed"
                    self.events.append(
                        (
                            TaskEventType.compensation_completed.value,
                            record["handler_task_guid"],
                        )
                    )
                    progressed = True
            try:
                progressed = (
                    self._step(
                        self.workflow,
                        retry_limits=retry_limits,
                        retry_limits_by_scope=retry_limits_by_scope,
                        checkpoint_factory=checkpoint_factory,
                    )
                    or progressed
                )
            except Exception as exc:
                if catch_error is None or not catch_error(self.workflow, exc):
                    raise
                progressed = True
            if self.workflow.completed:
                self.scope(self.workflow)["completed"] = True
            if not progressed and not (
                advance_events is not None and advance_events(self.workflow)
            ):
                return

    def _fail(
        self, record: dict[str, Any], exc: Exception
    ) -> CompensationExecutionError:
        record["status"] = "failed"
        record["failure_details"] = str(exc)
        self.state["runs"][record["throw_task_guid"]]["status"] = "failed"
        self.events.append(
            (TaskEventType.compensation_failed.value, record["handler_task_guid"])
        )
        return CompensationExecutionError(
            f"Compensation handler {record['handler_id']!r} failed: {exc}"
        )

    def fail_task(self, task: Any, exc: Exception) -> CompensationExecutionError | None:
        """Fail the run whose handler owns ``task``; None outside a handler."""
        for key, handler in self.handlers.items():
            if task.workflow.top_workflow is handler:
                # ``complete`` marked the task completed before its script ran.
                task._set_state(TaskState.ERROR)
                return self._fail(self.state["records"][key], exc)
        return None

    @staticmethod
    def _step(
        workflow: Any,
        *,
        retry_limits: Mapping[str, int] | None = None,
        retry_limits_by_scope: Mapping[str, Mapping[str, int]] | None = None,
        checkpoint_factory: Callable[[Any], str] | None = None,
    ) -> bool:
        workflow.refresh_timers()
        tasks = workflow.get_tasks(state=TaskState.READY, manual=False)
        if not tasks:
            return False
        task = tasks[0]
        task.internal_data.pop(MANUAL_RETRY_CHECKPOINT_KEY, None)
        clear_own_error_details(task)
        bpmn_id = getattr(task.task_spec, "bpmn_id", None)
        # A called process brings its own limits, keyed by its scopes.
        retry_limits = (retry_limits_by_scope or {}).get(
            task.workflow.spec.name, retry_limits
        )
        checkpoint = (
            checkpoint_factory(task)
            if checkpoint_factory is not None
            and retry_limits
            and isinstance(bpmn_id, str)
            and retry_limits.get(bpmn_id, 0) > 0
            else None
        )
        try:
            task.run()
        except Exception:
            if checkpoint is not None:
                task.internal_data[MANUAL_RETRY_CHECKPOINT_KEY] = checkpoint
            raise
        return True

    def retry(self, unapplied: Callable[[Mapping[str, Any]], dict[str, Any]]) -> bool:
        """Restart failed handlers with the stored values each one lacks."""
        failed = [
            record
            for record in self.state["records"].values()
            if record["status"] == "failed"
        ]
        for record in failed:
            handler = self.handlers[record["source_task_guid"]]
            for task in handler.get_tasks(state=TaskState.ERROR):
                task.data.update(unapplied(task.data))
                refresh_data_store_task(task)
                task._set_state(TaskState.READY)
            record.update(
                status="running", failure_details=None, attempts=record["attempts"] + 1
            )
            self.state["runs"][record["throw_task_guid"]]["status"] = "running"
            self.events.append(
                (TaskEventType.compensation_started.value, record["handler_task_guid"])
            )
        return bool(failed)

    def snapshot(self) -> dict[str, Any]:
        return {
            **deepcopy(self.state),
            "handlers": {
                key: self.handler_snapshot(handler)
                for key, handler in self.handlers.items()
            },
        }

    def handler_snapshot(self, handler: Any) -> dict[str, Any]:
        return cast(dict[str, Any], json.loads(self.serializer.serialize_json(handler)))

    def restore_handlers(self, payload: dict[str, Any]) -> None:
        for key, value in payload.items():
            self.serializer.migrate(value)
            handler = self.serializer.from_dict(value)
            handler.script_engine = self.workflow.script_engine
            self.bind(handler)
            self.handlers[key] = handler
            self._context(self.state["records"][key], handler)
