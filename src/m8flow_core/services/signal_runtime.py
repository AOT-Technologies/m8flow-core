#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Instance-local Spiff adapters. No Spiff classes are patched globally."""

from __future__ import annotations

from copy import deepcopy
from typing import Any

from defusedxml import ElementTree
from lxml import etree
from SpiffWorkflow.bpmn.parser.BpmnParser import full_tag
from SpiffWorkflow.bpmn.parser.event_parsers import SIGNAL_EVENT_XPATH
from SpiffWorkflow.bpmn.specs.defaults import EndEvent
from SpiffWorkflow.bpmn.specs.event_definitions.multiple import MultipleEventDefinition
from SpiffWorkflow.bpmn.specs.mixins.events.intermediate_event import BoundaryEvent
from SpiffWorkflow.bpmn.util.event import BpmnEvent
from SpiffWorkflow.spiff.parser.event_parsers import (
    SpiffBoundaryEventParser,
    SpiffEndEventParser,
    SpiffEventDefinitionParser,
    SpiffIntermediateCatchEventParser,
    SpiffIntermediateThrowEventParser,
    SpiffStartEventParser,
)
from SpiffWorkflow.spiff.parser.process import SpiffBpmnParser
from SpiffWorkflow.spiff.serializer.event_definition import (
    ItemAwareEventDefinitionConverter,
)
from SpiffWorkflow.spiff.specs.event_definitions import SignalEventDefinition
from SpiffWorkflow.util.task import TaskState

from m8flow_core.errors import ValidationError


class RuntimeSignalDefinition(SignalEventDefinition):
    def throw(self, my_task: Any) -> None:
        publisher = getattr(
            my_task.workflow.top_workflow, "_m8f_signal_publisher", None
        )
        if publisher is None:
            super().throw(my_task)
            return

        payload = (
            my_task.workflow.script_engine.evaluate(my_task, self.expression)
            if self.expression is not None
            else None
        )
        publisher(my_task, payload)


class ResolvedSignalParserMixin(SpiffEventDefinitionParser):
    def parse_signal_event(self, node: Any) -> Any:
        reference = node.get("signalRef")
        if reference is None or ":" not in reference:
            return super().parse_signal_event(node)
        prefix, identifier = reference.split(":", 1)
        root = node.getroottree().getroot()
        if node.nsmap.get(prefix) != root.get("targetNamespace"):
            self.raise_validation_exception("Unresolved signal QName", node=node)
        node.set("signalRef", identifier)
        try:
            return super().parse_signal_event(node)
        finally:
            node.set("signalRef", reference)


class SignalStartParser(ResolvedSignalParserMixin, SpiffStartEventParser):
    pass


def resolve_signal_event_references(source: bytes) -> bytes:
    """Inline reusable, local signal definitions for Spiff's event parsers."""
    if b"signalEventDefinition" not in source or (
        b"eventDefinitionRef" not in source and b"parallelMultiple" not in source
    ):
        return source
    root = etree.fromstring(
        source,
        parser=etree.XMLParser(resolve_entities=False, no_network=True, load_dtd=False),
    )
    definitions = {node.get("id"): node for node in root if node.get("id")}
    changed = False
    for event_type in ("startEvent", "intermediateThrowEvent", "endEvent"):
        for event in root.iter(full_tag(event_type)):
            for ref in list(event.findall(full_tag("eventDefinitionRef"))):
                prefix, sep, identifier = (ref.text or "").strip().rpartition(":")
                definition = definitions.get(identifier)
                if definition is None or definition.tag != full_tag(
                    "signalEventDefinition"
                ):
                    continue
                if sep and ref.nsmap.get(prefix) != root.get("targetNamespace"):
                    raise ValidationError("Unresolved signal EventDefinition QName")
                inline = deepcopy(definition)
                inline.attrib.pop("id", None)
                signal_ref = inline.get("signalRef", "")
                if ":" in signal_ref:
                    signal_prefix, local = signal_ref.split(":", 1)
                    if definition.nsmap.get(signal_prefix) != root.get(
                        "targetNamespace"
                    ):
                        raise ValidationError("Unresolved signal QName")
                    inline.set("signalRef", local)
                event.replace(ref, inline)
                changed = True
            parallel = event.get("parallelMultiple", "")
            if (
                parallel.strip() in ("1", "true")
                and parallel != "true"
                and event.find(full_tag("signalEventDefinition")) is not None
            ):
                event.set("parallelMultiple", "true")
                changed = True
    return etree.tostring(root) if changed else source


def signal_start_members(event: Any) -> list[RuntimeSignalDefinition]:
    members = (
        event.event_definitions
        if isinstance(event, MultipleEventDefinition)
        else [event]
    )
    if all(isinstance(member, RuntimeSignalDefinition) for member in members):
        return list(members)
    return []


def _top_level_start_definitions(
    source: str | bytes, bpmn_process_id: str | None
) -> dict[str, frozenset[str]]:
    raw = source.encode() if isinstance(source, str) else source
    if b"signalEventDefinition" not in raw:
        return {}
    try:
        root = ElementTree.fromstring(resolve_signal_event_references(raw))
    except (ElementTree.ParseError, etree.XMLSyntaxError) as exc:
        raise ValidationError("BPMN source is not parseable") from exc
    processes = [
        process
        for process in root.findall(full_tag("process"))
        if process.get("isExecutable", "true").lower() == "true"
        and (bpmn_process_id is None or process.get("id") == bpmn_process_id)
    ]
    if len(processes) != 1:
        return {}
    return {
        start.get("id", ""): frozenset(
            node.tag
            for node in start
            if node.tag.endswith(("EventDefinition", "}eventDefinitionRef"))
        )
        for start in processes[0].findall(full_tag("startEvent"))
    }


def top_level_signal_start_ids(
    source: str | bytes, bpmn_process_id: str | None = None
) -> set[str]:
    return {
        start_id
        for start_id, tags in _top_level_start_definitions(
            source, bpmn_process_id
        ).items()
        if tags == {full_tag("signalEventDefinition")}
    }


def signal_start_requires_event(
    source: str | bytes, *, bpmn_process_id: str | None = None
) -> bool:
    """Whether a single executable process has a Signal Start and no None Start."""
    definitions = _top_level_start_definitions(source, bpmn_process_id).values()
    return all(definitions) and {full_tag("signalEventDefinition")} in definitions


class SignalCatchParser(ResolvedSignalParserMixin, SpiffIntermediateCatchEventParser):
    pass


class SignalThrowParser(ResolvedSignalParserMixin, SpiffIntermediateThrowEventParser):
    pass


class SignalBoundaryParser(ResolvedSignalParserMixin, SpiffBoundaryEventParser):
    pass


class SignalEndParser(ResolvedSignalParserMixin, SpiffEndEventParser):
    def create_task(self) -> Any:
        if self.node.xpath(SIGNAL_EVENT_XPATH, namespaces=self.nsmap):
            task = self._create_task(self.get_event_definition([SIGNAL_EVENT_XPATH]))
            task.connect(self.spec.end)
            return task
        return super().create_task()


def configure_signal_serializer(registry: Any) -> None:
    # Keep the historical wire typename, while restoring it into our adapter.
    ItemAwareEventDefinitionConverter(
        RuntimeSignalDefinition, registry, typename="SignalEventDefinition"
    )


def signal_parser_overrides() -> dict[str, tuple[type, type]]:
    parsers = {
        "startEvent": SignalStartParser,
        "intermediateCatchEvent": SignalCatchParser,
        "intermediateThrowEvent": SignalThrowParser,
        "boundaryEvent": SignalBoundaryParser,
    }
    return {
        full_tag("endEvent"): (SignalEndParser, EndEvent),
        **{
            full_tag(name): (
                parser,
                SpiffBpmnParser.OVERRIDE_PARSER_CLASSES[full_tag(name)][1],
            )
            for name, parser in parsers.items()
        },
    }


def adapt_signal_definitions(root_spec: Any, subprocess_specs: Any) -> None:
    for spec in [root_spec, *subprocess_specs.values()]:
        for task_spec in spec.task_specs.values():
            definition = getattr(task_spec, "event_definition", None)
            _adapt_definition(definition)


def _adapt_definition(definition: Any) -> None:
    if isinstance(definition, SignalEventDefinition):
        definition.__class__ = RuntimeSignalDefinition
    for child in getattr(definition, "event_definitions", []):
        _adapt_definition(child)


def scopes(workflow: Any) -> list[Any]:
    return [workflow, *workflow.get_active_subprocesses()]


def scope_key(scope: Any) -> str:
    return str(scope.parent_task_id) if scope.parent_task_id else "root"


def event_starts(
    workflow: Any, scope: Any, definition_type: type = SignalEventDefinition
) -> list[tuple[str, Any]]:
    result = []
    for name in scope.spec.start.trigger_specs:
        spec = workflow.subprocess_specs[name]
        for start in spec.bpmn_start_events:
            if isinstance(start.event_definition, definition_type):
                result.append((name, start))
    return result


def trigger_event_subprocess(
    workflow: Any, scope: Any, name: str, start_spec: Any, interrupting: bool
) -> Any:
    """Start event subprocess ``name`` in ``scope``; return its waiting start task."""
    child_id = scope.spec.start.trigger_wf(scope.task_tree, name)
    child = workflow.subprocesses[child_id]
    start = child.get_next_task(spec_name=start_spec.name, state=TaskState.WAITING)
    if start is None:
        return None
    if interrupting:
        # Cancel competing execution, preserving the newly created handler.
        for task in list(scope.tasks.values()):
            if task.id != child_id and task.state in (
                TaskState.READY,
                TaskState.WAITING,
                TaskState.STARTED,
            ):
                task.cancel()
        # Cancelling the main branch can remove its predicted end join.
        # The handler must then own a continuation to that scope's end.
        unfinished_end = scope.get_tasks(
            spec_name=scope.spec.end.name,
            state=TaskState.NOT_FINISHED_MASK,
        )
        if not unfinished_end:
            handler = workflow.get_task_from_id(child_id)
            handler.task_spec._predict(handler, mask=TaskState.NOT_FINISHED_MASK)
    return start


def rearm_boundary(task: Any) -> None:
    """Keep a non-interrupting boundary listening after it caught an event."""
    if isinstance(task.task_spec, BoundaryEvent) and not task.task_spec.cancel_activity:
        listener = task.parent._add_child(task.task_spec, TaskState.WAITING)
        listener.data.update(task.data)
        listener.task_spec._predict(listener, mask=TaskState.NOT_FINISHED_MASK)
        listener.task_spec._update(listener)


def interrupting_starts(xml: str | bytes | None) -> dict[str, bool]:
    if not xml:
        return {}
    root = ElementTree.fromstring(xml)
    return {
        node.attrib["id"]: node.get("isInterrupting", "true") != "false"
        for sub in root.iter(full_tag("subProcess"))
        if sub.get("triggeredByEvent") == "true"
        for node in sub.findall(full_tag("startEvent"))
    }


def deliver_to_subscription(
    workflow: Any, subscription: Any, payload: Any, interrupts: dict[str, bool]
) -> bool:
    scope = next(
        (s for s in scopes(workflow) if scope_key(s) == subscription.scope_id), None
    )
    if scope is None or scope.completed:
        return False
    if subscription.kind == "event_subprocess":
        starts = event_starts(workflow, scope)
        match = next(
            (
                (name, start)
                for name, start in starts
                if name == subscription.task_spec_name
                and start.event_definition.name == subscription.signal_name
            ),
            None,
        )
        if match is None:
            return False
        name, start_spec = match
        start = trigger_event_subprocess(
            workflow, scope, name, start_spec, interrupts.get(start_spec.name, True)
        )
        if start is None:
            return False
        event = BpmnEvent(start.task_spec.event_definition, payload=payload)
        start.task_spec.catch(start, event)
        start.task_spec._update(start)
        return True

    from uuid import UUID

    task = workflow.get_task_from_id(UUID(subscription.task_guid))
    if task is None or task.state != TaskState.WAITING:
        return False
    activation = task.internal_data.get("m8f_signal_activation", "missing")
    if not subscription.repeatable and (
        activation == "missing"
        or not subscription.subscription_key.endswith(activation)
    ):
        return False
    signal_definition = next(
        (
            event_definition
            for event_definition in _runtime_signal_definitions(
                task.task_spec.event_definition
            )
            if event_definition.name == subscription.signal_name
        ),
        None,
    )
    if signal_definition is None:
        return False
    event = BpmnEvent(signal_definition, payload=payload)
    task.task_spec.catch(task, event)
    task.task_spec._update(task)
    rearm_boundary(task)
    return True


def _runtime_signal_definitions(event_definition: Any) -> list[RuntimeSignalDefinition]:
    if isinstance(event_definition, RuntimeSignalDefinition):
        return [event_definition]
    result: list[RuntimeSignalDefinition] = []
    for child in getattr(event_definition, "event_definitions", []):
        result.extend(_runtime_signal_definitions(child))
    return result
