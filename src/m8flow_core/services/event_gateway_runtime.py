#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Instance-local exclusive event gateway behavior and timer discovery."""

from __future__ import annotations

from typing import Any

from SpiffWorkflow.bpmn.serializer.default.task_spec import EventConverter
from SpiffWorkflow.bpmn.specs.defaults import EventBasedGateway
from SpiffWorkflow.bpmn.specs.event_definitions.timer import TimerEventDefinition
from SpiffWorkflow.util.task import TaskState

from m8flow_core.errors import ValidationError
from m8flow_core.services.collaboration_events import CollaborationCatchDefinition
from m8flow_core.services.collaborations import _local_ref, _parse_xml

_BPMN = "{http://www.omg.org/spec/BPMN/20100524/MODEL}"
COLLABORATION_GATEWAY_ENTERED = "m8f_collaboration_gateway_entered"


def validate_event_gateway_source(source: bytes) -> None:
    """Enforce the supported event-based gateway forms and timer limit."""
    root = _parse_xml(source)
    namespace = root.get("targetNamespace")
    for gateway in root.iter(_BPMN + "eventBasedGateway"):
        gateway_id = gateway.get("id")
        if gateway.get("eventGatewayType") == "Parallel":
            raise ValidationError(
                f"Event-based gateway {gateway_id!r} must be exclusive "
                "(eventGatewayType='Parallel')"
            )
        instantiate = gateway.get("instantiate", "false").strip()
        if instantiate in {"true", "1"}:
            raise ValidationError(
                f"Event-based gateway {gateway_id!r} must be non-instantiating "
                f"(instantiate={instantiate!r})"
            )
        scope = gateway.getparent()
        targets = {
            _local_ref(flow, "targetRef", namespace)
            for flow in scope.findall(_BPMN + "sequenceFlow")
            if _local_ref(flow, "sourceRef", namespace) == gateway_id
        }
        timers = [
            event
            for event in scope.findall(_BPMN + "intermediateCatchEvent")
            if event.get("id") in targets
            and event.find(_BPMN + "timerEventDefinition") is not None
        ]
        if len(timers) > 1:
            raise _multiple_timers_error(gateway_id)


def _multiple_timers_error(gateway_name: Any) -> ValidationError:
    return ValidationError(
        f"Event-based gateway {gateway_name!r} supports at most one timer catch branch"
    )


def _gateway_timers(task_spec: Any) -> list[Any]:
    timers = [
        event
        for event in task_spec.event_definition.event_definitions
        if isinstance(event, TimerEventDefinition)
    ]
    if len(timers) > 1:
        raise _multiple_timers_error(task_spec.name)
    return timers


class RuntimeEventBasedGateway(EventBasedGateway):
    def catch(self, my_task: Any, event: Any) -> None:
        if my_task.state == TaskState.WAITING and not my_task.internal_data.get(
            "seen_events"
        ):
            # Routed collaboration messages deliberately reject broadcasts.
            # Their trusted delivery path supplies the exact nested definition.
            for output, definition in zip(
                self.outputs, self.event_definition.event_definitions, strict=True
            ):
                if event.event_definition is definition:
                    my_task.internal_data["seen_events"] = [event]
                    my_task.internal_data["selected_output_id"] = output.name
                    return
            super().catch(my_task, event)

    def _update_hook(self, my_task: Any) -> Any:
        if my_task.workflow.parent_workflow is None and any(
            isinstance(definition, CollaborationCatchDefinition)
            for definition in self.event_definition.event_definitions
        ):
            my_task.internal_data[COLLABORATION_GATEWAY_ENTERED] = True
        # Once an event is consumed, checking a now-due timer must not add a
        # second winner to Spiff's MultipleEventDefinition.
        if my_task.internal_data.get("seen_events"):
            return True
        return super()._update_hook(my_task)

    def _run_hook(self, my_task: Any) -> Any:
        # Also handle previously serialized gateways with several seen events.
        seen_events = my_task.internal_data.get("seen_events", [])[:1]
        my_task.internal_data["seen_events"] = seen_events
        selected_output_id = my_task.internal_data.pop("selected_output_id", None)
        if selected_output_id is None:
            return super()._run_hook(my_task)

        # Spiff's equality-based lookup can confuse distinct, same-named messages.
        outputs = self.outputs
        index = next(
            i for i, output in enumerate(outputs) if output.name == selected_output_id
        )
        definition = self.event_definition.event_definitions[index]
        definition.catch(my_task, seen_events[0])
        definition.update_task_data(my_task)
        my_task._sync_children([outputs[index]], TaskState.FUTURE)
        for child in my_task.children:
            child.task_spec._predict(
                child, mask=TaskState.FUTURE | TaskState.PREDICTED_MASK
            )
        return True


def configure_event_gateway_serializer(registry: Any) -> None:
    EventConverter(RuntimeEventBasedGateway, registry, typename="EventBasedGateway")


def adapt_event_gateway_specs(root_spec: Any, subprocess_specs: Any) -> None:
    for spec in [root_spec, *subprocess_specs.values()]:
        for task_spec in spec.task_specs.values():
            if isinstance(task_spec, EventBasedGateway):
                _gateway_timers(task_spec)
            if type(task_spec) is EventBasedGateway:
                task_spec.__class__ = RuntimeEventBasedGateway


def timer_event_definition(task: Any) -> Any:
    """Return the timer on a wait, including a gateway's moved timer event."""
    definition = getattr(task.task_spec, "event_definition", None)
    if isinstance(definition, TimerEventDefinition):
        return definition
    if isinstance(task.task_spec, EventBasedGateway) and definition is not None:
        return next(iter(_gateway_timers(task.task_spec)), None)
    return None
