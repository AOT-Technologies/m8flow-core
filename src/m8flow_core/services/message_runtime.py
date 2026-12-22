#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Adapt managed intermediate catches without invoking Spiff's message router."""

from __future__ import annotations

from typing import Any

from SpiffWorkflow.bpmn.specs.event_definitions.base import EventDefinition
from SpiffWorkflow.spiff.parser.event_parsers import SpiffReceiveTaskParser
from SpiffWorkflow.spiff.serializer.event_definition import (
    MessageEventDefinitionConverter,
)
from SpiffWorkflow.spiff.specs.event_definitions import MessageEventDefinition

from m8flow_core.services.correlation_expressions import CorrelationPaths
from m8flow_core.services.error_escalation_runtime import (
    EventSubprocessStartEventParser,
)
from m8flow_core.services.message_model import MessageCatch, message_catch_for_node
from m8flow_core.services.signal_runtime import SignalBoundaryParser, SignalCatchParser

_PAYLOAD_KEY = "m8f_message_payload"


class RuntimeMessageDefinition(MessageEventDefinition):
    def __init__(
        self,
        name: str,
        *,
        property_paths: CorrelationPaths | None = None,
        binding_paths: CorrelationPaths | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(name, **kwargs)
        self.property_paths = property_paths or {}
        self.binding_paths = binding_paths or {}

    @classmethod
    def from_catch(cls, catch: MessageCatch) -> RuntimeMessageDefinition:
        return cls(
            catch.name,
            property_paths=catch.property_paths,
            binding_paths=catch.binding_paths,
            message_var=catch.message_var,
        )

    def catches(self, my_task: Any, event: Any) -> bool:
        return False

    def catch(self, my_task: Any, event: Any = None) -> None:
        if event is not None and self.message_var is not None:
            my_task.internal_data[_PAYLOAD_KEY] = event.payload
        EventDefinition.catch(self, my_task, event)

    def update_task_data(self, my_task: Any) -> None:
        if self.message_var is not None:
            from m8flow_core.services.task_variable_search import record_process_changes

            value = my_task.internal_data.pop(_PAYLOAD_KEY)
            my_task.data[self.message_var] = value
            record_process_changes(my_task, {}, {self.message_var: value})

    def reset(self, my_task: Any) -> None:
        my_task.internal_data.pop(_PAYLOAD_KEY, None)
        EventDefinition.reset(self, my_task)


class RuntimeMessageConverter(MessageEventDefinitionConverter):
    def to_dict(self, event_definition: RuntimeMessageDefinition) -> dict[str, Any]:
        data: dict[str, Any] = super().to_dict(event_definition)
        data["property_paths"] = event_definition.property_paths
        data["binding_paths"] = event_definition.binding_paths
        return data


class _ManagedMessageParserMixin:
    process_parser: Any

    def parse_message_event(self, node: Any) -> Any:
        catch = message_catch_for_node(
            self.process_parser.parser.message_catches,
            node if node.tag.endswith("}receiveTask") else node.getparent(),
        )
        if catch is not None:
            return RuntimeMessageDefinition.from_catch(catch)
        return super().parse_message_event(node)  # type: ignore[misc]


class MessageCatchParser(_ManagedMessageParserMixin, SignalCatchParser):
    pass


class MessageReceiveTaskParser(_ManagedMessageParserMixin, SpiffReceiveTaskParser):
    pass


class MessageBoundaryParser(_ManagedMessageParserMixin, SignalBoundaryParser):
    pass


class MessageStartParser(_ManagedMessageParserMixin, EventSubprocessStartEventParser):
    pass
