#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import json
from typing import Any

from SpiffWorkflow.bpmn.util import BpmnEvent
from SpiffWorkflow.spiff.specs.event_definitions import MessageEventDefinition

from m8flow_core.errors import ValidationError
from m8flow_core.services.message_runtime import RuntimeMessageDefinition


class CollaborationCatchDefinition(RuntimeMessageDefinition):
    """Wait for delivery to this specific node through the scheduler."""

    def catches(self, my_task: Any, event: BpmnEvent) -> bool:
        return False


class CollaborationThrowDefinition(MessageEventDefinition):
    """Send a routed throw through the deployment scheduler."""

    def throw(self, my_task: Any) -> None:
        # A participant spec can also be called as a nested workflow.
        if my_task.workflow.parent_workflow is not None:
            local_event = MessageEventDefinition(
                self.name,
                self.correlation_properties,
                self.expression,
                self.message_var,
                self.process_correlations,
            )
            local_event.throw(my_task)
            return
        message = (
            my_task.workflow.script_engine.evaluate(my_task, self.expression)
            if self.expression is not None
            else {}
        )
        try:
            if not isinstance(message, dict):
                raise ValueError("Message payload must be a JSON object")
            message = json.loads(json.dumps(message, allow_nan=False))
        except (TypeError, ValueError, RecursionError) as exc:
            raise ValidationError("Message payload must be a JSON object") from exc
        my_task.workflow.bpmn_events.append(
            BpmnEvent(
                self,
                payload={
                    "source_ref": my_task.task_spec.name,
                    "task_id": str(my_task.id),
                    "message_payload": message,
                },
            )
        )
