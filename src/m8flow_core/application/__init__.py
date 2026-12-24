#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

from m8flow_core.application.commands import (
    CancelProcessInstanceCommand,
    ClaimTaskCommand,
    CompleteTaskCommand,
    CorrelateMessageCommand,
    CreateProcessInstanceCommand,
    ErrorProcessInstanceCommand,
    ImportBpmnProcessDefinitionCommand,
    InitializeProcessInstanceFromDefinitionCommand,
    InitializeProcessInstanceWorkflowCommand,
    PublishSignalCommand,
    ReassignTaskCommand,
    RecordProcessInstanceEventCommand,
    ResumeProcessInstanceCommand,
    RetryFailedTaskCommand,
    RetryProcessInstanceCommand,
    RunSignalDeliveriesCommand,
    ScheduleProcessInstanceRetryCommand,
    SuspendProcessInstanceCommand,
    TakeOverTaskCommand,
    TerminateProcessInstanceCommand,
    UnclaimTaskCommand,
    UpsertProcessInstanceMetadataCommand,
)
from m8flow_core.application.queries import (
    GetPendingTasksQuery,
    GetProcessInstanceCompensationsQuery,
    GetProcessInstanceEventsQuery,
    GetProcessInstanceMetadataQuery,
    GetProcessInstanceQuery,
    GetSignalPublicationQuery,
    GetTaskRetryAvailabilityQuery,
    ListErrorProcessInstancesQuery,
    ListProcessInstancesQuery,
    ListSignalDeliveriesQuery,
    ListSuspendedProcessInstancesQuery,
    ListTerminatedProcessInstancesQuery,
    TaskRetryAttemptSummary,
    TaskRetryAvailability,
    TaskRetryUnavailableReason,
)
from m8flow_core.application.results import ProcessInstanceStartResult

if TYPE_CHECKING:
    from m8flow_core.application.dispatcher import execute_command, execute_query


def __getattr__(name: str) -> Any:
    if name in {"execute_command", "execute_query"}:
        dispatcher = import_module("m8flow_core.application.dispatcher")
        return getattr(dispatcher, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "GetTaskRetryAvailabilityQuery",
    "TaskRetryAvailability",
    "TaskRetryAttemptSummary",
    "TaskRetryUnavailableReason",
    "CorrelateMessageCommand",
    "PublishSignalCommand",
    "RunSignalDeliveriesCommand",
    "GetSignalPublicationQuery",
    "ListSignalDeliveriesQuery",
    "ClaimTaskCommand",
    "CompleteTaskCommand",
    "ReassignTaskCommand",
    "TakeOverTaskCommand",
    "UnclaimTaskCommand",
    "CreateProcessInstanceCommand",
    "ErrorProcessInstanceCommand",
    "GetPendingTasksQuery",
    "GetProcessInstanceCompensationsQuery",
    "GetProcessInstanceEventsQuery",
    "GetProcessInstanceMetadataQuery",
    "GetProcessInstanceQuery",
    "ImportBpmnProcessDefinitionCommand",
    "InitializeProcessInstanceFromDefinitionCommand",
    "InitializeProcessInstanceWorkflowCommand",
    "ProcessInstanceStartResult",
    "ListErrorProcessInstancesQuery",
    "ListProcessInstancesQuery",
    "ListSuspendedProcessInstancesQuery",
    "ListTerminatedProcessInstancesQuery",
    "RecordProcessInstanceEventCommand",
    "ResumeProcessInstanceCommand",
    "RetryProcessInstanceCommand",
    "RetryFailedTaskCommand",
    "ScheduleProcessInstanceRetryCommand",
    "SuspendProcessInstanceCommand",
    "TerminateProcessInstanceCommand",
    "CancelProcessInstanceCommand",
    "UpsertProcessInstanceMetadataCommand",
    "execute_command",
    "execute_query",
]
