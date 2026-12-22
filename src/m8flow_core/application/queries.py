#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from m8flow_core.models.process_instance import ProcessInstanceStatus


@dataclass(frozen=True, slots=True)
class GetSignalPublicationQuery:
    tenant_id: str
    occurrence_id: str


@dataclass(frozen=True, slots=True)
class ListSignalDeliveriesQuery:
    tenant_id: str
    occurrence_id: str


@dataclass(frozen=True, slots=True)
class GetPendingTasksQuery:
    tenant_id: str
    user_id: int | None = None
    unassigned_only: bool = False


@dataclass(frozen=True, slots=True)
class GetProcessInstanceEventsQuery:
    tenant_id: str
    process_instance_id: int


@dataclass(frozen=True, slots=True)
class GetProcessInstanceMetadataQuery:
    tenant_id: str
    process_instance_id: int


@dataclass(frozen=True, slots=True)
class GetProcessInstanceQuery:
    tenant_id: str
    process_instance_id: int


@dataclass(frozen=True, slots=True)
class ListErrorProcessInstancesQuery:
    tenant_id: str


@dataclass(frozen=True, slots=True)
class ListSuspendedProcessInstancesQuery:
    tenant_id: str


@dataclass(frozen=True, slots=True)
class ListTerminatedProcessInstancesQuery:
    tenant_id: str


@dataclass(frozen=True, slots=True)
class ListProcessInstancesQuery:
    tenant_id: str
    status: ProcessInstanceStatus | str | None = None


@dataclass(frozen=True, slots=True)
class GetProcessInstanceCompensationsQuery:
    tenant_id: str
    process_instance_id: int


@dataclass(frozen=True, slots=True)
class GetTaskRetryAvailabilityQuery:
    tenant_id: str
    process_instance_id: int
    task_run_id: str
    user_id: int


class TaskRetryUnavailableReason(StrEnum):
    process_not_in_error = "process_not_in_error"
    workflow_state_missing = "workflow_state_missing"
    task_run_unknown = "task_run_unknown"
    task_run_not_currently_failed = "task_run_not_currently_failed"
    multiple_failed_runs = "multiple_failed_runs"
    unsupported_task_type = "unsupported_task_type"
    definition_unavailable = "definition_unavailable"
    retry_limit_reached = "retry_limit_reached"
    checkpoint_missing = "checkpoint_missing"
    checkpoint_invalid = "checkpoint_invalid"


@dataclass(frozen=True, slots=True)
class TaskRetryAttemptSummary:
    attempt_number: int
    outcome: str
    started_at: datetime
    finished_at: datetime | None
    failure_type: str | None


@dataclass(frozen=True, slots=True)
class TaskRetryAvailability:
    available: bool
    reason: TaskRetryUnavailableReason | None = None
    attempt_limit: int | None = None
    attempts_used: int | None = None
    attempts_remaining: int | None = None
    attempts: tuple[TaskRetryAttemptSummary, ...] = ()

    def __post_init__(self) -> None:
        if self.available == (self.reason is not None):
            raise ValueError(
                "Retry availability must have a reason only when unavailable"
            )
        if self.attempts_used is not None and self.attempts_used != len(self.attempts):
            raise ValueError("Retry attempts_used must match the attempt history")
        if self.attempt_limit is not None and self.attempts_used is not None:
            expected_remaining = max(self.attempt_limit - self.attempts_used, 0)
            if self.attempts_remaining != expected_remaining:
                raise ValueError("Retry attempts_remaining does not match its limit")
