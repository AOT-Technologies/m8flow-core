#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Domain error hierarchy for the m8flow-core public API.

Every error raised by a public service or dispatcher path is a subclass of
``BpmnCoreError``. Each leaf class additionally inherits from the matching
builtin exception (``ValueError`` / ``PermissionError`` / ``LookupError``)
so callers can catch either the domain class or the builtin, whichever
fits the call site.
"""

from __future__ import annotations


class BpmnCoreError(Exception):
    """Base class for every public error raised by m8flow-core."""

    compensation_recovery_flushed: bool = False


class ValidationError(BpmnCoreError, ValueError):
    """Inputs to a command or query are malformed or contradictory."""


class InvalidStateError(ValidationError):
    """The target entity is in a state that does not allow the operation.

    Examples: suspending a terminal process instance, resuming one that is not
    suspended, claiming a completed task.
    """


class RetryInstanceStateError(InvalidStateError):
    """A task retry was requested for an instance that is not in Error."""


class NonRetryableTaskError(InvalidStateError):
    """The selected task run is not a failed Service Task or Script Task."""


class TaskRetryLimitExceededError(InvalidStateError):
    """The selected task run has exhausted its manual retry allowance."""


class DuplicateBusinessKeyError(InvalidStateError):
    """An unfinished instance of the process model already has the business key.

    ``process_instance_id`` and ``status`` describe that instance. Nothing was
    created.
    """

    def __init__(
        self,
        *,
        process_model_identifier: str,
        business_key: str,
        process_instance_id: int,
        status: str,
    ) -> None:
        super().__init__(
            f"An active instance of {process_model_identifier} already has "
            f"business key {business_key}"
        )
        self.process_model_identifier = process_model_identifier
        self.business_key = business_key
        self.process_instance_id = process_instance_id
        self.status = status


class AmbiguousMessageCorrelationError(InvalidStateError):
    """More than one waiting catch matches the message."""


class MessageDeliveryConflictError(InvalidStateError):
    """A committed delivery ID was reused with different inputs."""


class DataStoreExecutionError(BpmnCoreError, RuntimeError):
    """A persistent Data Store could not be read or written."""


class DataStoreConflictError(InvalidStateError):
    """A Data Store changed after the task observed its revision."""


class AuthorizationError(BpmnCoreError, PermissionError):
    """The caller is not allowed to perform the operation.

    Raised for tenant-membership and task-assignment violations.
    """


class NotFoundError(BpmnCoreError, LookupError):
    """The requested entity does not exist for the supplied tenant."""


class UnknownTaskRunError(NotFoundError):
    """The task run is unknown, stale, or belongs to another instance."""


class CompensationExecutionError(BpmnCoreError, RuntimeError):
    """A non-connector compensation handler failed during execution."""


class ServiceTaskExecutionError(BpmnCoreError, RuntimeError):
    """A BPMN service task failed while invoking a registered connector.

    ``error_code`` (for example ``"HttpError404"``) makes the failure a BPMN
    error: the nearest error boundary or error event subprocess with that code,
    or with no code, catches it. Without a matching catcher, or without a code,
    the task fails as before.

    ``response_body`` is what the remote service answered. It may hold private
    data, so it is kept out of the message: show it only to users allowed to see
    task data. It is whole here, so a host can mask secrets in it before core
    saves the start of it on the failed task.
    """

    def __init__(
        self,
        *args: object,
        error_code: str | None = None,
        response_body: str | None = None,
    ) -> None:
        super().__init__(*args)
        self.error_code = error_code
        self.response_body = response_body or None


class CallActivityResolutionError(ValidationError):
    """A call activity's referenced process definition cannot be resolved."""


class StartConditionNotMetError(ValidationError):
    """A process that only has conditional start events was started with data
    that does not make any start condition true. No instance is created."""


class DecisionResolutionError(ValidationError):
    """A Business Rule Task's decision source is missing, duplicated or invalid.

    Raised only when a host supplies decision sources; the single-DMN path keeps
    its existing errors.
    """


__all__ = [
    "DataStoreExecutionError",
    "DataStoreConflictError",
    "AmbiguousMessageCorrelationError",
    "AuthorizationError",
    "BpmnCoreError",
    "CallActivityResolutionError",
    "CompensationExecutionError",
    "DecisionResolutionError",
    "DuplicateBusinessKeyError",
    "InvalidStateError",
    "MessageDeliveryConflictError",
    "NonRetryableTaskError",
    "NotFoundError",
    "RetryInstanceStateError",
    "ServiceTaskExecutionError",
    "StartConditionNotMetError",
    "TaskRetryLimitExceededError",
    "UnknownTaskRunError",
    "ValidationError",
]
