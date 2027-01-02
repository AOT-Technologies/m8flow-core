#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Spiff engine construction and serialization, independent of orchestration."""

from __future__ import annotations

import builtins
import json
import re
from collections.abc import Iterator, Mapping, MutableMapping, Sequence
from contextlib import AbstractContextManager, contextmanager, nullcontext
from typing import Any

from SpiffWorkflow.bpmn.parser.util import full_tag
from SpiffWorkflow.bpmn.parser.ValidationException import (
    ValidationException as SpiffValidationException,
)
from SpiffWorkflow.bpmn.script_engine.python_engine import PythonScriptEngine
from SpiffWorkflow.bpmn.script_engine.python_environment import TaskDataEnvironment
from SpiffWorkflow.bpmn.serializer.default.event_definition import (
    TimerConditionalEventDefinitionConverter,
)
from SpiffWorkflow.bpmn.serializer.default.task_spec import EventConverter
from SpiffWorkflow.bpmn.serializer.helpers import BpmnDataSpecificationConverter
from SpiffWorkflow.bpmn.serializer.workflow import BpmnWorkflowSerializer
from SpiffWorkflow.bpmn.specs.defaults import EventBasedGateway
from SpiffWorkflow.bpmn.specs.event_definitions.conditional import (
    ConditionalEventDefinition,
)
from SpiffWorkflow.bpmn.specs.event_definitions.multiple import (
    MultipleEventDefinition,
)
from SpiffWorkflow.bpmn.specs.event_definitions.timer import CycleTimerEventDefinition
from SpiffWorkflow.bpmn.workflow import BpmnWorkflow
from SpiffWorkflow.dmn.specs.model import DecisionTable
from SpiffWorkflow.spiff.serializer.config import SPIFF_CONFIG
from SpiffWorkflow.spiff.serializer.event_definition import (
    MessageEventDefinitionConverter,
)
from sqlalchemy.orm import Session

from m8flow_core.errors import (
    CallActivityResolutionError,
    DecisionResolutionError,
    ServiceTaskExecutionError,
    ValidationError,
)
from m8flow_core.models.process_instance import ProcessInstanceModel
from m8flow_core.models.process_instance_metadata import APPLIED_METADATA_PREFIX
from m8flow_core.services.ad_hoc_runtime import (
    RuntimeAdHocParser,
    RuntimeAdHocSubprocess,
    RuntimeAdHocTaskParser,
    configure_ad_hoc_serializer,
    read_missing_settings,
)
from m8flow_core.services.call_activities import (
    CallActivityContext,
    CallActivityDefinition,
    CallActivityResolver,
)
from m8flow_core.services.call_activity_mappings import (
    MappedCallActivity,
    MappedCallActivityConverter,
    MappedCallActivityParser,
    MetadataCallActivityParser,
)
from m8flow_core.services.collaboration_events import (
    CollaborationCatchDefinition,
    CollaborationThrowDefinition,
)
from m8flow_core.services.collaborations import collaboration_parser_source
from m8flow_core.services.compensation_parser import (
    CompensationBpmnParser,
    CompensationEnd,
    CompensationEventConverter,
    CompensationThrow,
    TransactionCancelEnd,
)
from m8flow_core.services.compensation_runtime import (
    CompensationCoordinator,
    connector_compensation_metadata,
)
from m8flow_core.services.cron_timers import (
    CronCycleTimerEventDefinition,
    is_cron_expression,
    normalize_cron_expression,
)
from m8flow_core.services.data_stores import (
    PersistentDataStore,
    bind_data_store_specs,
)
from m8flow_core.services.decision_parser import (
    DefinitionDecisions,
    add_decision_sources,
    add_single_dmn,
    check_decision_ownership,
    reachable_process_ids,
    registered_decision_ids,
)
from m8flow_core.services.decision_sources import DecisionSource
from m8flow_core.services.error_escalation_runtime import (
    install_scoped_error_escalation_throw,
)
from m8flow_core.services.event_gateway_runtime import (
    adapt_event_gateway_specs,
    configure_event_gateway_serializer,
    validate_event_gateway_source,
)
from m8flow_core.services.event_subprocess_runtime import (
    arm_event_subprocesses,
    install_event_subprocess_handlers,
)
from m8flow_core.services.manual_task_retries import manual_retry_task_limits
from m8flow_core.services.message_model import MessageCatch, read_message_catches
from m8flow_core.services.message_runtime import (
    MessageBoundaryParser,
    MessageCatchParser,
    MessageReceiveTaskParser,
    MessageStartParser,
    RuntimeMessageConverter,
    RuntimeMessageDefinition,
)
from m8flow_core.services.multi_instance_runtime import (
    adapt_multi_instance_specs,
    configure_multi_instance_serializer,
)
from m8flow_core.services.service_tasks import (
    ServiceTaskContext,
    ServiceTaskRequest,
    resolve_service_task_registry,
)
from m8flow_core.services.signal_runtime import (
    adapt_signal_definitions,
    configure_signal_serializer,
    resolve_signal_event_references,
)
from m8flow_core.services.value_version_runtime import (
    adapt_value_version_specs,
    configure_value_version_serializer,
)

_WORKFLOW_STATE_SERIALIZER_VERSION = "5"

_WORKFLOW_SERIALIZER = BpmnWorkflowSerializer(
    registry=BpmnWorkflowSerializer.configure(
        {
            **SPIFF_CONFIG,
            PersistentDataStore: BpmnDataSpecificationConverter,
            CollaborationCatchDefinition: RuntimeMessageConverter,
            CollaborationThrowDefinition: MessageEventDefinitionConverter,
            CompensationThrow: CompensationEventConverter,
            CompensationEnd: CompensationEventConverter,
            TransactionCancelEnd: EventConverter,
            RuntimeMessageDefinition: RuntimeMessageConverter,
            MappedCallActivity: MappedCallActivityConverter,
            CronCycleTimerEventDefinition: TimerConditionalEventDefinitionConverter,
        }
    ),
    version=_WORKFLOW_STATE_SERIALIZER_VERSION,
)
configure_signal_serializer(_WORKFLOW_SERIALIZER.registry)
configure_multi_instance_serializer(_WORKFLOW_SERIALIZER.registry)
configure_value_version_serializer(_WORKFLOW_SERIALIZER.registry)
configure_event_gateway_serializer(_WORKFLOW_SERIALIZER.registry)
configure_ad_hoc_serializer(_WORKFLOW_SERIALIZER.registry)


class _NoopDMNEngine:
    """Minimal DMN engine that leaves task data untouched."""

    def __init__(self, decision_ref: str) -> None:
        self.decision_table = DecisionTable(decision_ref, decision_ref, "UNIQUE")

    def result(self, task: object) -> dict[str, object]:
        return {}


class _RuntimeSpiffBpmnParser(CompensationBpmnParser):
    """Spiff parser that can fall back to a no-op DMN engine for POC runs."""

    AD_HOC_PARSER_CLASS = RuntimeAdHocParser
    OVERRIDE_PARSER_CLASSES = {
        **CompensationBpmnParser.OVERRIDE_PARSER_CLASSES,
        full_tag("adHocSubProcess"): (RuntimeAdHocTaskParser, RuntimeAdHocSubprocess),
        full_tag("intermediateCatchEvent"): (
            MessageCatchParser,
            CompensationBpmnParser.OVERRIDE_PARSER_CLASSES[
                full_tag("intermediateCatchEvent")
            ][1],
        ),
        full_tag("boundaryEvent"): (
            MessageBoundaryParser,
            CompensationBpmnParser.OVERRIDE_PARSER_CLASSES[full_tag("boundaryEvent")][
                1
            ],
        ),
        full_tag("startEvent"): (
            MessageStartParser,
            CompensationBpmnParser.OVERRIDE_PARSER_CLASSES[full_tag("startEvent")][1],
        ),
        full_tag("receiveTask"): (
            MessageReceiveTaskParser,
            CompensationBpmnParser.OVERRIDE_PARSER_CLASSES[full_tag("receiveTask")][1],
        ),
        full_tag("callActivity"): (
            MappedCallActivityParser,
            MappedCallActivity,
        ),
    }

    def __init__(
        self,
        *args: Any,
        use_noop_dmn_engine: bool = True,
        manage_external_messages: bool = True,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self._use_noop_dmn_engine = use_noop_dmn_engine
        self._manage_external_messages = manage_external_messages
        self.message_catches: dict[tuple[str, str], MessageCatch] = {}

    def add_bpmn_str(self, bpmn_str: bytes, filename: str | None = None) -> None:
        validate_event_gateway_source(bpmn_str)
        bpmn_str = resolve_signal_event_references(bpmn_str)
        if self._manage_external_messages and (
            b"messageEventDefinition" in bpmn_str or b"receiveTask" in bpmn_str
        ):
            try:
                self.message_catches.update(read_message_catches(bpmn_str))
            except ValidationError:
                # New imports are validated separately. Previously stored
                # unmanaged models can still restore their native Spiff specs.
                pass
        super().add_bpmn_str(bpmn_str, filename=filename)

    def get_spec(self, process_id: str, required: bool = True) -> Any:
        spec = super().get_spec(process_id, required=required)
        if spec is not None:
            _adapt_timer_cycle_literals(spec)
        return spec

    def get_engine(self, decision_ref: str | None, node: object) -> Any:
        # A pretty-printed calledDecisionId carries surrounding whitespace that
        # Spiff keeps; called_decision_ids() and the host both strip it. A task
        # with no calledDecisionId has no reference at all.
        decision_ref = (decision_ref or "").strip()
        if not self._use_noop_dmn_engine or decision_ref in registered_decision_ids(
            self
        ):
            return super().get_engine(decision_ref, node)
        return _NoopDMNEngine(decision_ref)


class _MetadataBpmnParser(_RuntimeSpiffBpmnParser):
    """Parse the available scopes without requiring deployed external calls."""

    OVERRIDE_PARSER_CLASSES = {
        **_RuntimeSpiffBpmnParser.OVERRIDE_PARSER_CLASSES,
        full_tag("callActivity"): (
            MetadataCallActivityParser,
            MappedCallActivity,
        ),
    }

    def get_subprocess_specs(
        self, name: str, specs: Any = None, require_call_activity_specs: bool = False
    ) -> Any:
        # Spiff's recursive calls omit the flag. Override the default for every
        # level so even calls inside embedded subprocesses can remain unresolved.
        return super().get_subprocess_specs(
            name, specs, require_call_activity_specs=False
        )


def _add_bpmn_and_select_process(
    parser: _RuntimeSpiffBpmnParser,
    source: bytes,
    process_id: str | None,
    collaboration: Mapping[str, Any] | None,
) -> str:
    parser.add_bpmn_str(
        collaboration_parser_source(source) if collaboration else source,
        filename="runtime-workflow.bpmn",
    )
    if process_id is not None:
        return process_id
    process_ids = parser.get_process_ids()
    if len(process_ids) != 1:
        raise ValidationError(
            "A BPMN process id must be supplied when the file contains "
            "multiple executable processes"
        )
    return process_ids[0]


def _parse_signal_specs(
    *,
    bpmn_xml: str | bytes,
    dmn_xml: str | bytes | None,
    bpmn_process_id: str | None,
    collaboration: Mapping[str, Any] | None = None,
    decision_sources: Mapping[str, DecisionSource] | None = None,
) -> tuple[Any, dict[str, Any]]:
    """Discover signal event specs without constructing an executable workflow."""
    parser = _MetadataBpmnParser(
        validator=None,
        use_noop_dmn_engine=dmn_xml is None and decision_sources is None,
        manage_external_messages=collaboration is None,
    )
    selected_process_id = _add_bpmn_and_select_process(
        parser, _coerce_xml_bytes(bpmn_xml), bpmn_process_id, collaboration
    )
    if decision_sources is not None:
        add_decision_sources(parser, decision_sources)
    elif dmn_xml is not None:
        parser.add_dmn_str(_coerce_xml_bytes(dmn_xml), filename="runtime-workflow.dmn")
    spec, all_specs = _parse_process_specs(parser, selected_process_id)
    subprocess_specs = {
        name: child for name, child in all_specs.items() if child is not None
    }
    adapt_signal_definitions(spec, subprocess_specs)
    adapt_event_gateway_specs(spec, subprocess_specs)
    return spec, subprocess_specs


def _adapt_timer_cycle_literals(spec: Any) -> None:
    """Adapt cron cycles and unquoted ISO literals after parsing BPMN structure."""

    def adapt(event_definition: Any) -> Any:
        if isinstance(event_definition, MultipleEventDefinition):
            event_definition.event_definitions = [
                adapt(child) for child in event_definition.event_definitions
            ]
            return event_definition
        if (
            isinstance(event_definition, CycleTimerEventDefinition)
            and not isinstance(event_definition, CronCycleTimerEventDefinition)
            and is_cron_expression(event_definition.expression)
        ):
            normalized = normalize_cron_expression(event_definition.expression)
            return CronCycleTimerEventDefinition(
                name=event_definition.name,
                expression=normalized,
                description=event_definition.description,
            )
        if isinstance(event_definition, CycleTimerEventDefinition) and re.fullmatch(
            r"R\d*/[^\s]+(?:/[^\s]+)?",
            event_definition.expression.strip(),
            flags=re.IGNORECASE,
        ):
            event_definition.expression = repr(event_definition.expression.strip())
        return event_definition

    for task_spec in spec.task_specs.values():
        event_definition = getattr(task_spec, "event_definition", None)
        if event_definition is not None:
            task_spec.event_definition = adapt(event_definition)


class BpmnError(Exception):
    """Raised by script code to throw a BPMN error, as Camunda's ``BpmnError``.

    Scripts call ``raise BpmnError("CODE")`` or ``raise BpmnError("CODE",
    "message")``. The nearest error boundary or error event subprocess with that
    code, or with no code, catches it. Without a matching catcher the task fails.
    """

    def __init__(self, code: str, message: str | None = None) -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.message = message


def _script_environment() -> TaskDataEnvironment:
    return TaskDataEnvironment({"BpmnError": BpmnError})


def _fact_setter(task: object) -> Any:
    """Return ``set_fact(model, name, value, key=None)`` for a script task.

    The write runs in the instance's transaction, through the conditional
    start watcher, so it can start other process models.
    """

    def set_fact(model: str, name: str, value: object, key: str | None = None) -> None:
        workflow = getattr(getattr(task, "workflow", None), "top_workflow", None)
        writer = getattr(workflow, "_m8f_fact_writer", None)
        if writer is None:
            raise ValidationError("set_fact is only available in a running instance")
        writer(model, name, value, key)

    return set_fact


_MISSING = object()
# Without a business key the name reads as None. As a builtin it is only a
# default, so a script's own variable of that name works as any other.
_KEYLESS_BUILTINS = {**vars(builtins), "business_key": None}


@contextmanager
def _business_key_scope(
    data: MutableMapping[str, Any], business_key: str
) -> Iterator[None]:
    """Let one script read the instance's business key as ``business_key``.

    Spiff's own ``external_context`` fails a script whose data already holds the
    name, which would break a process with a ``business_key`` variable. That
    variable is hidden instead and then restored. Assignments are dropped.
    """
    own = data.get("business_key", _MISSING)
    data["business_key"] = business_key
    try:
        yield
    finally:
        data.pop("business_key", None)
        if own is not _MISSING:
            data["business_key"] = own


class _RuntimeServiceTaskScriptEngine(PythonScriptEngine):
    """Script engine that routes Spiff service tasks through the registry."""

    def __init__(
        self,
        *,
        tenant_id: str,
        process_instance_id: int | None,
        process_definition_id: int | None,
        business_key: str | None = None,
    ) -> None:
        super().__init__(environment=_script_environment())
        self.business_key = business_key
        self._tenant_id = tenant_id
        self._process_instance_id = process_instance_id
        self._process_definition_id = process_definition_id

    def _key_scope(self, data: Any) -> AbstractContextManager[None]:
        if self.business_key is None:
            return nullcontext()
        return _business_key_scope(data, self.business_key)

    def execute(
        self,
        task: object,
        script: str,
        external_context: Mapping[str, object] | None = None,
    ) -> object:
        from m8flow_core.services.task_variable_search import (
            FIELDS,
            record_process_changes,
        )

        workflow = getattr(task, "workflow", None)
        task_data = getattr(task, "data", {})
        previous = (
            dict(task_data)
            if workflow is not None and workflow.data.get(FIELDS)
            else None
        )
        names = {**dict(external_context or {}), "set_fact": _fact_setter(task)}
        if self.business_key is None:
            names["__builtins__"] = _KEYLESS_BUILTINS
        with self._key_scope(task_data):
            result = super().execute(task, script, external_context=names)
        if previous is not None:
            record_process_changes(task, previous, getattr(task, "data", {}))
        return result

    def evaluate(
        self,
        task: object,
        expression: str,
        external_context: Mapping[str, object] | None = None,
    ) -> object:
        # Weakest first: a variable of the same name on the workflow or the task
        # wins over this default.
        merged_context: dict[str, object] = {"business_key": None}
        workflow_data = getattr(getattr(task, "workflow", None), "data", None)
        if isinstance(workflow_data, Mapping):
            merged_context.update(dict(workflow_data))
        if external_context:
            merged_context.update(dict(external_context))
        with self._key_scope(getattr(task, "data", {})):
            return super().evaluate(task, expression, external_context=merged_context)

    def call_service(self, task: object, **kwargs: Any) -> str:
        operation_name = kwargs.get("operation_name")
        operation_params = kwargs.get("operation_params")
        if not isinstance(operation_name, str) or not operation_name.strip():
            raise ServiceTaskExecutionError(
                "Service task execution is missing its operator id"
            )
        if not isinstance(operation_params, Mapping):
            raise ServiceTaskExecutionError(
                f"Service task {operation_name!r} is missing its parameters"
            )

        request = ServiceTaskRequest(
            operation_id=operation_name,
            parameters=_service_task_parameter_values(
                operation_name=operation_name,
                operation_params=operation_params,
            ),
            context=ServiceTaskContext(
                tenant_id=self._tenant_id,
                process_instance_id=self._process_instance_id,
                process_definition_id=self._process_definition_id,
                task_guid=str(getattr(task, "id", "")) or None,
                task_name=getattr(getattr(task, "task_spec", None), "name", None),
                task_type=type(getattr(task, "task_spec", object())).__name__,
                metadata={
                    **connector_compensation_metadata(task),
                    "result_variable": getattr(
                        getattr(task, "task_spec", None),
                        "result_variable",
                        None,
                    ),
                },
            ),
            task_data=_service_task_task_data(task),
            metadata={
                "parameter_types": _service_task_parameter_types(operation_params),
            },
        )

        try:
            result = resolve_service_task_registry().execute(request)
            serialized = json.dumps(result.payload)
            variable = getattr(
                getattr(task, "task_spec", None), "result_variable", None
            )
            if variable:
                from m8flow_core.services.task_variable_search import (
                    record_process_changes,
                )

                record_process_changes(task, {}, {variable: result.payload})
            return serialized
        except ServiceTaskExecutionError:
            raise
        except Exception as exc:
            raise ServiceTaskExecutionError(
                "Service task "
                f"{operation_name!r} failed for process instance "
                f"{self._process_instance_id or 'unknown'}"
            ) from exc


@contextmanager
def _unwrap_core_parse_errors() -> Iterator[None]:
    """Raise a core error that Spiff wrapped while parsing as itself.

    Spiff parses embedded subprocesses, called processes and decision tables only
    when their specs are requested, and wraps any error in its own
    ``ValidationException``. Request specs inside this, so a core error reaches
    the caller wherever it happens. Spiff's own errors are kept.
    """
    try:
        yield
    except SpiffValidationException as exc:
        cause: BaseException | None = exc.__cause__ or exc.__context__
        while cause is not None:
            if isinstance(
                cause, (CallActivityResolutionError, DecisionResolutionError)
            ):
                raise cause from exc
            cause = cause.__cause__ or cause.__context__
        raise


def _parse_process_specs(parser: Any, process_id: str) -> tuple[Any, dict[str, Any]]:
    """Parse a process and everything it runs; core errors stay core errors."""
    with _unwrap_core_parse_errors():
        return parser.get_spec(process_id), parser.get_subprocess_specs(process_id)


def _build_workflow(
    *,
    bpmn_xml: str | bytes,
    dmn_xml: str | bytes | None,
    bpmn_process_id: str | None,
    service_task_context: ServiceTaskContext | None = None,
    data_store_session: Session | None = None,
    call_activity_resolver: CallActivityResolver | None = None,
    call_activity_context: CallActivityContext | None = None,
    collaboration: Mapping[str, Any] | None = None,
    decision_sources: Mapping[str, DecisionSource] | None = None,
    resolve_call_activities: bool = True,
) -> BpmnWorkflow:
    # With decision sources the stored single DMN is not loaded and every
    # Business Rule Task gets a real engine; without them nothing changes.
    parser_type = (
        _RuntimeSpiffBpmnParser if resolve_call_activities else _MetadataBpmnParser
    )
    parser = parser_type(
        validator=None,
        use_noop_dmn_engine=dmn_xml is None and decision_sources is None,
        manage_external_messages=collaboration is None,
    )
    source = _coerce_xml_bytes(bpmn_xml)
    selected_process_id = _add_bpmn_and_select_process(
        parser, source, bpmn_process_id, collaboration
    )

    decision_owners: dict[str, DefinitionDecisions] = {}
    called_process_sources = (
        _load_called_process_definitions(
            parser,
            root_process_id=selected_process_id,
            resolver=call_activity_resolver,
            context=call_activity_context,
            decision_owners=decision_owners,
        )
        if resolve_call_activities
        else {}
    )
    supplied: dict[str, bytes] = {}
    if decision_sources is not None:
        supplied = add_decision_sources(parser, decision_sources)
    elif dmn_xml is not None:
        supplied = add_single_dmn(
            parser,
            _coerce_xml_bytes(dmn_xml),
            filename="runtime-workflow.dmn",
        )
    check_decision_ownership(
        parser,
        reachable_process_ids(
            parser, [selected_process_id, *parser.compensation_handlers.values()]
        ),
        decision_owners,
        DefinitionDecisions("runtime workflow", decision_sources is not None, supplied),
    )
    spec, subprocess_specs = _parse_process_specs(parser, selected_process_id)
    if not resolve_call_activities:
        subprocess_specs = {
            name: child for name, child in subprocess_specs.items() if child is not None
        }
    retry_limits_by_scope: dict[str, dict[str, int]] = {}
    for called_process_id, child_source_xml in called_process_sources.items():
        child_retry_limits = manual_retry_task_limits(child_source_xml)
        retry_limits_by_scope[called_process_id] = child_retry_limits
        _, called_specs = _parse_process_specs(parser, called_process_id)
        for scope_name in called_specs:
            retry_limits_by_scope[scope_name] = child_retry_limits
    if collaboration:
        _bind_collaboration_events(
            spec,
            subprocess_specs,
            selected_process_id,
            collaboration,
            read_message_catches(source),
        )
    bind_data_store_specs(
        [spec, *subprocess_specs.values()], data_store_session, service_task_context
    )
    _strip_condition_expressions(spec, *subprocess_specs.values())
    arm_event_subprocesses(spec, subprocess_specs)
    workflow = BpmnWorkflow(
        spec,
        subprocess_specs,
        script_engine=_service_task_script_engine(
            service_task_context, data_store_session
        ),
    )
    from m8flow_core.services.task_variable_search import (
        FIELDS,
        bind_configuration,
        read_declarations,
    )

    if searchable := read_declarations(source.decode("utf-8")):
        workflow.data[FIELDS] = searchable
    if service_task_context is not None:
        bind_configuration(
            workflow,
            data_store_session,
            service_task_context.tenant_id,
            service_task_context.process_definition_id,
        )
    adapt_signal_definitions(spec, subprocess_specs)
    adapt_event_gateway_specs(spec, subprocess_specs)
    adapt_multi_instance_specs(spec, subprocess_specs)
    adapt_value_version_specs(spec, subprocess_specs)
    install_scoped_error_escalation_throw(workflow)
    workflow._m8f_data_store_binding = (data_store_session, service_task_context)
    workflow._m8f_manual_retry_limits_by_scope = retry_limits_by_scope
    install_event_subprocess_handlers(workflow)
    if parser.has_compensation:
        comp = CompensationCoordinator(workflow, _WORKFLOW_SERIALIZER)
        comp.state["bindings"] = parser.compensation_bindings
        for handler_id, process_id in parser.compensation_handlers.items():
            handler_spec, handler_subs = _parse_process_specs(parser, process_id)
            adapt_signal_definitions(handler_spec, handler_subs)
            adapt_event_gateway_specs(handler_spec, handler_subs)
            comp.state["templates"][handler_id] = {
                "spec": _WORKFLOW_SERIALIZER.to_dict(handler_spec),
                "subprocess_specs": {
                    key: _WORKFLOW_SERIALIZER.to_dict(value)
                    for key, value in handler_subs.items()
                },
            }
    return workflow


def _strip_condition_expressions(*specs: Any) -> None:
    """Evaluate conditions without the XML's surrounding whitespace.

    A condition written on its own indented line would otherwise fail with
    IndentationError. The start-condition precheck strips the same way, so both
    evaluate the same expression.
    """
    for spec in specs:
        for task_spec in spec.task_specs.values():
            definition = getattr(task_spec, "event_definition", None)
            for candidate in (
                definition,
                *getattr(definition, "event_definitions", ()),
            ):
                if isinstance(candidate, ConditionalEventDefinition) and isinstance(
                    candidate.expression, str
                ):
                    candidate.expression = candidate.expression.strip()


def _bind_collaboration_events(
    spec: Any,
    subprocess_specs: Mapping[str, Any],
    process_id: str,
    collaboration: Mapping[str, Any],
    catches: dict[tuple[str, str], MessageCatch],
) -> None:
    for flow in collaboration["message_flows"]:
        if flow["target_kind"] is None:
            continue
        if flow["source_process_id"] == process_id:
            throw = spec.task_specs.get(flow["source_ref"])
            if throw is not None:
                event = throw.event_definition
                throw.event_definition = CollaborationThrowDefinition(
                    event.name,
                    event.correlation_properties,
                    event.expression,
                    event.message_var,
                    event.process_correlations,
                )
        if flow["target_process_id"] == process_id:
            # Event subprocess starts live in the event subprocess's own spec.
            catch = next(
                (
                    candidate.task_specs[flow["target_ref"]]
                    for candidate in [spec, *subprocess_specs.values()]
                    if flow["target_ref"] in candidate.task_specs
                ),
                None,
            )
            if catch is not None:
                declaration = catches.get((process_id, flow["target_ref"]))
                gateways = [
                    gateway
                    for gateway in spec.task_specs.values()
                    if isinstance(gateway, EventBasedGateway)
                    and catch in gateway.outputs
                ]
                if gateways:
                    for gateway in gateways:
                        index = gateway.outputs.index(catch)
                        events = gateway.event_definition.event_definitions
                        events[index] = (
                            CollaborationCatchDefinition.from_catch(declaration)
                            if declaration is not None
                            else CollaborationCatchDefinition(events[index].name)
                        )
                    continue
                catch.event_definition = CollaborationCatchDefinition(
                    catch.event_definition.name,
                    property_paths=declaration.property_paths if declaration else {},
                    binding_paths=declaration.binding_paths if declaration else {},
                    message_var=declaration.message_var
                    if declaration
                    else catch.event_definition.message_var,
                )


def _load_called_process_definitions(
    parser: _RuntimeSpiffBpmnParser,
    *,
    root_process_id: str,
    resolver: CallActivityResolver | None,
    context: CallActivityContext | None,
    decision_owners: dict[str, DefinitionDecisions],
) -> dict[str, str | bytes]:
    """Resolve recursive external call references into Spiff's parser.

    Records in ``decision_owners`` which definition supplies the decisions of
    each process it loads, including the other processes in the same file.
    """
    pending = [root_process_id]
    inspected: set[str] = set()
    called_process_sources: dict[str, str | bytes] = {}
    while pending:
        process_id = pending.pop()
        if process_id in inspected:
            continue
        inspected.add(process_id)
        process_parser = parser.get_process_parser(process_id)
        if process_parser is None:
            raise CallActivityResolutionError(
                f"Called process {process_id!r} was not found in the resolved BPMN"
            )
        for called_element in process_parser.called_element_ids():
            if not isinstance(called_element, str) or not called_element.strip():
                raise CallActivityResolutionError(
                    f"Call activity in process {process_id!r} has no calledElement"
                )
            if parser.get_process_parser(called_element) is None:
                if resolver is None:
                    raise CallActivityResolutionError(
                        f"Call activity references {called_element!r}, but no "
                        "call_activity_resolver was supplied"
                    )
                if context is None:
                    raise ValidationError(
                        "Call-activity resolver requires tenant and parent context"
                    )
                resolution_context = CallActivityContext(
                    tenant_id=context.tenant_id,
                    called_element=called_element,
                    parent_process_instance_id=context.parent_process_instance_id,
                    parent_process_definition_id=context.parent_process_definition_id,
                )
                try:
                    result = resolver(resolution_context)
                except CallActivityResolutionError:
                    raise
                except Exception as exc:
                    raise CallActivityResolutionError(
                        f"Resolver failed for calledElement {called_element!r} "
                        f"in tenant {context.tenant_id!r}: {exc}"
                    ) from exc
                if result is None:
                    raise CallActivityResolutionError(
                        f"No child process definition for calledElement "
                        f"{called_element!r} in tenant {context.tenant_id!r}"
                    )
                if isinstance(result, CallActivityDefinition):
                    definitions = [result]
                elif isinstance(result, Sequence) and not isinstance(
                    result, (str, bytes, bytearray)
                ):
                    definitions = list(result)
                else:
                    raise CallActivityResolutionError(
                        f"Resolver returned an invalid result for calledElement "
                        f"{called_element!r}; return one definition or a sequence"
                    )
                if not definitions:
                    raise CallActivityResolutionError(
                        f"No child process definition for calledElement "
                        f"{called_element!r} in tenant {context.tenant_id!r}"
                    )
                if len(definitions) != 1:
                    raise CallActivityResolutionError(
                        f"Ambiguous child process definition for calledElement "
                        f"{called_element!r} in tenant {context.tenant_id!r}: "
                        f"resolver returned {len(definitions)} definitions"
                    )
                definition = definitions[0]
                if not isinstance(definition, CallActivityDefinition):
                    raise CallActivityResolutionError(
                        f"Resolver returned an invalid definition for "
                        f"calledElement {called_element!r}"
                    )
                if definition.process_id != called_element:
                    raise CallActivityResolutionError(
                        f"Resolved process id {definition.process_id!r} does not "
                        f"match calledElement {called_element!r}"
                    )
                called_process_sources[called_element] = definition.bpmn_xml
                loaded_before = set(parser.process_parsers)
                try:
                    parser.add_bpmn_str(
                        _coerce_xml_bytes(definition.bpmn_xml),
                        filename=f"called-process-{called_element}.bpmn",
                    )
                    if parser.has_compensation:
                        raise CallActivityResolutionError(
                            f"Called process {called_element!r} uses compensation, "
                            "which is unsupported with call activities"
                        )
                    if definition.process_id not in parser.get_process_ids():
                        raise CallActivityResolutionError(
                            f"Resolved BPMN does not contain executable process "
                            f"{definition.process_id!r}"
                        )
                    supplied: dict[str, bytes] = {}
                    if definition.decision_sources is not None:
                        supplied = add_decision_sources(
                            parser, definition.decision_sources
                        )
                    elif definition.dmn_xml is not None:
                        supplied = add_single_dmn(
                            parser,
                            _coerce_xml_bytes(definition.dmn_xml),
                            filename=f"called-process-{called_element}.dmn",
                        )
                    owner = DefinitionDecisions(
                        f"called process {called_element!r}",
                        definition.decision_sources is not None,
                        supplied,
                    )
                    for loaded_id in set(parser.process_parsers) - loaded_before:
                        decision_owners[loaded_id] = owner
                except (CallActivityResolutionError, DecisionResolutionError):
                    raise
                except Exception as exc:
                    raise CallActivityResolutionError(
                        f"Resolved definition for calledElement "
                        f"{called_element!r} is invalid: {exc}"
                    ) from exc
            pending.append(called_element)
    return called_process_sources


def _restore_workflow(
    serialized_state: str,
    *,
    service_task_context: ServiceTaskContext | None = None,
    data_store_session: Session | None = None,
) -> BpmnWorkflow:
    payload = json.loads(serialized_state, cls=_WORKFLOW_SERIALIZER.json_decoder_cls)
    compensation = payload.pop("m8f_compensation", None)
    retry_limits_by_scope = payload.pop("m8f_manual_retry_limits_by_scope", None)
    _WORKFLOW_SERIALIZER.migrate(payload)
    workflow = _WORKFLOW_SERIALIZER.from_dict(payload)
    if isinstance(retry_limits_by_scope, Mapping):
        workflow._m8f_manual_retry_limits_by_scope = {
            str(scope): {
                str(task_id): int(limit)
                for task_id, limit in limits.items()
                if isinstance(limit, int) and not isinstance(limit, bool)
            }
            for scope, limits in retry_limits_by_scope.items()
            if isinstance(limits, Mapping)
        }
    bind_data_store_specs(
        [workflow.spec, *workflow.subprocess_specs.values()],
        data_store_session,
        service_task_context,
    )
    workflow.script_engine = _service_task_script_engine(
        service_task_context, data_store_session
    )
    if service_task_context is not None:
        from m8flow_core.services.task_variable_search import bind_configuration

        bind_configuration(
            workflow,
            data_store_session,
            service_task_context.tenant_id,
            service_task_context.process_definition_id,
        )
        read_missing_settings(
            workflow,
            data_store_session,
            service_task_context.tenant_id,
            service_task_context.process_definition_id,
        )
    adapt_signal_definitions(workflow.spec, workflow.subprocess_specs)
    adapt_event_gateway_specs(workflow.spec, workflow.subprocess_specs)
    install_scoped_error_escalation_throw(workflow)
    workflow._m8f_data_store_binding = (data_store_session, service_task_context)
    install_event_subprocess_handlers(workflow)
    if compensation is not None:
        handlers = compensation.pop("handlers", {})
        comp = CompensationCoordinator(workflow, _WORKFLOW_SERIALIZER, compensation)
        comp.restore_handlers(handlers)
    return workflow


def _coerce_xml_bytes(xml: str | bytes) -> bytes:
    if isinstance(xml, bytes):
        return xml
    return xml.encode("utf-8")


def _service_task_execution_context(
    *,
    tenant_id: str,
    process_instance_id: int | None,
    process_definition_id: int | None,
) -> ServiceTaskContext:
    return ServiceTaskContext(
        tenant_id=tenant_id,
        process_instance_id=process_instance_id,
        process_definition_id=process_definition_id,
    )


def _service_task_script_engine(
    service_task_context: ServiceTaskContext | None,
    session: Session | None,
) -> PythonScriptEngine:
    if service_task_context is None:
        return PythonScriptEngine(environment=_script_environment())
    instance = (
        session.get(ProcessInstanceModel, service_task_context.process_instance_id)
        if session is not None and service_task_context.process_instance_id is not None
        else None
    )
    return _RuntimeServiceTaskScriptEngine(
        tenant_id=service_task_context.tenant_id,
        process_instance_id=service_task_context.process_instance_id,
        process_definition_id=service_task_context.process_definition_id,
        business_key=(
            instance.business_key
            if instance is not None
            and instance.m8f_tenant_id == service_task_context.tenant_id
            else None
        ),
    )


def _service_task_parameter_values(
    *,
    operation_name: str,
    operation_params: Mapping[str, object],
) -> dict[str, object]:
    values: dict[str, object] = {}
    for name, raw_definition in operation_params.items():
        if not isinstance(raw_definition, Mapping):
            raise ServiceTaskExecutionError(
                f"Service task {operation_name!r} parameter {name!r} is not a mapping"
            )
        if "value" not in raw_definition:
            raise ServiceTaskExecutionError(
                "Service task "
                f"{operation_name!r} parameter {name!r} is missing its value"
            )
        values[str(name)] = raw_definition["value"]
    return values


def _service_task_parameter_types(
    operation_params: Mapping[str, object],
) -> dict[str, object]:
    parameter_types: dict[str, object] = {}
    for name, raw_definition in operation_params.items():
        if not isinstance(raw_definition, Mapping):
            continue
        parameter_types[str(name)] = raw_definition.get("type")
    return parameter_types


def _service_task_task_data(task: object) -> dict[str, object] | None:
    merged_task_data: dict[str, object] = {}
    workflow_data = getattr(getattr(task, "workflow", None), "data", None)
    if isinstance(workflow_data, Mapping):
        merged_task_data.update(dict(workflow_data))

    task_data = getattr(task, "data", None)
    if isinstance(task_data, Mapping):
        merged_task_data.update(dict(task_data))

    return {
        key: value
        for key, value in merged_task_data.items()
        if not key.startswith(APPLIED_METADATA_PREFIX)
    } or None
