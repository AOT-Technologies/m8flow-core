#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, cast

from defusedxml import ElementTree
from SpiffWorkflow.bpmn.parser.util import full_tag
from sqlalchemy import select, update
from sqlalchemy.orm import Session

from m8flow_core.errors import ValidationError
from m8flow_core.models.bpmn_process_definition import (
    COLLABORATION_PROPERTY_KEY,
    DECISION_SOURCES_PROPERTY_KEY,
    SOURCE_BPMN_XML_PROPERTY_KEY,
    SOURCE_DMN_XML_PROPERTY_KEY,
    BpmnProcessDefinitionModel,
)
from m8flow_core.models.process_model_bpmn_version import (
    ProcessModelBpmnVersionModel,
)
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.services.authorization import (
    PROCESS_DEFINITION_IMPORT_COMMAND,
    require_command_authorization,
)
from m8flow_core.services.call_activity_mappings import (
    MappedCallActivity,
    MappedCallActivityParser,
)
from m8flow_core.services.collaborations import (
    collaboration_parser_source,
    lock_collaboration_definition,
    read_collaboration,
)
from m8flow_core.services.decision_parser import (
    add_decision_sources,
    require_called_decisions,
)
from m8flow_core.services.decision_sources import (
    DecisionSource,
    attach_import_decision_sources,
    called_decision_ids,
    detach_import_decision_sources,
    normalize_decision_sources,
    resolve_import_decision_sources,
)
from m8flow_core.services.lane_assignment import (
    enroll_definition_lane_owners,
    validate_initiator_lanes,
)
from m8flow_core.services.manual_task_retries import manual_retry_limits
from m8flow_core.services.message_model import BPMN, validate_message_bpmn
from m8flow_core.services.tenant_users import ensure_user_belongs_to_tenant
from m8flow_core.services.workflow_runtime import (
    _collect_timer_start_payloads_for_definition,
    _RuntimeSpiffBpmnParser,
    _sync_timer_start_scheduler_jobs_for_definition,
)


def import_bpmn_process_definition(
    session: Session,
    *,
    tenant_id: str,
    bpmn_identifier: str,
    source_bpmn_xml: str | bytes,
    user_id: int,
    source_dmn_xml: str | bytes | None = None,
    bpmn_name: str | None = None,
    properties_json: Mapping[str, Any] | None = None,
    bpmn_version_control_type: str | None = None,
    bpmn_version_control_identifier: str | None = None,
    process_xml_digest: str | None = None,
    created_at: datetime | None = None,
    updated_at: datetime | None = None,
    activate_signal_starts: bool = True,
    decision_sources: Mapping[str, DecisionSource] | None = None,
) -> BpmnProcessDefinitionModel:
    decision_sources = normalize_decision_sources(decision_sources)
    ensure_user_belongs_to_tenant(
        session,
        tenant_id=tenant_id,
        user_id=user_id,
    )
    require_command_authorization(
        session,
        tenant_id=tenant_id,
        actor_user_id=user_id,
        command_key=PROCESS_DEFINITION_IMPORT_COMMAND,
        resource_type="process_definition",
        resource_id=bpmn_identifier,
    )
    source_bpmn_xml_text = _coerce_xml_text(source_bpmn_xml)
    source_dmn_xml_text = (
        _coerce_xml_text(source_dmn_xml) if source_dmn_xml is not None else None
    )
    if decision_sources is None:
        # A resolver may supply the sources instead. Treat them as explicit, so
        # they are validated now and the definition is marked as needing them.
        decision_sources = resolve_import_decision_sources(
            session,
            tenant_id=tenant_id,
            process_model_identifier=bpmn_identifier,
            bpmn_version_control_type=bpmn_version_control_type,
            bpmn_version_control_identifier=bpmn_version_control_identifier,
            bpmn_xml=source_bpmn_xml_text,
        )
    source_bytes = source_bpmn_xml_text.encode("utf-8")
    manual_retry_limits(source_bpmn_xml_text)
    collaboration = read_collaboration(source_bytes)
    if (
        collaboration is not None
        and "receiveTask" in source_bpmn_xml_text
        and next(ElementTree.fromstring(source_bytes).iter(BPMN + "receiveTask"), None)
        is not None
    ):
        raise ValidationError(
            "External Receive Task messages require a single-process definition"
        )
    parser_source = (
        collaboration_parser_source(source_bytes) if collaboration else source_bytes
    )
    if (
        "messageEventDefinition" in source_bpmn_xml_text
        or "correlation" in source_bpmn_xml_text
        or "receiveTask" in source_bpmn_xml_text
    ):
        validate_message_bpmn(source_bpmn_xml_text)
    participant_ids = collaboration["executable_process_ids"] if collaboration else None
    process_ids = _validate_bpmn_source(
        bpmn_xml=parser_source,
        dmn_xml_text=source_dmn_xml_text,
        participant_ids=participant_ids,
        decision_sources=decision_sources,
    )
    if collaboration is None and len(process_ids) != 1:
        raise ValidationError(
            "A BPMN file must contain one executable process or a collaboration"
        )
    actual_digest = _hash_text(source_bpmn_xml_text)

    from m8flow_core.services.signal_registry import (
        MANAGED_SIGNAL_STARTS,
        validate_signal_source,
    )

    for process_id in participant_ids or process_ids:
        validate_signal_source(
            source_bpmn_xml_text,
            source_dmn_xml_text,
            process_id,
            collaboration=collaboration,
            decision_sources=decision_sources,
        )
    resolved_process_xml_digest = (
        process_xml_digest if process_xml_digest is not None else actual_digest
    )
    resolved_process_definition_identifier = (
        collaboration["id"] if collaboration else process_ids[0]
    )

    definition = session.scalar(
        select(BpmnProcessDefinitionModel)
        .where(
            BpmnProcessDefinitionModel.m8f_tenant_id == tenant_id,
            BpmnProcessDefinitionModel.process_xml_digest
            == resolved_process_xml_digest,
        )
        .execution_options(populate_existing=True)
    )
    effective_source_dmn_xml_text = (
        source_dmn_xml_text
        if source_dmn_xml_text is not None
        else definition.source_dmn_xml
        if definition is not None
        else None
    )

    validation_properties: dict[str, Any] = {
        SOURCE_BPMN_XML_PROPERTY_KEY: source_bpmn_xml_text
    }
    if effective_source_dmn_xml_text is not None:
        validation_properties[SOURCE_DMN_XML_PROPERTY_KEY] = (
            effective_source_dmn_xml_text
        )
    if collaboration is not None:
        validation_properties[COLLABORATION_PROPERTY_KEY] = collaboration
    validation_definition = BpmnProcessDefinitionModel(
        m8f_tenant_id=tenant_id,
        process_xml_digest=resolved_process_xml_digest,
        bpmn_identifier=resolved_process_definition_identifier,
        process_model_identifier=bpmn_identifier,
        bpmn_version_control_type=bpmn_version_control_type,
        bpmn_version_control_identifier=bpmn_version_control_identifier,
        properties_json=validation_properties,
    )
    # The timer preflight builds the workflow, so it needs the same decision
    # sources (and, for a resolver, the session) as every later build.
    attach_import_decision_sources(
        validation_definition, decision_sources, session=session
    )
    # Preflight timer starts through the runtime before any import state changes.
    # Reuse these payloads when synchronizing jobs below so import and runtime
    # interpret expressions with the same Spiff evaluator and timer handlers.
    try:
        timer_start_payloads = _collect_timer_start_payloads_for_definition(
            validation_definition
        )
    except ValidationError:
        raise
    except Exception as exc:
        raise ValidationError(f"BPMN process definition is invalid: {exc}") from exc

    if collaboration is not None:
        # Serialize the first import, before a deployment row exists.
        session.execute(
            update(M8flowTenantModel)
            .where(M8flowTenantModel.id == tenant_id)
            .values(id=M8flowTenantModel.id)
            .execution_options(synchronize_session=False)
        )

    if definition is not None and (collaboration or definition.collaboration_metadata):
        lock_collaboration_definition(session, definition)
        if (
            collaboration is None
            or definition.collaboration_metadata is None
            or definition.source_bpmn_xml != source_bpmn_xml_text
            or definition.process_model_identifier != bpmn_identifier
            or (
                source_dmn_xml is not None
                and definition.source_dmn_xml != source_dmn_xml_text
            )
        ):
            raise ValidationError(
                "Import conflicts with an existing collaboration version"
            )
    from m8flow_core.services.task_variable_search import FIELDS, read_declarations

    prior_searchable = (
        definition.properties_json.get(FIELDS)
        if definition is not None and definition.source_bpmn_xml == source_bpmn_xml_text
        else None
    )
    # Read before host properties replace the stored ones, which would drop it.
    needed_decision_sources = (
        definition is not None
        and DECISION_SOURCES_PROPERTY_KEY in (definition.properties_json or {})
    )
    resolved_properties_json = dict(properties_json or {})
    resolved_properties_json.pop(FIELDS, None)
    resolved_properties_json.pop(COLLABORATION_PROPERTY_KEY, None)
    # Core owns the marker; a host can't set or clear it through properties.
    resolved_properties_json.pop(DECISION_SOURCES_PROPERTY_KEY, None)
    effective_properties_json = (
        resolved_properties_json
        if properties_json is not None or definition is None
        else dict(definition.properties_json or {})
    )
    validate_initiator_lanes(
        effective_properties_json,
        bpmn_lane_names=_bpmn_lane_names(source_bpmn_xml_text),
    )

    is_new_definition = definition is None
    if definition is None:
        definition = BpmnProcessDefinitionModel(
            m8f_tenant_id=tenant_id,
            process_xml_digest=resolved_process_xml_digest,
            bpmn_identifier=resolved_process_definition_identifier,
            bpmn_name=bpmn_name,
            properties_json=resolved_properties_json,
            bpmn_version_control_type=bpmn_version_control_type,
            bpmn_version_control_identifier=bpmn_version_control_identifier,
            created_at=created_at,
            updated_at=(updated_at if updated_at is not None else created_at),
        )
    else:
        definition.process_xml_digest = resolved_process_xml_digest
        definition.bpmn_identifier = resolved_process_definition_identifier
        if bpmn_name is not None:
            definition.bpmn_name = bpmn_name
        if properties_json is not None:
            definition.properties_json = resolved_properties_json
        definition.source_bpmn_xml = source_bpmn_xml_text
        if source_dmn_xml is not None:
            definition.source_dmn_xml = source_dmn_xml_text
        if bpmn_version_control_type is not None:
            definition.bpmn_version_control_type = bpmn_version_control_type
        if bpmn_version_control_identifier is not None:
            definition.bpmn_version_control_identifier = bpmn_version_control_identifier
        if created_at is not None:
            definition.created_at = created_at
        if updated_at is not None:
            definition.updated_at = updated_at
        elif created_at is not None:
            definition.updated_at = created_at
    definition.process_model_identifier = bpmn_identifier
    attach_import_decision_sources(definition, decision_sources)
    # Builds inside the import use the host's explicit sources. Detach them
    # afterwards: the session's identity map returns this same object to later
    # queries, which must ask the resolver instead.
    try:
        if (
            not activate_signal_starts
            or MANAGED_SIGNAL_STARTS in definition.properties_json
        ):
            definition.properties_json = {
                **definition.properties_json,
                MANAGED_SIGNAL_STARTS: not activate_signal_starts,
            }
        definition.source_bpmn_xml = source_bpmn_xml_text
        if source_dmn_xml is not None:
            definition.source_dmn_xml = source_dmn_xml_text
        if collaboration is not None:
            definition.properties_json = {
                **definition.properties_json,
                COLLABORATION_PROPERTY_KEY: collaboration,
            }
        # Record that this definition needs decision sources, so a later build
        # without a resolver fails instead of running its rules as no-ops. Only
        # a re-import with a single source_dmn_xml returns it to today's path.
        # Any other re-import keeps what the definition had, whether or not it
        # passes properties_json, and from a process with or without a resolver.
        needs_decision_sources = decision_sources is not None or (
            needed_decision_sources and source_dmn_xml is None
        )
        properties = {
            key: value
            for key, value in definition.properties_json.items()
            if key != DECISION_SOURCES_PROPERTY_KEY
        }
        if needs_decision_sources:
            properties[DECISION_SOURCES_PROPERTY_KEY] = sorted(
                called_decision_ids(source_bpmn_xml_text)
            )
        if properties != definition.properties_json:
            definition.properties_json = properties

        searchable = (
            prior_searchable
            if prior_searchable is not None
            else read_declarations(source_bpmn_xml_text)
        )
        if (
            searchable
            or FIELDS in definition.properties_json
            or prior_searchable is not None
        ):
            definition.properties_json = {
                **definition.properties_json,
                FIELDS: searchable,
            }

        if is_new_definition:
            session.add(definition)
        session.flush()
        snapshot_timestamp = (
            updated_at
            if updated_at is not None
            else created_at
            if created_at is not None
            else datetime.now(UTC)
        )
        _ensure_bpmn_version_snapshot(
            session,
            tenant_id=tenant_id,
            process_model_identifier=bpmn_identifier,
            bpmn_xml_text=source_bpmn_xml_text,
            occurred_at=snapshot_timestamp,
        )
        if collaboration is None or is_new_definition:
            _sync_timer_start_scheduler_jobs_for_definition(
                session,
                process_definition=definition,
                occurred_at=snapshot_timestamp,
                timer_start_payloads=timer_start_payloads,
            )

        from m8flow_core.services.signal_registry import (
            _ensure_registry,
            sync_definition_signals,
        )

        _ensure_registry(session, tenant_id, snapshot_timestamp)
        sync_definition_signals(session, definition, snapshot_timestamp)
        from m8flow_core.services.conditional_starts import (
            sync_definition_conditional_starts,
        )

        try:
            sync_definition_conditional_starts(session, definition, snapshot_timestamp)
        except ValidationError:
            raise
        except Exception as exc:
            raise ValidationError(f"Invalid conditional start: {exc}") from exc
        enroll_definition_lane_owners(
            session,
            tenant_id=tenant_id,
            properties_json=effective_properties_json,
        )
        return definition
    finally:
        detach_import_decision_sources(definition)


def _hash_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _coerce_xml_text(xml: str | bytes) -> str:
    if isinstance(xml, bytes):
        try:
            return xml.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValidationError("BPMN and DMN source must use UTF-8") from exc
    return xml


def _bpmn_lane_names(bpmn_xml_text: str) -> list[str]:
    """Return the ``name`` of every lane element in the BPMN source."""
    root = ElementTree.fromstring(bpmn_xml_text.encode("utf-8"))
    return [
        element.get("name") or ""
        for element in root.iter()
        if isinstance(element.tag, str) and element.tag.rsplit("}", 1)[-1] == "lane"
    ]


def _ensure_bpmn_version_snapshot(
    session: Session,
    *,
    tenant_id: str,
    process_model_identifier: str,
    bpmn_xml_text: str,
    occurred_at: datetime,
) -> None:
    bpmn_xml_hash = _hash_text(bpmn_xml_text)
    snapshot = session.scalar(
        select(ProcessModelBpmnVersionModel).where(
            ProcessModelBpmnVersionModel.m8f_tenant_id == tenant_id,
            ProcessModelBpmnVersionModel.process_model_identifier
            == process_model_identifier,
            ProcessModelBpmnVersionModel.bpmn_xml_hash == bpmn_xml_hash,
        )
    )
    if snapshot is None:
        session.add(
            ProcessModelBpmnVersionModel(
                m8f_tenant_id=tenant_id,
                process_model_identifier=process_model_identifier,
                bpmn_xml_hash=bpmn_xml_hash,
                bpmn_xml_file_contents=bpmn_xml_text,
                created_at=occurred_at,
            )
        )
        session.flush()


class _ImportCallActivityParser(MappedCallActivityParser):
    """Parse a call activity whose called process is in another definition.

    Import has no call-activity resolver, so a child defined elsewhere can't be
    found. The child is checked when it is resolved at run time; a child in the
    same document still has its mappings checked here.
    """

    def create_task(self) -> MappedCallActivity:
        if self.process_parser.parser.get_process_parser(
            self.node.get("calledElement")
        ):
            return super().create_task()
        return cast(
            MappedCallActivity, super(MappedCallActivityParser, self).create_task()
        )


class _ImportValidationParser(_RuntimeSpiffBpmnParser):
    """Validation parser for the full parse that decision sources require."""

    OVERRIDE_PARSER_CLASSES = {
        **_RuntimeSpiffBpmnParser.OVERRIDE_PARSER_CLASSES,
        full_tag("callActivity"): (_ImportCallActivityParser, MappedCallActivity),
    }


def _validate_bpmn_source(
    *,
    bpmn_xml: bytes,
    dmn_xml_text: str | None,
    participant_ids: list[str] | None,
    decision_sources: Mapping[str, DecisionSource] | None = None,
) -> list[str]:
    """Parse the BPMN (and optional DMN) source to verify it is well-formed.

    Catches malformed XML, missing executable processes, and DMN parse errors at
    import time, instead of letting them surface during workflow execution.
    """
    parser_class = (
        _RuntimeSpiffBpmnParser if decision_sources is None else _ImportValidationParser
    )
    parser = parser_class(
        validator=None,
        use_noop_dmn_engine=dmn_xml_text is None and decision_sources is None,
        manage_external_messages=participant_ids is None,
    )
    declared_process_ids: list[str] | None = None
    try:
        parser.add_bpmn_str(
            bpmn_xml,
            filename="import-validation.bpmn",
        )
        if decision_sources is not None:
            add_decision_sources(parser, decision_sources)
            require_called_decisions(
                parser, called_decision_ids(bpmn_xml), context="import"
            )
        elif dmn_xml_text is not None:
            parser.add_dmn_str(
                dmn_xml_text.encode("utf-8"),
                filename="import-validation.dmn",
            )
        for process_id in participant_ids or ():
            parser.get_spec(process_id)
        if decision_sources is not None and participant_ids is None:
            # Decision sources are new: parse every process fully so a broken
            # decision table fails the import, not the first start. Take the
            # ids first: get_spec registers each embedded subProcess as a
            # process parser, so get_process_ids() grows as specs are parsed.
            declared_process_ids = list(parser.get_process_ids())
            for process_id in declared_process_ids:
                parser.get_spec(process_id)
    except ValidationError:
        raise
    except Exception as exc:
        raise ValidationError(f"BPMN/DMN source is not parseable: {exc}") from exc

    try:
        process_ids = (
            declared_process_ids
            if declared_process_ids is not None
            else parser.get_process_ids()
        )
    except Exception as exc:
        raise ValidationError(
            f"BPMN source does not declare any usable process: {exc}"
        ) from exc

    if not process_ids:
        raise ValidationError("BPMN source does not contain any executable processes")
    if parser.has_compensation:
        try:
            for process_id in [*process_ids, *parser.compensation_handlers.values()]:
                parser.get_spec(process_id)
                parser.get_subprocess_specs(process_id)
        except Exception as exc:
            raise ValidationError(
                f"Compensation BPMN specs are not parseable: {exc}"
            ) from exc
    return list(process_ids)
