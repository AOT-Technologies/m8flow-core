#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Read the supported context-based correlation declarations from BPMN."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from lxml import etree

from m8flow_core.errors import ValidationError
from m8flow_core.services.correlation_expressions import (
    CorrelationExpression,
    CorrelationPaths,
    python_expression,
)

BPMN = "{http://www.omg.org/spec/BPMN/20100524/MODEL}"
SPIFF = "{http://spiffworkflow.org/bpmn/schema/1.0/core}"
_XPATH = "http://www.w3.org/1999/XPath"
_CATCH_TAGS = {
    BPMN + "intermediateCatchEvent",
    BPMN + "boundaryEvent",
    BPMN + "startEvent",
}
_FIELD_PATH = re.compile(r"(?:\./)?[A-Za-z_][\w.-]*(?:/[A-Za-z_][\w.-]*)*", re.ASCII)


@dataclass(frozen=True, slots=True)
class MessageCatch:
    name: str
    property_paths: CorrelationPaths
    binding_paths: CorrelationPaths
    message_var: str | None


def _ref(node: etree._Element, value: str | None) -> str:
    if not value or not value.strip():
        raise ValidationError("A BPMN message correlation reference is missing")
    prefix, separator, identifier = value.strip().rpartition(":")
    if separator and (
        prefix not in node.nsmap
        or node.nsmap[prefix] != node.getroottree().getroot().get("targetNamespace")
    ):
        raise ValidationError(f"Unresolved BPMN message reference {value!r}")
    return identifier


def _label(node: etree._Element) -> str:
    """Name a modeler sees on the element, or its ID when it has no name."""
    return " ".join((node.get("name") or "").split()) or node.get("id") or ""


def _path(node: etree._Element, tag: str) -> CorrelationExpression:
    expressions = node.findall(BPMN + tag)
    if len(expressions) != 1:
        raise ValidationError(f"BPMN message correlation requires one {tag}")
    expression = expressions[0]
    default_language = node.getroottree().getroot().get("expressionLanguage", _XPATH)
    value = (expression.text or "").strip()
    language = expression.get("language", default_language)
    if language == "python" and not len(expression):
        return python_expression(value)
    if len(expression) or language != _XPATH or not _FIELD_PATH.fullmatch(value):
        raise ValidationError(f"BPMN message {tag} must be a relative field path")
    return value.removeprefix("./")


def _index(nodes: list[etree._Element]) -> dict[str, etree._Element]:
    indexed: dict[str, etree._Element] = {}
    for node in nodes:
        identifier = node.get("id")
        if not identifier or identifier in indexed:
            raise ValidationError("BPMN message declarations require unique IDs")
        indexed[identifier] = node
    return indexed


def _subscriptions(
    root: etree._Element,
    process: etree._Element,
    properties: dict[str, CorrelationPaths],
) -> list[tuple[str, CorrelationPaths]]:
    keys: list[etree._Element] = []
    for collaboration in root.findall(BPMN + "collaboration"):
        if any(
            participant.get("processRef")
            and _ref(participant, participant.get("processRef")) == process.get("id")
            for participant in collaboration.findall(BPMN + "participant")
        ):
            keys.extend(collaboration.findall(BPMN + "correlationKey"))
    indexed_keys = _index(keys)
    subscriptions = []
    used_keys = set()
    for subscription in process.findall(BPMN + "correlationSubscription"):
        key_id = _ref(subscription, subscription.get("correlationKeyRef"))
        key = indexed_keys.get(key_id)
        if key is None or key_id in used_keys:
            raise ValidationError(
                f"BPMN correlation key {key_id!r} is missing or duplicated"
            )
        used_keys.add(key_id)
        refs = [
            _ref(ref, ref.text) for ref in key.findall(BPMN + "correlationPropertyRef")
        ]
        bindings: CorrelationPaths = {}
        for binding in subscription.findall(BPMN + "correlationPropertyBinding"):
            prop = _ref(binding, binding.get("correlationPropertyRef"))
            if prop in bindings:
                raise ValidationError(
                    f"Duplicate BPMN correlation property binding {prop!r}"
                )
            bindings[prop] = _path(binding, "dataPath")
        if (
            not refs
            or len(refs) != len(set(refs))
            or set(refs) != bindings.keys()
            or not bindings.keys() <= properties.keys()
        ):
            raise ValidationError(
                f"BPMN correlation key {key_id!r} requires complete bindings"
            )
        subscriptions.append((key_id, bindings))
    return subscriptions


def compile_message_catches(
    root: etree._Element,
) -> dict[tuple[str, str], MessageCatch]:
    parents = {
        "correlationProperty": {"definitions"},
        "correlationKey": {"collaboration", "conversation"},
        "correlationPropertyRef": {"correlationKey"},
        "correlationPropertyRetrievalExpression": {"correlationProperty"},
        "correlationSubscription": {"process"},
        "correlationPropertyBinding": {"correlationSubscription"},
    }
    for name, allowed in parents.items():
        for node in root.iter(BPMN + name):
            parent = node.getparent()
            if parent is None or parent.tag not in {BPMN + tag for tag in allowed}:
                if name == "correlationPropertyBinding":
                    raise ValidationError(
                        "A BPMN correlation property binding requires "
                        "a correlation subscription"
                    )
                raise ValidationError(f"Invalid BPMN correlation placement: {name}")
    _index(
        [
            node
            for node in root.iter()
            if node.tag
            in {BPMN + "message", BPMN + "correlationProperty", BPMN + "correlationKey"}
        ]
    )
    # A non-executable process never runs, so its message setup is ignored.
    ignored = {
        process
        for process in root.findall(BPMN + "process")
        if process.get("isExecutable") in {"false", "0"}
    }
    events = [
        event
        for tag in ("messageEventDefinition", "receiveTask")
        for event in root.iter(BPMN + tag)
        if ignored.isdisjoint(event.iterancestors(BPMN + "process"))
    ]
    # Collaboration throws and starts are routed by the modeled Message Flow.
    # Ordinary models keep their existing external-catch restrictions.
    from m8flow_core.services.collaborations import read_collaboration

    executable = root.findall(BPMN + "process")
    collaboration = (
        read_collaboration(etree.tostring(root))
        if sum(p.get("isExecutable") in {"true", "1"} for p in executable) > 1
        else None
    )
    modeled_catches = {
        flow["target_ref"]
        for flow in (collaboration["message_flows"] if collaboration else ())
        if flow["target_kind"] == "catch"
    }

    message_nodes = root.findall(BPMN + "message")
    messages = _index(message_nodes)
    properties: dict[str, CorrelationPaths] = {}
    for identifier, node in _index(root.findall(BPMN + "correlationProperty")).items():
        paths: CorrelationPaths = {}
        for retrieval in node.findall(BPMN + "correlationPropertyRetrievalExpression"):
            message_ref = _ref(retrieval, retrieval.get("messageRef"))
            if message_ref not in messages or message_ref in paths:
                raise ValidationError(
                    f"Invalid BPMN correlation retrieval for {message_ref!r}"
                )
            paths[message_ref] = _path(retrieval, "messagePath")
        if not paths:
            raise ValidationError(
                f"BPMN correlation property {identifier!r} requires a retrieval"
            )
        properties[identifier] = paths
    correlated_messages = {
        message_ref for paths in properties.values() for message_ref in paths
    }

    # Validate declarations even when a particular receiver never uses them.
    declaration_keys = [
        key
        for collab in root.findall(BPMN + "collaboration")
        for key in collab.findall(BPMN + "correlationKey")
    ]
    for key in _index(declaration_keys).values():
        refs = [
            _ref(ref, ref.text) for ref in key.findall(BPMN + "correlationPropertyRef")
        ]
        if (
            not refs
            or len(refs) != len(set(refs))
            or not set(refs) <= properties.keys()
        ):
            raise ValidationError(
                "BPMN correlation key requires valid unique properties"
            )
    process_subscriptions = {
        process.get("id"): _subscriptions(root, process, properties)
        for process in root.findall(BPMN + "process")
        if process not in ignored
    }
    catches: dict[tuple[str, str], MessageCatch] = {}
    gateways = {item.get("id") for item in root.iter(BPMN + "eventBasedGateway")}
    gateway_targets = {
        _ref(flow, flow.get("targetRef"))
        for flow in root.iter(BPMN + "sequenceFlow")
        if flow.get("sourceRef") and _ref(flow, flow.get("sourceRef")) in gateways
    }
    for event in events:
        is_receive = event.tag == BPMN + "receiveTask"
        catch = event if is_receive else event.getparent()
        if is_receive and event.get("instantiate", "false").strip().lower() not in {
            "false",
            "0",
        }:
            raise ValidationError("Instantiating Receive Tasks are not supported")
        if (
            collaboration
            and catch is not None
            and catch.tag in {BPMN + "intermediateThrowEvent", BPMN + "endEvent"}
        ):
            continue
        if catch is None or (not is_receive and catch.tag not in _CATCH_TAGS):
            label = _label(catch) if catch is not None else ""
            raise ValidationError(
                f"Message event '{label}' is not supported. Message events are "
                "supported only as Intermediate Catch Events, Boundary Events "
                "and event subprocess Start Events"
            )
        container = catch.getparent()
        is_esp_start = catch.tag == BPMN + "startEvent"
        if (
            is_esp_start
            and not collaboration
            and (
                container is None
                or container.tag != BPMN + "subProcess"
                or container.get("triggeredByEvent") not in {"true", "1"}
            )
        ):
            raise ValidationError(
                "Message Start Events are supported only in event subprocesses"
            )
        if catch.tag == BPMN + "boundaryEvent" and not any(
            sibling.get("id") == _ref(catch, catch.get("attachedToRef"))
            for sibling in container
        ):
            raise ValidationError(
                "A Message Boundary Event must be attached to an activity in its scope"
            )
        event_elements = [
            child
            for child in catch
            if isinstance(child.tag, str)
            and (
                child.tag.endswith("EventDefinition")
                or child.tag == BPMN + "eventDefinitionRef"
            )
        ]
        if is_receive and catch.get("id") in gateway_targets:
            raise ValidationError("Event-based gateways cannot target a Receive Task")
        if (
            catch.get("id") in gateway_targets
            and catch.get("id") not in modeled_catches
        ):
            raise ValidationError(
                "Event-based gateways cannot target a Message Catch Event "
                "without a modeled collaboration Message Flow"
            )
        if (is_receive and event_elements) or (
            not is_receive and len(event_elements) != 1
        ):
            raise ValidationError(
                "A Message Catch Event must have a single event definition"
            )
        # An event subprocess start belongs to the scope that contains it.
        scope = (
            container.getparent()
            if is_esp_start
            and container is not None
            and container.tag == BPMN + "subProcess"
            else container
        )
        while scope is not None and scope.tag == BPMN + "subProcess":
            if scope.get("triggeredByEvent") in {"true", "1"}:
                raise ValidationError(
                    "Message catches require an ordinary process scope"
                )
            scope = scope.getparent()
        if scope is None or scope.tag != BPMN + "process":
            raise ValidationError("Message catches require an ordinary process scope")
        if is_receive and scope.find(BPMN + "startEvent") is None:
            raise ValidationError(
                "A process with a Receive Task requires a Start Event"
            )
        process_id, catch_id = scope.get("id"), catch.get("id")
        if not process_id or not catch_id or (process_id, catch_id) in catches:
            raise ValidationError("Message catches require unique BPMN IDs")
        if not is_receive and not (event.get("messageRef") or "").strip():
            raise ValidationError(
                f"Message event '{_label(catch)}' has no message; select one"
            )
        message_ref = _ref(event, event.get("messageRef"))
        message = messages.get(message_ref)
        if message is None:
            raise ValidationError(f"Unknown BPMN message {message_ref!r}")
        name = message.get("name")
        if name is None or not name.strip() or len(name) > 255:
            raise ValidationError("Message Catch Events require a named BPMN message")
        if process_id not in process_subscriptions:
            process_subscriptions[process_id] = _subscriptions(root, scope, properties)
        keys = []
        for key_id, bindings in process_subscriptions[process_id]:
            retrieval_count = sum(message_ref in properties[prop] for prop in bindings)
            if retrieval_count == len(bindings):
                keys.append(bindings)
            elif collaboration and retrieval_count:
                raise ValidationError(
                    f"Message catch {catch_id!r} requires retrievals for all "
                    f"properties of BPMN correlation key {key_id!r}"
                )
        if not keys:
            # No key is fine; a key that is only partly declared is a mistake.
            if not collaboration and message_ref in correlated_messages:
                kind = "Receive task" if is_receive else "Message catch"
                raise ValidationError(
                    f"{kind} {catch_id!r} requires complete "
                    "correlation declarations, including a subscription with "
                    "bindings for the message's correlation key"
                )
            keys = [{}]
        if len(keys) != 1:
            raise ValidationError(
                f"Message catch {catch_id!r} requires one complete correlation key"
            )
        bindings = keys[0]
        message_var = event.findtext(f".//{SPIFF}messageVariable") or message.findtext(
            f".//{SPIFF}messageVariable"
        )
        catches[(process_id, catch_id)] = MessageCatch(
            name,
            {prop: properties[prop][message_ref] for prop in bindings},
            bindings,
            message_var,
        )
    return catches


def read_message_catches(
    source_bpmn_xml: str | bytes,
) -> dict[tuple[str, str], MessageCatch]:
    if isinstance(source_bpmn_xml, str):
        source_bpmn_xml = source_bpmn_xml.encode("utf-8")
    try:
        root = etree.fromstring(
            source_bpmn_xml,
            parser=etree.XMLParser(resolve_entities=False, no_network=True),
        )
    except (etree.XMLSyntaxError, ValueError) as exc:
        raise ValidationError("BPMN XML is malformed") from exc
    if root.getroottree().docinfo.doctype:
        raise ValidationError("BPMN XML must not contain a DOCTYPE")
    return compile_message_catches(root)


def validate_message_bpmn(source_bpmn_xml: str | bytes) -> None:
    """Validate supported Message Catch Events, Receive Tasks and correlation.

    The message setup of a non-executable process is ignored.
    """
    read_message_catches(source_bpmn_xml)


def message_catch_for_node(
    catches: dict[tuple[str, str], MessageCatch],
    node: Any,
) -> MessageCatch | None:
    process = next(node.iterancestors(BPMN + "process"), None)
    if process is None:
        return None
    return catches.get((process.get("id"), node.get("id")))
