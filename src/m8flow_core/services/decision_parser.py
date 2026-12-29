#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Register decisions from several DMN documents on one workflow parser.

Spiff's stock ``add_dmn_str`` registers one decision per document (the first)
and cannot parse a document holding more than one decision. Here each
``<decision>`` gets its own ``DMNParser`` subclass instance, so any number of
documents and decisions work. Decision tables are parsed by Spiff's own
``DMNParser`` methods; nothing is copied or patched, and the resulting task
specs are the standard ``BusinessRuleTask`` with a ``DMNEngine``.

:func:`add_decision_sources` is the only way decision sources reach a parser.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from lxml import etree
from SpiffWorkflow.dmn.parser.DMNParser import DMNParser
from SpiffWorkflow.dmn.specs.model import Decision

from m8flow_core.errors import DecisionResolutionError
from m8flow_core.services.decision_sources import (
    DecisionSource,
    decision_ids_in,
    normalize_decision_sources,
)

_REGISTERED_IDS_ATTRIBUTE = "_m8f_decision_ids"
_REGISTERED_DOCUMENTS_ATTRIBUTE = "_m8f_decision_documents"
_UNSUPPORTED_DECISION_CHILDREN = frozenset({"informationRequirement"})


@dataclass(frozen=True, slots=True)
class DefinitionDecisions:
    """The decisions one definition in a build supplies for its own processes.

    ``documents`` maps each decision id to the DMN document that defines it.
    It is empty for a definition with neither decision sources nor a DMN.
    """

    label: str
    uses_sources: bool = False
    documents: Mapping[str, bytes] = field(default_factory=dict)


class SingleDecisionDmnParser(DMNParser):
    """A ``DMNParser`` bound to one ``<decision>`` element of a document."""

    def __init__(
        self,
        parser: Any,
        node: Any,
        nsmap: Mapping[str, str],
        decision_element: Any,
        filename: str | None = None,
    ) -> None:
        super().__init__(parser, node, nsmap, filename=filename)
        self._decision_element = decision_element

    def parse(self) -> None:
        element = self._decision_element
        decision = Decision(element.attrib["id"], element.attrib.get("name", ""))
        try:
            self._parse_decision_tables(decision, element)
        except DecisionResolutionError:
            raise
        except Exception as exc:
            # Sources can change between import and a later start, so report a
            # bad table as a core error, not SpiffWorkflow's own exception.
            raise DecisionResolutionError(
                f"Decision {decision.id!r}{_in_file(self.filename)} is invalid: {exc!r}"
            ) from exc
        if not decision.decisionTables:
            raise DecisionResolutionError(
                f"Decision {decision.id!r}{_in_file(self.filename)} has no "
                "decision table"
            )
        self.decision = decision

    @property
    def bpmn_id(self) -> str:
        return str(self._decision_element.get("id"))

    def get_name(self) -> str:
        return self._decision_element.get("name") or self.bpmn_id


def registered_decision_ids(parser: Any) -> set[str]:
    """Decision ids registered on ``parser`` through :func:`add_decision_sources`."""
    ids = getattr(parser, _REGISTERED_IDS_ATTRIBUTE, None)
    if ids is None:
        ids = set()
        setattr(parser, _REGISTERED_IDS_ATTRIBUTE, ids)
    return ids


def add_decision_sources(
    parser: Any, sources: Mapping[str, DecisionSource] | None
) -> dict[str, bytes]:
    """Register every decision in ``sources`` on ``parser``.

    With ``sources=None`` this does nothing. The same decision from the same
    document, for example one shared by a parent and its call-activity
    children, is registered once. A decision id already registered from a
    different document (or through the single-DMN path) is an error, as is a
    decision that is missing from its document or is not a plain decision
    table. Returns the document of each decision in ``sources``.
    """
    normalized = normalize_decision_sources(sources)
    if not normalized:
        return {}
    supplied: dict[str, bytes] = {}
    documents: dict[tuple[str | None, bytes], tuple[Any, dict[str, str]]] = {}
    registered = registered_decision_ids(parser)
    documents_by_id: dict[str, bytes] = getattr(
        parser, _REGISTERED_DOCUMENTS_ATTRIBUTE, {}
    )
    setattr(parser, _REGISTERED_DOCUMENTS_ATTRIBUTE, documents_by_id)
    for decision_id, source in normalized.items():
        xml = (
            source.dmn_xml.encode("utf-8")
            if isinstance(source.dmn_xml, str)
            else bytes(source.dmn_xml)
        )
        supplied[decision_id] = xml
        key = (source.file_name, xml)
        if key not in documents:
            documents[key] = _parse_document(parser, xml, source.file_name)
        node, namespaces = documents[key]
        element = _decision_element(node, namespaces, decision_id)
        if element is None:
            raise DecisionResolutionError(
                f"Decision {decision_id!r} is not defined{_in_file(source.file_name)}"
            )
        _reject_unsupported(element, decision_id, source.file_name)
        if decision_id in parser.dmn_parsers:
            if documents_by_id.get(decision_id) != xml:
                raise DecisionResolutionError(
                    f"Decision id {decision_id!r}{_in_file(source.file_name)} is "
                    "defined more than once"
                )
            if isinstance(parser.dmn_parsers[decision_id], SingleDecisionDmnParser):
                registered.add(decision_id)  # the same decision, shared
                continue
            # Loaded from the same document by a single DMN. Spiff's parser
            # can't read a document with several decisions, so bind this one.
        dmn_parser = SingleDecisionDmnParser(
            parser, node, namespaces, element, filename=source.file_name
        )
        parser.dmn_parsers[decision_id] = dmn_parser
        parser.dmn_parsers_by_name[dmn_parser.get_name()] = dmn_parser
        registered.add(decision_id)
        documents_by_id[decision_id] = xml
    return supplied


def add_single_dmn(parser: Any, dmn_xml: bytes, *, filename: str) -> dict[str, bytes]:
    """Load a whole DMN document the single-DMN way, without replacing sources.

    Spiff's ``add_dmn_str`` silently replaces a decision id that is already
    registered. A decision registered by :func:`add_decision_sources`, for
    example by a call-activity child, must not be replaced by a different
    document; the same document is allowed. The document is recorded, so
    decision sources that supply it later share it, in either order. Returns
    the document of the decision it defines.
    """
    registered = registered_decision_ids(parser)
    before = dict(parser.dmn_parsers)
    parser.add_dmn_str(dmn_xml, filename=filename)
    supplied = {
        decision_id: dmn_xml
        for decision_id, dmn_parser in parser.dmn_parsers.items()
        if dmn_parser is not before.get(decision_id)
    }
    documents_by_id: dict[str, bytes] = getattr(
        parser, _REGISTERED_DOCUMENTS_ATTRIBUTE, {}
    )
    setattr(parser, _REGISTERED_DOCUMENTS_ATTRIBUTE, documents_by_id)
    replaced = sorted(
        decision_id
        for decision_id in registered
        if parser.dmn_parsers.get(decision_id) is not before.get(decision_id)
        and documents_by_id.get(decision_id) != dmn_xml
    )
    if replaced:
        raise DecisionResolutionError(
            f"Decision id {', '.join(repr(r) for r in replaced)} in {filename} is "
            "defined more than once"
        )
    # The same document replaced a source's decision: keep the source's parser,
    # which reads one decision of a document with several.
    for decision_id in registered:
        kept = before.get(decision_id)
        if kept is not None and parser.dmn_parsers.get(decision_id) is not kept:
            parser.dmn_parsers[decision_id] = kept
            parser.dmn_parsers_by_name[kept.get_name()] = kept
    for decision_id, dmn_parser in parser.dmn_parsers.items():
        if dmn_parser is not before.get(decision_id):
            documents_by_id[decision_id] = dmn_xml
    return supplied


def require_called_decisions(
    sources: Mapping[str, DecisionSource] | None,
    called: frozenset[str] | set[str],
    *,
    context: str,
) -> None:
    """Fail clearly when a called decision is missing from ``sources``.

    An import uses this for the whole document. A workflow build uses
    :func:`check_decision_ownership`, which covers only what can run.
    """
    missing = sorted(set(called) - set(normalize_decision_sources(sources) or {}))
    if missing:
        raise DecisionResolutionError(
            f"No decision source for {', '.join(repr(m) for m in missing)} ({context})"
        )


def reachable_process_ids(parser: Any, roots: Iterable[str]) -> list[str]:
    """``roots`` and every loaded process they call, directly or not.

    Calls inside embedded subprocesses count. A called process that is not
    loaded is skipped: metadata builds leave external calls unresolved.
    """
    pending = list(roots)
    reached: list[str] = []
    while pending:
        process_id = pending.pop()
        process_parser = parser.get_process_parser(process_id)
        if process_parser is None or process_id in reached:
            continue
        reached.append(process_id)
        pending.extend(process_parser.called_element_ids())
    return reached


def check_decision_ownership(
    parser: Any,
    process_ids: Iterable[str],
    owners: Mapping[str, DefinitionDecisions],
    default_owner: DefinitionDecisions,
) -> None:
    """Fail unless every process gets each decision from its own definition.

    All definitions in a build share one parser, which finds a decision by id
    alone, so one process could run a table that belongs to another. Once any
    definition uses decision sources, every process in ``process_ids`` is
    checked, including those with a single DMN or no DMN at all. Without
    sources nothing is checked and nothing changes.
    """
    if not any(o.uses_sources for o in (default_owner, *owners.values())):
        return
    missing: dict[str, set[str]] = {}
    documents: dict[str, bytes] = {}
    for process_id in process_ids:
        owner = owners.get(process_id, default_owner)
        for decision_id in decision_ids_in(parser.get_process_parser(process_id).node):
            document = owner.documents.get(decision_id)
            if document is None:
                missing.setdefault(owner.label, set()).add(decision_id)
            elif documents.setdefault(decision_id, document) != document:
                raise DecisionResolutionError(
                    f"Decision id {decision_id!r} ({owner.label}) is defined more "
                    "than once, in different DMN documents"
                )
    if missing:
        label, decision_ids = min(missing.items())
        raise DecisionResolutionError(
            f"No decision source for {', '.join(map(repr, sorted(decision_ids)))} "
            f"({label})"
        )
    # A definition's single DMN must run too, even if the parent has no DMN.
    registered_decision_ids(parser).update(documents)


def _parse_document(
    parser: Any, xml: bytes, file_name: str | None
) -> tuple[Any, dict[str, str]]:
    try:
        node = etree.fromstring(
            xml, parser=etree.XMLParser(resolve_entities=False, no_network=True)
        )
    except etree.XMLSyntaxError as exc:
        raise DecisionResolutionError(
            f"DMN document{_in_file(file_name)} is not well-formed XML: {exc}"
        ) from exc
    namespaces = dict(parser.namespaces)
    namespaces.update({k: v for k, v in node.nsmap.items() if k is not None})
    root_namespace = etree.QName(node).namespace
    if root_namespace:
        namespaces["dmn"] = root_namespace
    return node, namespaces


def _decision_element(
    node: Any, namespaces: Mapping[str, str], decision_id: str
) -> Any:
    matches = [
        element
        for element in node.xpath("dmn:decision", namespaces=dict(namespaces))
        if element.get("id") == decision_id
    ]
    if len(matches) > 1:
        raise DecisionResolutionError(
            f"Decision id {decision_id!r} is defined more than once in one DMN document"
        )
    return matches[0] if matches else None


def _reject_unsupported(element: Any, decision_id: str, file_name: str | None) -> None:
    children = {
        etree.QName(child).localname for child in element if isinstance(child.tag, str)
    }
    if children & _UNSUPPORTED_DECISION_CHILDREN:
        raise DecisionResolutionError(
            f"Decision {decision_id!r}{_in_file(file_name)} depends on other "
            "decisions (DRD), which is not supported"
        )
    if "decisionTable" not in children:
        raise DecisionResolutionError(
            f"Decision {decision_id!r}{_in_file(file_name)} is not a decision "
            "table; only decision tables are supported"
        )


def _in_file(file_name: str | None) -> str:
    return f" in {file_name}" if file_name else ""


__all__ = [
    "DefinitionDecisions",
    "SingleDecisionDmnParser",
    "add_decision_sources",
    "add_single_dmn",
    "check_decision_ownership",
    "reachable_process_ids",
    "registered_decision_ids",
    "require_called_decisions",
]
