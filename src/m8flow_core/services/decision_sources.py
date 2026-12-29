#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Host-provided DMN decision sources for Business Rule Tasks.

By default a definition carries one DMN document (``source_dmn_xml``) and the
workflow uses that document as it always has. A host can instead supply
*decision sources*: one entry per decision id, each naming the DMN document
that holds the decision. Any number of documents and any number of decisions
per document are supported.

Sources reach a workflow build in two ways:

* explicitly, as ``decision_sources`` when a definition is imported, and
* through a host-installed :data:`DecisionSourceResolver`, which core asks
  whenever it builds a workflow from a stored definition.

When neither supplies sources, core takes exactly the same path as before.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, cast

from lxml import etree
from sqlalchemy.orm import object_session

from m8flow_core.errors import DecisionResolutionError
from m8flow_core.models.bpmn_process_definition import DECISION_SOURCES_PROPERTY_KEY


@dataclass(frozen=True, slots=True)
class DecisionSource:
    """Where one decision comes from.

    ``dmn_xml`` is the whole DMN document that contains ``decision_id``. Several
    sources may share one document. The remaining fields describe the origin
    for auditing and error messages; core does not interpret them.
    """

    decision_id: str
    dmn_xml: str | bytes
    file_name: str | None = None
    origin: str = "model"
    scope_key: str | None = None
    library_version: int | None = None
    version_tag: str | None = None


@dataclass(frozen=True, slots=True)
class DecisionResolutionContext:
    """What core knows about the definition it is about to build.

    ``session`` is the SQLAlchemy session the definition belongs to, so a
    resolver can read its own rows in the same transaction. It is not scoped
    to a tenant: a resolver's queries must filter by ``tenant_id`` themselves,
    or they can read another tenant's rows. During an import it is the
    import's session, even for the not-yet-stored definition that import
    validation builds. It is ``None`` only for a definition built outside
    both.
    """

    tenant_id: str
    process_definition_id: int | None
    process_model_identifier: str | None
    bpmn_identifier: str | None
    bpmn_version_control_type: str | None
    bpmn_version_control_identifier: str | None
    called_decision_ids: frozenset[str]
    bpmn_xml: str | None = None
    session: Any = field(default=None, compare=False, repr=False)


DecisionSourceResolver = Callable[
    [DecisionResolutionContext],
    Mapping[str, DecisionSource] | None,
]
"""Return the decision sources for a definition, or ``None`` for today's path."""


_DEFAULT_DECISION_SOURCE_RESOLVER: DecisionSourceResolver | None = None
# A scope that sets None disables the default; only an unset scope falls back.
_NO_SCOPE: Any = object()
_ACTIVE_DECISION_SOURCE_RESOLVER: ContextVar[Any] = ContextVar(
    "m8flow_core_decision_source_resolver", default=_NO_SCOPE
)

# Set on a definition object for the duration of its import, so builds that
# run inside the import (signal validation, timer collection) use the sources
# the host passed explicitly. Removed when the import ends. Never persisted.
_IMPORT_SOURCES_ATTRIBUTE = "_m8f_import_decision_sources"
_IMPORT_SESSION_ATTRIBUTE = "_m8f_import_session"


def set_default_decision_source_resolver(
    resolver: DecisionSourceResolver | None,
) -> None:
    """Install (or, with ``None``, remove) the process-wide resolver."""
    global _DEFAULT_DECISION_SOURCE_RESOLVER
    _DEFAULT_DECISION_SOURCE_RESOLVER = resolver


@contextmanager
def decision_source_resolver_scope(
    resolver: DecisionSourceResolver | None,
) -> Iterator[None]:
    """Use ``resolver`` for builds inside this block, overriding the default.

    ``None`` turns decision sources off inside the block, even when a default
    resolver is installed.
    """
    token = _ACTIVE_DECISION_SOURCE_RESOLVER.set(resolver)
    try:
        yield
    finally:
        _ACTIVE_DECISION_SOURCE_RESOLVER.reset(token)


def active_decision_source_resolver() -> DecisionSourceResolver | None:
    scoped = _ACTIVE_DECISION_SOURCE_RESOLVER.get()
    if scoped is _NO_SCOPE:
        return _DEFAULT_DECISION_SOURCE_RESOLVER
    return cast("DecisionSourceResolver | None", scoped)


def called_decision_ids(bpmn_xml: str | bytes | None) -> frozenset[str]:
    """Decision ids named by ``calledDecisionId`` anywhere in ``bpmn_xml``."""
    if not bpmn_xml:
        return frozenset()
    source = bpmn_xml.encode("utf-8") if isinstance(bpmn_xml, str) else bpmn_xml
    try:
        root = etree.fromstring(
            source, parser=etree.XMLParser(resolve_entities=False, no_network=True)
        )
    except etree.XMLSyntaxError:
        return frozenset()
    return decision_ids_in(root)


def decision_ids_in(node: Any) -> frozenset[str]:
    """Decision ids named by ``calledDecisionId`` inside one parsed element."""
    return frozenset(
        text
        for element in node.iter()
        if isinstance(element.tag, str)
        and etree.QName(element).localname == "calledDecisionId"
        and (text := (element.text or "").strip())
    )


def normalize_decision_sources(
    sources: Mapping[str, DecisionSource] | None,
) -> dict[str, DecisionSource] | None:
    """Validate a host-supplied mapping; ``None`` stays ``None``."""
    if sources is None:
        return None
    if not isinstance(sources, Mapping):
        raise DecisionResolutionError("Decision sources must be a mapping")
    normalized: dict[str, DecisionSource] = {}
    for decision_id, source in sources.items():
        if not isinstance(source, DecisionSource):
            raise DecisionResolutionError(
                f"Decision source for {decision_id!r} must be a DecisionSource"
            )
        if (
            not isinstance(source.dmn_xml, (str, bytes, bytearray, memoryview))
            or not source.dmn_xml
        ):
            raise DecisionResolutionError(
                f"Decision source {decision_id!r} has no DMN document"
            )
        if not isinstance(decision_id, str) or not decision_id.strip():
            raise DecisionResolutionError("Decision ids must be non-empty strings")
        if source.decision_id != decision_id:
            raise DecisionResolutionError(
                f"Decision source key {decision_id!r} does not match its "
                f"decision_id {source.decision_id!r}"
            )
        normalized[decision_id] = source
    return normalized


def attach_import_decision_sources(
    definition: Any,
    sources: Mapping[str, DecisionSource] | None,
    *,
    session: Any = None,
) -> None:
    """Give builds during an import the host's explicit sources and session.

    ``session`` is for a definition that is not stored yet (import validation),
    so a resolver still receives the import's session.
    """
    setattr(definition, _IMPORT_SOURCES_ATTRIBUTE, sources)
    if session is not None:
        setattr(definition, _IMPORT_SESSION_ATTRIBUTE, session)


def detach_import_decision_sources(definition: Any) -> None:
    """Remove what :func:`attach_import_decision_sources` set, if anything."""
    for attribute in (_IMPORT_SOURCES_ATTRIBUTE, _IMPORT_SESSION_ATTRIBUTE):
        definition.__dict__.pop(attribute, None)


def decision_sources_for_definition(
    definition: Any,
) -> dict[str, DecisionSource] | None:
    """Sources for a stored definition, or ``None`` to keep today's path.

    A definition imported with decision sources never takes today's path: if no
    resolver is installed, or the resolver returns ``None``, this raises
    :class:`DecisionResolutionError` instead of running its rules as no-ops.
    """
    explicit = getattr(definition, _IMPORT_SOURCES_ATTRIBUTE, None)
    if explicit is not None:
        return normalize_decision_sources(explicit)
    if definition is None:
        return None
    resolver = active_decision_source_resolver()
    if resolver is None:
        require_no_decision_sources(
            definition, "no decision source resolver is installed"
        )
        return None
    called = called_decision_ids(definition.source_bpmn_xml)
    if not called:
        # No Business Rule Task: sources would change nothing.
        return None
    context = DecisionResolutionContext(
        tenant_id=definition.m8f_tenant_id,
        process_definition_id=definition.id,
        process_model_identifier=definition.process_model_identifier,
        bpmn_identifier=definition.bpmn_identifier,
        bpmn_version_control_type=definition.bpmn_version_control_type,
        bpmn_version_control_identifier=definition.bpmn_version_control_identifier,
        called_decision_ids=called,
        bpmn_xml=definition.source_bpmn_xml,
        session=object_session(definition)
        or getattr(definition, _IMPORT_SESSION_ATTRIBUTE, None),
    )
    sources = _call_resolver(resolver, context, f"definition {definition.id!r}")
    if sources is None:
        require_no_decision_sources(definition, "the resolver returned no sources")
    return sources


def resolve_import_decision_sources(
    session: Any,
    *,
    tenant_id: str,
    process_model_identifier: str,
    bpmn_version_control_type: str | None,
    bpmn_version_control_identifier: str | None,
    bpmn_xml: str,
) -> dict[str, DecisionSource] | None:
    """Ask the active resolver for an import that passed no ``decision_sources``.

    Sources a resolver supplies at import are treated like explicit ones: the
    import validates them and records that the definition needs them, so a later
    build without a resolver fails instead of skipping the rules. The definition
    isn't parsed yet, so ``bpmn_identifier`` and ``process_definition_id`` are
    ``None`` in the context.
    """
    resolver = active_decision_source_resolver()
    if resolver is None:
        return None
    called = called_decision_ids(bpmn_xml)
    if not called:
        return None
    context = DecisionResolutionContext(
        tenant_id=tenant_id,
        process_definition_id=None,
        process_model_identifier=process_model_identifier,
        bpmn_identifier=None,
        bpmn_version_control_type=bpmn_version_control_type,
        bpmn_version_control_identifier=bpmn_version_control_identifier,
        called_decision_ids=called,
        bpmn_xml=bpmn_xml,
        session=session,
    )
    return _call_resolver(resolver, context, f"import of {process_model_identifier!r}")


def _call_resolver(
    resolver: DecisionSourceResolver,
    context: DecisionResolutionContext,
    label: str,
) -> dict[str, DecisionSource] | None:
    try:
        result = resolver(context)
    except DecisionResolutionError:
        raise
    except Exception as exc:
        raise DecisionResolutionError(
            f"Decision source resolver failed for {label}: {exc}"
        ) from exc
    return normalize_decision_sources(result)


def require_no_decision_sources(definition: Any, reason: str) -> None:
    """Fail if ``definition`` was imported with decision sources."""
    properties = getattr(definition, "properties_json", None) or {}
    required = properties.get(DECISION_SOURCES_PROPERTY_KEY)
    if required:
        raise DecisionResolutionError(
            f"Definition {definition.id!r} was imported with decision sources for "
            f"{', '.join(required)}, but {reason}"
        )


__all__ = [
    "DecisionResolutionContext",
    "DecisionSource",
    "DecisionSourceResolver",
    "active_decision_source_resolver",
    "attach_import_decision_sources",
    "called_decision_ids",
    "decision_ids_in",
    "decision_source_resolver_scope",
    "decision_sources_for_definition",
    "normalize_decision_sources",
    "require_no_decision_sources",
    "resolve_import_decision_sources",
    "set_default_decision_source_resolver",
]
