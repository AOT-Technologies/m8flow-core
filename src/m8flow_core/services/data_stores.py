#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Public persistence contract and instance-local BPMN data-store adapters."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Protocol

from defusedxml import ElementTree
from SpiffWorkflow.bpmn.specs.data_spec import BpmnDataStoreSpecification
from sqlalchemy.orm import Session

from m8flow_core.errors import (
    DataStoreConflictError,
    DataStoreExecutionError,
    ValidationError,
)

_BPMN = "{http://www.omg.org/spec/BPMN/20100524/MODEL}"
_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_.-]{0,254}$")
_OBSERVED = "m8f_data_store_versions"
_DONE = "m8f_data_store_outputs_written"


@dataclass(frozen=True, slots=True)
class DataStoreContext:
    tenant_id: str
    store_key: str
    session: Session
    process_instance_id: int | None = None
    process_definition_id: int | None = None
    task_guid: str | None = None


@dataclass(frozen=True, slots=True)
class DataStoreSnapshot:
    value: Any
    version: int


class DataStoreProvider(Protocol):
    """Persist documents through ``context.session`` and its current transaction.

    Reads and writes must use the supplied SQLAlchemy session. Writes must
    participate in its active transaction and savepoint; do not use independent
    sessions, connections, or external stores, and never commit or roll back
    within a provider. The core's savepoint can roll back all task outputs only
    when every provider write participates in that same transaction.
    """

    def read(self, context: DataStoreContext) -> DataStoreSnapshot:
        """Read the tenant's document and revision, or return an empty revision zero."""

    def write(
        self, context: DataStoreContext, value: Any, expected_version: int
    ) -> DataStoreSnapshot:
        """Write atomically on a matching revision and return a greater revision.

        Use ``context.session`` within the core's active output savepoint,
        without committing or rolling back. Raise a conflict when the expected
        revision does not match.
        """


DataStoreProviderFactory = Callable[[], DataStoreProvider]
_default_factory: DataStoreProviderFactory | None = None
_active_factory: ContextVar[DataStoreProviderFactory | None] = ContextVar(
    "data_store_provider", default=None
)


def set_default_data_store_provider_factory(factory: DataStoreProviderFactory) -> None:
    global _default_factory
    _default_factory = factory


@contextmanager
def data_store_provider_scope(provider: DataStoreProvider) -> Iterator[None]:
    token = _active_factory.set(lambda: provider)
    try:
        yield
    finally:
        _active_factory.reset(token)


def _provider() -> DataStoreProvider:
    factory = _active_factory.get() or _default_factory
    if factory is None:
        raise ValidationError("No persistent Data Store provider is registered")
    return factory()


def json_document(value: Any) -> Any:
    """Copy strictly JSON-compatible documents without coercing keys or types."""

    def check(item: Any) -> None:
        if item is None or type(item) in (str, bool, int, float):
            return
        if type(item) is list:
            for child in item:
                check(child)
            return
        if type(item) is dict and all(type(key) is str for key in item):
            for child in item.values():
                check(child)
            return
        raise ValueError("not JSON")

    try:
        check(value)
        return json.loads(json.dumps(value, allow_nan=False))
    except (TypeError, ValueError, RecursionError, OverflowError) as exc:
        raise DataStoreExecutionError(
            "Data Store value must be a JSON-compatible document"
        ) from exc


def _revision(version: int) -> int:
    if type(version) is not int or version < 0:
        raise DataStoreExecutionError(
            "Data Store revision must be a non-negative integer"
        )
    return version


def validate_data_store_bpmn(source: str | bytes) -> None:
    """Validate declarations and references without accessing persistence."""
    try:
        root = ElementTree.fromstring(source)
    except Exception as exc:
        raise ValidationError("Data Store BPMN XML is invalid") from exc
    stores = list(root.iter(_BPMN + "dataStore"))
    refs = list(root.iter(_BPMN + "dataStoreReference"))
    if not stores and not refs:
        return
    _provider()
    identifiers = Counter(node.get("id") for node in root.iter() if node.get("id"))
    ids: set[str] = set()
    for store in stores:
        key = store.get("id", "")
        if not _KEY.fullmatch(key):
            raise ValidationError(
                "Data Store key must be an XML identifier of 1–255 ASCII characters"
            )
        if key in ids:
            raise ValidationError(f"Duplicate Data Store key {key!r}")
        if identifiers[key] != 1:
            raise ValidationError(
                f"Duplicate BPMN identifier for Data Store key {key!r}"
            )
        ids.add(key)
    for ref in refs:
        if not ref.get("id"):
            raise ValidationError("Data Store reference must have a BPMN identifier")
        if ref.get("dataStoreRef") not in ids:
            raise ValidationError(
                f"Data Store reference {ref.get('id', '')!r} "
                "must select a declared store"
            )


class PersistentDataStore(BpmnDataStoreSpecification):
    """Serialized identity only; runtime bindings are supplied by the caller."""

    _runtime: tuple[Session, Any] | None = None

    def _context(self, task: Any) -> DataStoreContext:
        if self._runtime is None:
            raise DataStoreExecutionError(
                "Data Store execution requires a tenant and database session"
            )
        session, context = self._runtime
        if not context.tenant_id:
            raise DataStoreExecutionError("Data Store execution requires a tenant")
        return DataStoreContext(
            context.tenant_id,
            self.bpmn_id,
            session,
            context.process_instance_id,
            context.process_definition_id,
            str(task.id),
        )

    def observe(self, task: Any, *, load: bool = False) -> None:
        observed = task.internal_data.setdefault(_OBSERVED, {})
        if self.bpmn_id in observed:
            return
        try:
            snapshot = _provider().read(self._context(task))
            version = _revision(snapshot.version)
            value = json_document(snapshot.value)
            observed[self.bpmn_id] = version
            if load:
                task.data[self.bpmn_id] = value
        except (DataStoreExecutionError, DataStoreConflictError):
            raise
        except Exception as exc:
            raise DataStoreExecutionError(
                f"Could not read Data Store {self.bpmn_id!r}"
            ) from exc

    def get(self, my_task: Any, **kwargs: Any) -> None:
        try:
            self.observe(my_task, load=True)
        except Exception:
            my_task.error()
            raise

    def set(self, my_task: Any, **kwargs: Any) -> None:
        try:
            self._write_outputs(my_task)
        except Exception:
            my_task.error()
            raise

    def _write_outputs(self, my_task: Any) -> None:
        if my_task.internal_data.get(_DONE):
            return
        stores = {
            s.bpmn_id: s
            for s in my_task.task_spec.data_output_associations
            if isinstance(s, PersistentDataStore)
        }
        observed = my_task.internal_data.get(_OBSERVED, {})
        values = {}
        for key in stores:
            if key not in observed:
                raise DataStoreExecutionError(
                    f"Data Store {key!r} was not observed before task execution"
                )
            if key not in my_task.data:
                raise DataStoreExecutionError(
                    f"Data Store output variable {key!r} is missing"
                )
            values[key] = json_document(my_task.data[key])
        context = self._context(my_task)
        versions = {}
        try:
            with context.session.begin_nested():
                provider = _provider()
                for key, store in sorted(stores.items()):
                    result = provider.write(
                        store._context(my_task), values[key], observed[key]
                    )
                    version = _revision(result.version)
                    if version <= observed[key]:
                        raise DataStoreExecutionError(
                            "Data Store write revision must be greater than "
                            "the observed revision"
                        )
                    versions[key] = version
        except (DataStoreExecutionError, DataStoreConflictError):
            raise
        except Exception as exc:
            raise DataStoreExecutionError(
                "Could not persist Data Store outputs"
            ) from exc
        observed.update(versions)
        my_task.internal_data[_DONE] = True


def _observe_outputs(workflow: Any, task: Any) -> None:
    # Input associations load their own snapshot immediately after this event.
    inputs = {
        store.bpmn_id
        for store in task.task_spec.data_input_associations
        if isinstance(store, PersistentDataStore)
    }
    for store in task.task_spec.data_output_associations:
        if isinstance(store, PersistentDataStore) and store.bpmn_id not in inputs:
            try:
                store.observe(task)
            except Exception:
                task.error()
                raise


def bind_data_store_specs(
    specs: list[Any], session: Session | None, context: Any
) -> None:
    for spec in specs:
        for task_spec in spec.task_specs.values():
            stores = [
                store
                for store in [
                    *getattr(task_spec, "data_input_associations", []),
                    *getattr(task_spec, "data_output_associations", []),
                ]
                if isinstance(store, PersistentDataStore)
            ]
            for store in stores:
                store._runtime = (
                    (session, context)
                    if session is not None and context is not None
                    else None
                )
            if stores and session is not None and context is not None:
                if not task_spec.update_event.is_connected(_observe_outputs):
                    task_spec.update_event.connect(_observe_outputs)


def has_data_stores(workflow: Any) -> bool:
    return any(
        isinstance(store, PersistentDataStore)
        for spec in [workflow.spec, *workflow.subprocess_specs.values()]
        for task in spec.task_specs.values()
        for store in [
            *getattr(task, "data_input_associations", []),
            *getattr(task, "data_output_associations", []),
        ]
    )


def refresh_data_store_task(task: Any) -> None:
    task.internal_data.pop(_OBSERVED, None)
    task.internal_data.pop(_DONE, None)
    for store in task.task_spec.data_input_associations:
        if isinstance(store, PersistentDataStore):
            store.get(task)
    _observe_outputs(task.workflow, task)
