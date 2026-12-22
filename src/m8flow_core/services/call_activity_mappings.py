#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Runtime support for standard BPMN call-activity data associations."""

from __future__ import annotations

from collections.abc import Iterable
from copy import deepcopy
from typing import Any, NoReturn, cast

from SpiffWorkflow.bpmn.parser.ValidationException import ValidationException
from SpiffWorkflow.spiff.parser.task_spec import CallActivityParser
from SpiffWorkflow.spiff.serializer.task_spec import SubWorkflowTaskConverter
from SpiffWorkflow.spiff.specs.defaults import CallActivity as SpiffCallActivity

from m8flow_core.errors import CallActivityResolutionError
from m8flow_core.models.process_instance_metadata import APPLIED_METADATA_PREFIX

BPMN = "{http://www.omg.org/spec/BPMN/20100524/MODEL}"


class MappedCallActivity(SpiffCallActivity):
    """Call activity with mapping plans retained by the task-spec serializer."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.m8f_input_mappings: list[dict[str, str]] | None = None
        self.m8f_output_mappings: list[dict[str, str]] | None = None

    def copy_data(self, my_task: Any, subworkflow: Any) -> None:
        mappings = self.m8f_input_mappings
        start = subworkflow.get_next_task(
            subworkflow.task_tree, skip_subprocesses=True, spec_name="Start"
        )
        if mappings is None:
            super().copy_data(my_task, subworkflow)
            _carry_applied_markers(my_task.data, start.data, list(start.data))
            return
        values: dict[str, Any] = {}
        for mapping in mappings:
            source = mapping["source"]
            child_input = mapping["child_input"]
            if mapping["source_kind"] == "data_object":
                source_workflow = _data_object_scope(my_task.workflow, source)
                if source_workflow is None:
                    raise CallActivityResolutionError(
                        f"Call activity {self.bpmn_id!r} input data object "
                        f"{source!r} is not present in the parent process"
                    )
                source_value = source_workflow.data_objects[source]
            elif source in my_task.data:
                source_value = my_task.data[source]
            else:
                raise CallActivityResolutionError(
                    f"Call activity {self.bpmn_id!r} input source {source!r} "
                    "is not present in the parent process data"
                )
            values[child_input] = deepcopy(source_value)
        start.set_data(**values)
        _carry_applied_markers(my_task.data, start.data, values)

    def update_data(self, my_task: Any, subworkflow: Any) -> None:
        mappings = self.m8f_output_mappings
        if mappings is None:
            super().update_data(my_task, subworkflow)
            specification = subworkflow.spec.io_specification
            if specification is not None and specification.data_outputs:
                _carry_applied_markers(
                    subworkflow.get_next_task(
                        subworkflow.task_tree, skip_subprocesses=True, spec_name="End"
                    ).data,
                    my_task.data,
                    [output.bpmn_id for output in specification.data_outputs],
                )
            return
        end = subworkflow.get_next_task(
            subworkflow.task_tree, skip_subprocesses=True, spec_name="End"
        )
        for mapping in mappings:
            child_output = mapping["child_output"]
            if child_output not in end.data:
                raise CallActivityResolutionError(
                    f"Call activity {self.bpmn_id!r} child output "
                    f"{child_output!r} is not present when the called process completes"
                )
            value = deepcopy(end.data[child_output])
            target = mapping["target"]
            if mapping["target_kind"] == "data_object":
                target_workflow = _data_object_scope(my_task.workflow, target)
                if target_workflow is None:
                    raise CallActivityResolutionError(
                        f"Call activity {self.bpmn_id!r} output data object "
                        f"{target!r} is not present in the parent process"
                    )
                target_workflow.data_objects[target] = value
            else:
                my_task.data[target] = value
                _carry_applied_markers(end.data, my_task.data, [target])


def _carry_applied_markers(
    source: dict[str, Any], target: dict[str, Any], names: Iterable[str]
) -> None:
    """Mark mapped values as newer than the stored values ``source`` received.

    Without the marker, the next completion would write the stored value over
    the mapped one.
    """
    for name in names:
        marker = f"{APPLIED_METADATA_PREFIX}{name}"
        if marker in source:
            target[marker] = deepcopy(source[marker])


def _data_object_scope(workflow: Any, data_object_id: str) -> Any | None:
    while workflow is not None:
        if data_object_id in workflow.spec.data_objects:
            return workflow
        workflow = workflow.parent_workflow
    return None


class MappedCallActivityConverter(SubWorkflowTaskConverter):
    """Persist call-activity mapping plans with the workflow specification."""

    def to_dict(self, spec: MappedCallActivity) -> dict[str, Any]:
        return {
            **super().to_dict(spec),
            "m8f_input_mappings": spec.m8f_input_mappings,
            "m8f_output_mappings": spec.m8f_output_mappings,
        }

    def from_dict(self, dct: dict[str, Any]) -> MappedCallActivity:
        input_mappings = dct.pop("m8f_input_mappings", None)
        output_mappings = dct.pop("m8f_output_mappings", None)
        spec = cast(MappedCallActivity, super().from_dict(dct))
        spec.m8f_input_mappings = input_mappings
        spec.m8f_output_mappings = output_mappings
        return spec


class MappedCallActivityParser(CallActivityParser):
    """Parse and validate simple, single-source BPMN data associations."""

    @property
    def bpmn_attributes(self) -> dict[str, Any]:
        # Spiff resolves associations to DataObjectReference only. Standard
        # CallActivity associations target its ioSpecification instead, so
        # keep the parsed structure in our explicit mapping plan below.
        return {
            "description": self.get_description(),
            "lane": self.lane,
            "bpmn_name": self.node.get("name"),
            "documentation": self.parse_documentation(),
        }

    def parse_node(self) -> MappedCallActivity:
        try:
            task = cast(MappedCallActivity, super().parse_node())
        except ValidationException as exc:
            cause = exc.__context__
            while cause is not None:
                if isinstance(cause, CallActivityResolutionError):
                    raise cause from exc
                cause = cause.__context__
            raise
        # Spiff applies its generic task IO filtering to CallActivity, but it
        # doesn't implement call-boundary associations. Our directional plans
        # perform the corresponding transfer around the child workflow.
        target = self.task
        target.io_specification = None
        target.data_input_associations = []
        target.data_output_associations = []
        return task

    def create_task(self) -> MappedCallActivity:
        task = cast(MappedCallActivity, super().create_task())
        parent = self.process_parser.node
        child_parser = self.process_parser.parser.get_process_parser(task.spec)
        if child_parser is None:
            raise CallActivityResolutionError(
                f"Call activity {task.bpmn_id!r} references unresolved process "
                f"{task.spec!r}"
            )
        child = child_parser.node
        task.m8f_input_mappings, task.m8f_output_mappings = _parse_call_mappings(
            self.node, parent, child
        )
        return task


class SignalMetadataCallActivityParser(MappedCallActivityParser):
    """Parse external calls without loading their mappings for signal discovery."""

    def create_task(self) -> MappedCallActivity:
        called_element = self.node.get("calledElement")
        if self.process_parser.parser.get_process_parser(called_element) is None:
            return cast(MappedCallActivity, CallActivityParser.create_task(self))
        return super().create_task()


def _parse_call_mappings(
    call: Any, parent_process: Any, child_process: Any
) -> tuple[list[dict[str, str]] | None, list[dict[str, str]] | None]:
    io_specs = call.findall(BPMN + "ioSpecification")
    if len(io_specs) > 1:
        _invalid(call, "has more than one ioSpecification")
    io_spec = io_specs[0] if io_specs else None
    if io_spec is None and (
        call.findall(BPMN + "dataInputAssociation")
        or call.findall(BPMN + "dataOutputAssociation")
    ):
        _invalid(call, "has data associations but no ioSpecification")
    inputs: dict[str, Any] = {}
    outputs: dict[str, Any] = {}
    input_sets: dict[str, set[str]] = {}
    output_sets: dict[str, set[str]] = {}
    if io_spec is not None:
        inputs = _index_io_items(io_spec, "dataInput", call)
        outputs = _index_io_items(io_spec, "dataOutput", call)
        input_sets = _index_sets(io_spec, "inputSet", "dataInputRefs", inputs, call)
        output_sets = _index_sets(io_spec, "outputSet", "dataOutputRefs", outputs, call)
        _validate_set_links(io_spec, input_sets, output_sets, call)
        associations = call.findall(BPMN + "dataInputAssociation")
        input_mappings = [
            _parse_association(
                association,
                inputs,
                _symbols(parent_process),
                "source",
                "target",
                call,
            )
            for association in associations
        ]
        output_associations = call.findall(BPMN + "dataOutputAssociation")
        output_mappings = [
            _parse_association(
                association,
                outputs,
                _symbols(parent_process),
                "target",
                "source",
                call,
            )
            for association in output_associations
        ]
        _ensure_unique(
            [mapping["target"] for mapping in input_mappings],
            call,
            item_type="call-activity data input",
        )
        _ensure_unique(
            [mapping["target"] for mapping in output_mappings],
            call,
            item_type="parent data target",
        )
        if input_mappings and len(input_sets) > 1:
            _invalid(
                call,
                "uses multiple inputSets; selecting among alternative input sets "
                "is unsupported",
            )
        if output_mappings and len(output_sets) > 1:
            _invalid(
                call,
                "uses multiple outputSets; selecting among alternative output sets "
                "is unsupported",
            )
        for mapping in input_mappings:
            if not any(mapping["target"] in refs for refs in input_sets.values()):
                _invalid(call, f"input {mapping['target']!r} is not in an inputSet")
        for mapping in output_mappings:
            if not any(mapping["source"] in refs for refs in output_sets.values()):
                _invalid(call, f"output {mapping['source']!r} is not in an outputSet")
    else:
        input_mappings = []
        output_mappings = []

    child_inputs = _process_io_items(child_process, "input") if input_mappings else []
    resolved_inputs: list[dict[str, str]] = []
    for mapping in input_mappings:
        call_input_id = mapping["target"]
        call_input = inputs[call_input_id]
        child_input = _match_process_io(call_input, child_inputs, "input", call)
        resolved_inputs.append(
            {
                "source": mapping["source"],
                "source_kind": mapping["source_kind"],
                "call_input": call_input_id,
                "child_input": child_input,
            }
        )
    _ensure_unique(
        [mapping["child_input"] for mapping in resolved_inputs],
        call,
        item_type="called-process data input",
    )
    child_outputs = (
        _process_io_items(child_process, "output") if output_mappings else []
    )
    resolved_outputs: list[dict[str, str]] = []
    for mapping in output_mappings:
        call_output_id = mapping["source"]
        call_output = outputs[call_output_id]
        child_output = _match_process_io(call_output, child_outputs, "output", call)
        resolved_outputs.append(
            {
                "child_output": child_output,
                "call_output": call_output_id,
                "target": mapping["target"],
                "target_kind": mapping["target_kind"],
            }
        )
    return (
        resolved_inputs if input_mappings else None,
        resolved_outputs if output_mappings else None,
    )


def _index_io_items(io_spec: Any, tag: str, call: Any) -> dict[str, Any]:
    items = io_spec.findall(BPMN + tag)
    result: dict[str, Any] = {}
    for item in items:
        item_id = item.get("id")
        name = item.get("name")
        if not item_id or not name or item_id in result:
            _invalid(call, f"has an invalid or duplicate {tag} reference")
        result[item_id] = item
    return result


def _internal_set_id(set_tag: str, index: int) -> str:
    """Return an internal key that cannot be a BPMN XML ID."""
    return f"\x00{set_tag}:{index}"


def _index_sets(
    io_spec: Any,
    set_tag: str,
    refs_tag: str,
    items: dict[str, Any],
    call: Any,
) -> dict[str, set[str]]:
    result: dict[str, set[str]] = {}
    for item_set in io_spec.findall(BPMN + set_tag):
        set_id = item_set.get("id") or _internal_set_id(set_tag, len(result))
        if set_id in result:
            _invalid(call, f"has duplicate {set_tag} {set_id!r}")
        refs: set[str] = set()
        for reference in item_set.findall(BPMN + refs_tag):
            ref = (reference.text or "").strip()
            for item_id in ref.split():
                if item_id not in items:
                    _invalid(call, f"{set_tag} references unknown item {item_id!r}")
                refs.add(item_id)
        result[set_id] = refs
    if not result:
        _invalid(call, f"ioSpecification has no {set_tag}")
    referenced = set().union(*result.values())
    unlisted = set(items).difference(referenced)
    if unlisted:
        _invalid(
            call,
            f"{set_tag} does not reference data item(s) {', '.join(sorted(unlisted))}",
        )
    return result


def _validate_set_links(
    io_spec: Any,
    input_sets: dict[str, set[str]],
    output_sets: dict[str, set[str]],
    call: Any | None = None,
    process: Any | None = None,
) -> None:
    if call is not None:
        context = f"Call activity {call.get('id')!r} has invalid data associations"
    elif process is not None:
        context = f"Called process {process.get('id')!r} has invalid I/O specification"
    else:
        context = "I/O specification has invalid set references"

    def fail(detail: str) -> None:
        if call is not None:
            _invalid(call, detail)
        raise CallActivityResolutionError(f"{context}: {detail}")

    declared_input_ids = {
        item_set.get("id")
        for item_set in io_spec.findall(BPMN + "inputSet")
        if item_set.get("id")
    }
    declared_output_ids = {
        item_set.get("id")
        for item_set in io_spec.findall(BPMN + "outputSet")
        if item_set.get("id")
    }
    input_links: dict[str, set[str] | None] = {}
    output_links: dict[str, set[str] | None] = {}
    for index, input_set in enumerate(io_spec.findall(BPMN + "inputSet")):
        input_id = input_set.get("id") or _internal_set_id("inputSet", index)
        refs = input_set.findall(BPMN + "outputSetRefs")
        linked_outputs: set[str] = set()
        for ref in refs:
            referenced_ids = (ref.text or "").split()
            if not referenced_ids:
                fail(f"inputSet {input_id!r} has an empty outputSetRefs")
            for output_id in referenced_ids:
                if output_id not in declared_output_ids:
                    fail(
                        f"inputSet {input_id!r} references unknown outputSet "
                        f"{output_id!r}"
                    )
                linked_outputs.add(output_id)
        input_links[input_id] = linked_outputs if refs else None
    for index, output_set in enumerate(io_spec.findall(BPMN + "outputSet")):
        output_id = output_set.get("id") or _internal_set_id("outputSet", index)
        refs = output_set.findall(BPMN + "inputSetRefs")
        linked_inputs: set[str] = set()
        for ref in refs:
            referenced_ids = (ref.text or "").split()
            if not referenced_ids:
                fail(f"outputSet {output_id!r} has an empty inputSetRefs")
            for input_id in referenced_ids:
                if input_id not in declared_input_ids:
                    fail(
                        f"outputSet {output_id!r} references unknown inputSet "
                        f"{input_id!r}"
                    )
                linked_inputs.add(input_id)
        output_links[output_id] = linked_inputs if refs else None

    for input_id, linked_outputs_for_input in input_links.items():
        if linked_outputs_for_input is None:
            continue
        for output_id in linked_outputs_for_input:
            reverse_links = output_links[output_id]
            if reverse_links is not None and input_id not in reverse_links:
                fail(
                    f"inputSet {input_id!r} and outputSet {output_id!r} have "
                    "conflicting I/O set links"
                )
    for output_id, linked_inputs_for_output in output_links.items():
        if linked_inputs_for_output is None:
            continue
        for input_id in linked_inputs_for_output:
            reverse_links = input_links[input_id]
            if reverse_links is not None and output_id not in reverse_links:
                fail(
                    f"inputSet {input_id!r} and outputSet {output_id!r} have "
                    "conflicting I/O set links"
                )


def _parse_association(
    association: Any,
    local_items: dict[str, Any],
    external_items: dict[str, dict[str, Any] | None],
    external_field: str,
    local_field: str,
    call: Any,
) -> dict[str, str]:
    sources = [
        node.text.strip()
        for node in association.findall(BPMN + "sourceRef")
        if node.text
    ]
    target_node = association.find(BPMN + "targetRef")
    target = (
        target_node.text.strip() if target_node is not None and target_node.text else ""
    )
    if len(sources) != 1 or not target:
        _invalid(
            call, "uses an association without exactly one sourceRef and targetRef"
        )
    if (
        list(association.findall(BPMN + "assignment"))
        or association.find(BPMN + "transformation") is not None
    ):
        _invalid(call, "uses an unsupported assignment or transformation")
    if (
        len(association.findall(BPMN + "sourceRef")) != 1
        or len(association.findall(BPMN + "targetRef")) != 1
    ):
        _invalid(call, "uses an association with malformed references")
    local_ref = target if local_field == "target" else sources[0]
    external_ref = sources[0] if external_field == "source" else target
    if local_ref not in local_items:
        _invalid(
            call, f"association references unknown call-activity item {local_ref!r}"
        )
    if external_ref not in external_items:
        _invalid(
            call, f"association references unknown parent data item {external_ref!r}"
        )
    external_symbol = external_items[external_ref]
    if external_symbol is None:
        _invalid(call, "uses an unsupported data-store reference")
    external_kind = external_symbol["kind"]
    if external_field == "source":
        if external_kind == "process_data_output":
            _invalid(
                call,
                f"cannot use parent process dataOutput {external_ref!r} as a "
                "dataInputAssociation source",
            )
        if (
            external_kind == "process_data_input"
            and not external_symbol["in_input_set"]
        ):
            _invalid(
                call,
                f"parent process dataInput {external_ref!r} is not in an inputSet",
            )
    else:
        if external_kind == "process_data_input":
            _invalid(
                call,
                f"cannot use parent process dataInput {external_ref!r} as a "
                "dataOutputAssociation target",
            )
        if (
            external_kind == "process_data_output"
            and not external_symbol["in_output_set"]
        ):
            _invalid(
                call,
                f"parent process dataOutput {external_ref!r} is not in an outputSet",
            )
    return {
        external_field: external_symbol["key"],
        f"{external_field}_kind": external_symbol["kind"],
        local_field: local_ref,
    }


def _symbols(process: Any) -> dict[str, dict[str, Any] | None]:
    result: dict[str, dict[str, Any] | None] = {}
    scope = process
    while scope is not None:
        data_objects = {
            node.get("id")
            for node in scope.findall(BPMN + "dataObject")
            if node.get("id")
        }
        for node in scope:
            if not isinstance(node.tag, str) or not node.tag.startswith(BPMN):
                continue
            kind = node.tag[len(BPMN) :]
            if kind == "property" and node.get("id"):
                result[node.get("id")] = {"key": node.get("id"), "kind": "property"}
            elif kind == "dataObjectReference" and node.get("id"):
                data_object_id = node.get("dataObjectRef")
                if data_object_id not in data_objects:
                    raise CallActivityResolutionError(
                        f"Parent process {scope.get('id')!r} data object reference "
                        f"{node.get('id')!r} is unresolved"
                    )
                result[node.get("id")] = {
                    "key": data_object_id,
                    "kind": "data_object",
                }
            elif kind == "dataStoreReference" and node.get("id"):
                result[node.get("id")] = None
        io_spec = scope.find(BPMN + "ioSpecification")
        if io_spec is not None:
            data_inputs = {
                item.get("id")
                for item in io_spec.findall(BPMN + "dataInput")
                if item.get("id")
            }
            data_outputs = {
                item.get("id")
                for item in io_spec.findall(BPMN + "dataOutput")
                if item.get("id")
            }
            input_set_refs = _parent_io_set_references(
                scope, io_spec, "inputSet", "dataInputRefs", data_inputs
            )
            output_set_refs = _parent_io_set_references(
                scope, io_spec, "outputSet", "dataOutputRefs", data_outputs
            )
            for item_id in data_inputs:
                # Process I/O values are exposed in workflow data under their
                # BPMN IDs, like Spiff's TaskDataReferences.
                result[item_id] = {
                    "key": item_id,
                    "kind": "process_data_input",
                    "in_input_set": item_id in input_set_refs,
                }
            for item_id in data_outputs:
                result[item_id] = {
                    "key": item_id,
                    "kind": "process_data_output",
                    "in_output_set": item_id in output_set_refs,
                }
        get_parent = getattr(scope, "getparent", None)
        scope = get_parent() if get_parent is not None else None
    return result


def _parent_io_set_references(
    process: Any,
    io_spec: Any,
    set_tag: str,
    refs_tag: str,
    item_ids: set[str],
) -> set[str]:
    set_nodes = io_spec.findall(BPMN + set_tag)
    if not set_nodes:
        return set()
    referenced: set[str] = set()
    for item_set in set_nodes:
        for reference in item_set.findall(BPMN + refs_tag):
            for item_id in (reference.text or "").split():
                if item_id not in item_ids:
                    raise CallActivityResolutionError(
                        f"Parent process {process.get('id')!r} {set_tag} "
                        f"references unknown data item {item_id!r}"
                    )
                referenced.add(item_id)
    return referenced


def _process_io_items(process: Any, direction: str) -> list[dict[str, str]]:
    specs = process.findall(BPMN + "ioSpecification")
    if len(specs) > 1:
        raise CallActivityResolutionError(
            f"Called process {process.get('id')!r} has more than one ioSpecification"
        )
    if not specs:
        return []
    io_spec = specs[0]
    if direction == "input":
        items = _process_items(io_spec, "dataInput")
        _validate_process_sets(process, io_spec, "inputSet", "dataInputRefs", items)
    else:
        items = _process_items(io_spec, "dataOutput")
        _validate_process_sets(process, io_spec, "outputSet", "dataOutputRefs", items)
    return items


def _validate_process_sets(
    process: Any,
    io_spec: Any,
    set_tag: str,
    refs_tag: str,
    items: list[dict[str, str]],
) -> None:
    item_ids = {item["id"] for item in items}
    set_ids: set[str] = set()
    referenced: set[str] = set()
    item_sets = io_spec.findall(BPMN + set_tag)
    if not item_sets:
        raise CallActivityResolutionError(
            f"Called process {process.get('id')!r} ioSpecification has no {set_tag}"
        )
    if len(item_sets) > 1:
        raise CallActivityResolutionError(
            f"Called process {process.get('id')!r} uses multiple {set_tag}s; "
            "selecting among alternative I/O sets is unsupported"
        )
    for index, item_set in enumerate(item_sets):
        set_id = item_set.get("id") or _internal_set_id(set_tag, index)
        if set_id in set_ids:
            raise CallActivityResolutionError(
                f"Called process {process.get('id')!r} has duplicate "
                f"{set_tag} {set_id!r}"
            )
        set_ids.add(set_id)
        for reference in item_set.findall(BPMN + refs_tag):
            for item_id in (reference.text or "").split():
                if item_id not in item_ids:
                    raise CallActivityResolutionError(
                        f"Called process {process.get('id')!r} {set_tag} "
                        f"references unknown data item {item_id!r}"
                    )
                referenced.add(item_id)
    input_sets = _index_process_set_ids(process, io_spec, "inputSet")
    output_sets = _index_process_set_ids(process, io_spec, "outputSet")
    _validate_set_links(io_spec, input_sets, output_sets, process=process)
    unlisted = item_ids.difference(referenced)
    if unlisted:
        raise CallActivityResolutionError(
            f"Called process {process.get('id')!r} {set_tag} does not reference "
            f"data item(s) {', '.join(sorted(unlisted))}"
        )


def _index_process_set_ids(
    process: Any, io_spec: Any, set_tag: str
) -> dict[str, set[str]]:
    sets: dict[str, set[str]] = {}
    for index, item_set in enumerate(io_spec.findall(BPMN + set_tag)):
        set_id = item_set.get("id") or _internal_set_id(set_tag, index)
        if set_id in sets:
            raise CallActivityResolutionError(
                f"Called process {process.get('id')!r} has duplicate "
                f"{set_tag} {set_id!r}"
            )
        sets[set_id] = set()
    return sets


def _process_items(io_spec: Any, tag: str) -> list[dict[str, str]]:
    items: list[dict[str, str]] = []
    ids: set[str] = set()
    for item in io_spec.findall(BPMN + tag):
        item_id = item.get("id") or ""
        name = item.get("name") or ""
        if not item_id or not name or item_id in ids:
            raise CallActivityResolutionError(
                f"Called process has an invalid or duplicate {tag} reference"
            )
        ids.add(item_id)
        items.append({"id": item_id, "name": name})
    return items


def _match_process_io(
    call_item: Any,
    process_items: list[dict[str, str]],
    direction: str,
    call: Any,
) -> str:
    name = call_item.get("name")
    matches = [item["id"] for item in process_items if item["name"] == name]
    if len(matches) != 1:
        _invalid(
            call,
            f"{direction} {name!r} must match exactly one called-process "
            f"data{direction.title()}",
        )
    return matches[0]


def _ensure_unique(values: list[str], call: Any, *, item_type: str) -> None:
    if len(values) != len(set(values)):
        _invalid(call, f"maps a {item_type} more than once")


def _invalid(call: Any, detail: str) -> NoReturn:
    raise CallActivityResolutionError(
        f"Call activity {call.get('id')!r} has invalid data associations: {detail}"
    )


__all__ = [
    "MappedCallActivity",
    "MappedCallActivityConverter",
    "MappedCallActivityParser",
]
