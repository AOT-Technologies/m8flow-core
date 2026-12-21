#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from html import escape

from flask import Flask, flash, redirect, request, url_for
from m8flow_core import api

from m8flow_sample_app.auth import get_active_identity
from m8flow_sample_app.db import session_scope
from m8flow_sample_app.ui import format_timestamp, render_page
from m8flow_sample_app.workflows.deploy import (
    list_latest_process_definitions,
    list_process_definitions,
)
from m8flow_sample_app.workflows.instances import (
    get_process_instance_detail,
    get_task_retry_availability,
    list_process_instances,
    retry_failed_task,
)
from m8flow_sample_app.workflows.start import start_process_instance


def register_process_instance_routes(app: Flask) -> None:
    @app.route("/process-instances/start", methods=["GET", "POST"])
    def start_workflow():
        with session_scope() as db_session:
            identity = get_active_identity(db_session)
            if identity is None:
                return redirect(url_for("select_identity"))

            all_definitions = list_process_definitions(
                db_session,
                tenant_id=identity.tenant.id,
            )
            definitions = [
                definition
                for definition in list_latest_process_definitions(
                    db_session,
                    tenant_id=identity.tenant.id,
                )
            ]
            startable_definition_ids = {definition.id for definition in definitions}
            latest_definition_by_identifier = {
                definition.process_model_identifier: definition
                for definition in definitions
            }

            if request.method == "POST":
                definition_id_raw = request.form.get("definition_id", "").strip()
                summary = request.form.get("summary", "").strip() or None
                if definition_id_raw.isdigit():
                    definition_id = int(definition_id_raw)
                    if definition_id not in startable_definition_ids:
                        flash(
                            "Only the latest stored definition for each "
                            "process model can be started. Choose the newest "
                            "definition.",
                            "error",
                        )
                    else:
                        try:
                            process_instance = start_process_instance(
                                db_session,
                                tenant_id=identity.tenant.id,
                                user_id=identity.user.id,
                                definition_id=definition_id,
                                summary=summary,
                            )
                        except api.BpmnCoreError as exc:
                            flash(str(exc), "error")
                        else:
                            flash(
                                f"Started process instance {process_instance.id}.",
                                "success",
                            )
                            return redirect(
                                url_for(
                                    "process_instance_detail",
                                    process_instance_id=process_instance.id,
                                )
                            )
                else:
                    flash(
                        "Select a valid definition before starting a workflow.", "error"
                    )

            selected_definition_id = request.args.get("definition_id", "").strip()
            if selected_definition_id and selected_definition_id.isdigit():
                selected_historical_definition = next(
                    (
                        definition
                        for definition in all_definitions
                        if definition.id == int(selected_definition_id)
                    ),
                    None,
                )
                if selected_historical_definition is not None:
                    selected_definition_id = str(
                        latest_definition_by_identifier[
                            selected_historical_definition.process_model_identifier
                        ].id
                    )
            if definitions:
                definition_options = "".join(
                    f'<option value="{definition.id}"'
                    + (
                        " selected"
                        if selected_definition_id == str(definition.id)
                        else ""
                    )
                    + f">{definition.id} - {escape(definition.process_model_identifier)}"
                    + f" ({escape(definition.bpmn_name or definition.bpmn_identifier)})</option>"
                    for definition in definitions
                )
                form_html = f"""
<form method="post">
  <label for="definition_id">Stored definition</label><br />
  <select id="definition_id" name="definition_id">{definition_options}</select><br /><br />
  <label for="summary">Summary</label><br />
  <input
    id="summary"
    name="summary"
    type="text"
    value="{escape(f"Started by {identity.user.username} from the sample app")}"
  /><br /><br />
  <button type="submit">Start workflow</button>
</form>
"""
            else:
                form_html = "<p>No stored definitions are available yet. Deploy the demo workflow first.</p>"

            body = f"""
<p>This screen starts a workflow through
<code>InitializeProcessInstanceFromDefinitionCommand</code>.</p>
{form_html}
"""
            return render_page("Start Workflow", body, identity=identity)

    @app.get("/process-instances")
    def process_instances_page():
        with session_scope() as db_session:
            identity = get_active_identity(db_session)
            if identity is None:
                return redirect(url_for("select_identity"))

            process_instances = list_process_instances(
                db_session,
                tenant_id=identity.tenant.id,
            )
            rows = "".join(
                f"""
<tr>
  <td>{process_instance.id}</td>
  <td>{escape(process_instance.process_model_display_name)}</td>
  <td>{escape(process_instance.status)}</td>
  <td>{escape(process_instance.process_initiator.username)}</td>
  <td>{format_timestamp(process_instance.started_at)}</td>
  <td><a href="{escape(url_for("process_instance_detail", process_instance_id=process_instance.id))}">Open</a></td>
</tr>
"""
                for process_instance in process_instances
            )
            instances_html = (
                f"""
<table>
  <thead>
    <tr>
      <th>ID</th>
      <th>Name</th>
      <th>Status</th>
      <th>Started by</th>
      <th>Started</th>
      <th>Action</th>
    </tr>
  </thead>
  <tbody>{rows}</tbody>
</table>
"""
                if process_instances
                else "<p>No process instances exist for this tenant yet.</p>"
            )
            body = f"""
<p>Instances below are loaded through <code>ListProcessInstancesQuery</code>.</p>
{instances_html}
"""
            return render_page("Process Instances", body, identity=identity)

    @app.get("/process-instances/<int:process_instance_id>")
    def process_instance_detail(process_instance_id: int):
        with session_scope() as db_session:
            identity = get_active_identity(db_session)
            if identity is None:
                return redirect(url_for("select_identity"))

            try:
                detail = get_process_instance_detail(
                    db_session,
                    tenant_id=identity.tenant.id,
                    process_instance_id=process_instance_id,
                )
            except api.BpmnCoreError as exc:
                flash(str(exc), "error")
                return redirect(url_for("process_instances_page"))

            metadata_rows = "".join(
                f"<tr><td>{escape(item.key)}</td><td>{escape(item.value)}</td></tr>"
                for item in detail.metadata
            )
            metadata_html = (
                f"""
<table>
  <thead><tr><th>Key</th><th>Value</th></tr></thead>
  <tbody>{metadata_rows}</tbody>
</table>
"""
                if detail.metadata
                else "<p>No metadata has been stored for this instance yet.</p>"
            )

            event_rows = "".join(
                f"""
<tr>
  <td>{event.id}</td>
  <td>{escape(event.event_type)}</td>
  <td>{escape(event.task_guid or "")}</td>
  <td>{escape((event.user.display_name or event.user.username) if event.user else "")}</td>
  <td>{format_timestamp(event.occurred_at)}</td>
</tr>
"""
                for event in detail.events
            )
            events_html = (
                f"""
<table>
  <thead>
    <tr>
      <th>ID</th>
      <th>Event type</th>
      <th>Task guid</th>
      <th>User</th>
      <th>Timestamp</th>
    </tr>
  </thead>
  <tbody>{event_rows}</tbody>
</table>
"""
                if detail.events
                else "<p>No events have been recorded for this instance yet.</p>"
            )

            work_item_rows = "".join(
                f"""
<tr>
  <td>{human_task.id}</td>
  <td>{escape(human_task.task_title or human_task.task_name)}</td>
  <td>{escape(human_task.task_status)}</td>
  <td>{escape(human_task.lane_name or "")}</td>
  <td>{human_task.actual_owner_id or ""}</td>
  <td>{
                    (
                        f'<a href="{escape(url_for("task_detail", work_item_id=human_task.id))}">Open task</a>'
                        if any(
                            owner.id == identity.user.id
                            for owner in human_task.potential_owners
                        )
                        else "Not assigned to active user"
                    )
                }</td>
</tr>
"""
                for human_task in detail.work_items
            )
            work_items_html = (
                f"""
<table>
  <thead>
    <tr>
      <th>ID</th>
      <th>Task</th>
      <th>Status</th>
      <th>Lane</th>
      <th>Owner ID</th>
      <th>Action</th>
    </tr>
  </thead>
  <tbody>{work_item_rows}</tbody>
</table>
"""
                if detail.work_items
                else "<p>No work items are attached to this instance.</p>"
            )

            failed_task_events = [
                event
                for event in detail.events
                if event.event_type == api.TaskEventType.task_failed.value
            ]
            retry_action_html = ""
            if failed_task_events and failed_task_events[-1].task_guid is not None:
                retry_availability = get_task_retry_availability(
                    db_session,
                    tenant_id=identity.tenant.id,
                    process_instance_id=process_instance_id,
                    user_id=identity.user.id,
                    task_run_id=failed_task_events[-1].task_guid,
                )
                retry_history_html = ""
                if retry_availability is not None and (
                    retry_availability.attempt_limit is not None
                    and retry_availability.attempts_used is not None
                    and retry_availability.attempts_remaining is not None
                ):
                    retry_history_html = (
                        "<p><strong>Manual retry attempts:</strong> "
                        f"{retry_availability.attempts_used} of "
                        f"{retry_availability.attempt_limit} used; "
                        f"{retry_availability.attempts_remaining} remaining.</p>"
                    )
                    if retry_availability.attempts:
                        retry_rows = "".join(
                            "<tr>"
                            f"<td>{attempt.attempt_number}</td>"
                            f"<td>{escape(attempt.outcome)}</td>"
                            f"<td>{format_timestamp(attempt.started_at)}</td>"
                            f"<td>{format_timestamp(attempt.finished_at)}</td>"
                            f"<td>{escape(attempt.failure_type or '')}</td>"
                            "</tr>"
                            for attempt in retry_availability.attempts
                        )
                        retry_history_html += f"""
<details>
  <summary>Retry history</summary>
  <table>
    <thead><tr><th>Attempt</th><th>Outcome</th><th>Started</th><th>Finished</th><th>Failure type</th></tr></thead>
    <tbody>{retry_rows}</tbody>
  </table>
</details>
"""
                if (
                    detail.process_instance.status
                    == api.ProcessInstanceStatus.error.value
                    and retry_availability is not None
                    and retry_availability.available
                ):
                    retry_action_html = (
                        retry_history_html
                        + f"""
<form method="post" action="{escape(url_for("retry_failed_task_action", process_instance_id=process_instance_id))}">
  <input type="hidden" name="task_run_id" value="{escape(failed_task_events[-1].task_guid)}" />
  <button type="submit">Retry failed task</button>
</form>
"""
                    )
                elif (
                    detail.process_instance.status
                    == api.ProcessInstanceStatus.error.value
                    and retry_availability is not None
                ):
                    unavailable_messages = {
                        api.TaskRetryUnavailableReason.process_not_in_error: (
                            "The process instance is no longer in error."
                        ),
                        api.TaskRetryUnavailableReason.workflow_state_missing: (
                            "The workflow snapshot is unavailable."
                        ),
                        api.TaskRetryUnavailableReason.task_run_unknown: (
                            "The failed task run is no longer present."
                        ),
                        api.TaskRetryUnavailableReason.task_run_not_currently_failed: (
                            "The selected task run is no longer failed."
                        ),
                        api.TaskRetryUnavailableReason.multiple_failed_runs: (
                            "Retry is available only when exactly one task run is failed."
                        ),
                        api.TaskRetryUnavailableReason.unsupported_task_type: (
                            "Only failed Service Tasks and Script Tasks can be retried."
                        ),
                        api.TaskRetryUnavailableReason.definition_unavailable: (
                            "The pinned process definition is unavailable."
                        ),
                        api.TaskRetryUnavailableReason.retry_limit_reached: (
                            "This task run has used all manual retries."
                        ),
                        api.TaskRetryUnavailableReason.checkpoint_missing: (
                            "A retry checkpoint is unavailable for this task run."
                        ),
                        api.TaskRetryUnavailableReason.checkpoint_invalid: (
                            "The retry checkpoint for this task run is invalid."
                        ),
                    }
                    message = (
                        unavailable_messages.get(retry_availability.reason)
                        if retry_availability.reason is not None
                        else None
                    ) or "The selected task run cannot currently be retried."
                    retry_action_html = retry_history_html + (
                        f"<p>Manual retry unavailable: {escape(message)}</p>"
                    )
                else:
                    retry_action_html = retry_history_html

            body = f"""
<p><strong>Status:</strong> {escape(detail.process_instance.status)}</p>
<p><strong>Summary:</strong> {escape(detail.process_instance.summary or "")}</p>
<p><strong>Process model identifier:</strong> {escape(detail.process_instance.process_model_identifier)}</p>
<p><strong>Started by:</strong> {escape(detail.process_instance.process_initiator.username)}</p>
<p><strong>Started:</strong> {format_timestamp(detail.process_instance.started_at)}</p>
<p><strong>Ended:</strong> {format_timestamp(detail.process_instance.ended_at)}</p>
{retry_action_html}
<h2>Work items</h2>
{work_items_html}
<h2>Metadata</h2>
{metadata_html}
<h2>Events</h2>
{events_html}
"""
            return render_page(
                f"Process Instance {process_instance_id}",
                body,
                identity=identity,
            )

    @app.post("/process-instances/<int:process_instance_id>/retry-task")
    def retry_failed_task_action(process_instance_id: int):
        with session_scope() as db_session:
            identity = get_active_identity(db_session)
            if identity is None:
                return redirect(url_for("select_identity"))

            task_run_id = request.form.get("task_run_id", "").strip()
            try:
                retried = retry_failed_task(
                    db_session,
                    tenant_id=identity.tenant.id,
                    process_instance_id=process_instance_id,
                    task_run_id=task_run_id,
                    user_id=identity.user.id,
                )
            except api.BpmnCoreError as exc:
                flash(str(exc), "error")
            else:
                if retried.status == api.ProcessInstanceStatus.error.value:
                    flash("The retry ran, but the process remains in error.", "error")
                else:
                    flash("Failed task retry completed.", "success")
            return redirect(
                url_for(
                    "process_instance_detail",
                    process_instance_id=process_instance_id,
                )
            )
