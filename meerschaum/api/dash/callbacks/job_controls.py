"""Control, delete and refresh individual job cards and detail pages, and download job logs."""

from __future__ import annotations

import json
import time
import traceback
from datetime import datetime, timezone

from dash import no_update
from dash.dependencies import Input, Output, State, ALL, MATCH
from dash.exceptions import PreventUpdate

import meerschaum as mrsm
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import access, _support, jobs as console_jobs
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.job_views import (
    actions_class_name, build_job_page_actions, build_manage_job_buttons_div_children,
    build_process_timestamps_children, build_status_children,
)
from meerschaum.api.dash.jobs import invalidate_job_snapshots
from meerschaum.api.dash.sessions import get_username_from_session
from meerschaum.utils.packages import attempt_import
from meerschaum.utils.typing import Optional, Dict, Any, List, SuccessTuple

dash = attempt_import('dash', lazy=False, check_update=CHECK_UPDATE)

group = CallbackGroup()


@group.callback(
    Output("download-logs", "data"),
    Input({'type': 'job-download-logs-button', 'index': ALL}, 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def download_job_logs(n_clicks, session_store_data):
    """
    When the download logs button is clicked, download the logs as one text file.

    It would have been more efficient to return the existing files on disk,
    but because the rotating log will keep file sizes down, this should not grow too large.
    """
    if not n_clicks:
        raise PreventUpdate

    ### Job logs may contain connector URIs and query text: `logs:read`, on a job the viewer sees.
    if not access.resolve_viewer(session_store_data).can('logs:read'):
        raise PreventUpdate

    ctx = dash.callback_context.triggered
    if ctx[0]['value'] is None:
        raise PreventUpdate

    component_dict = json.loads(ctx[0]['prop_id'].split('.' + 'n_clicks')[0])
    job_name = component_dict['index']
    try:
        job = _support.get_job(job_name)
    except Exception:
        job = None
    if job is None or not job.exists() or not console_jobs.job_visible_to_session(job, (session_store_data or {}).get('session-id')):
        raise PreventUpdate

    now = datetime.now(timezone.utc)
    filename = job_name + '_' + str(int(now.timestamp())) + '.log'
    return {
        'content': job.get_logs(),
        'filename': filename,
    }


def _session_username(job_rights_viewer) -> Optional[str]:
    """The username the server acts for (`None` under `--no-auth`)."""
    viewer = job_rights_viewer
    return None if viewer is None or viewer.no_auth else viewer.username


def manage_job(job, action: str, username: Optional[str]) -> SuccessTuple:
    """
    Start, stop, pause or restart `job` through the Main API as `username`: the console never
    starts a job in this process (a team's job needs the native host's confinement).
    """
    from meerschaum.api.dash._server_jobs import job_action
    return job_action(job.name, action, username)


def delete_job(job) -> SuccessTuple:
    """Delete a job; a paused job is stopped first (deleting it would leave its process behind)."""
    if job.status == 'paused':
        stopped = job.stop()
        if not stopped[0]:
            return stopped
    return job.delete()


def _buttons_variant(class_name: Optional[str]) -> str:
    """`page` for the actions of a job's page, else `card`."""
    return 'page' if 'job-page-actions' in str(class_name or '') else 'card'


def build_job_actions(job, variant: str):
    """The actions of a job: a card's buttons or its page's."""
    if job is None:
        return []
    return build_job_page_actions(job) if variant == 'page' else build_manage_job_buttons_div_children(job)


@group.callback(
    Output({'type': 'manage-job-alert-div', 'index': MATCH}, 'children'),
    Output({'type': 'manage-job-buttons-div', 'index': MATCH}, 'children'),
    Output({'type': 'manage-job-buttons-div', 'index': MATCH}, 'className'),
    Output({'type': 'manage-job-status-div', 'index': MATCH}, 'children'),
    Output({'type': 'process-timestamps-div', 'index': MATCH}, 'children'),
    Input({'type': 'manage-job-button', 'action': ALL, 'index': MATCH}, 'n_clicks'),
    State('session-store', 'data'),
    State({'type': 'job-label-p', 'index': MATCH}, 'children'),
    State({'type': 'manage-job-buttons-div', 'index': MATCH}, 'className'),
    prevent_initial_call=True,
)
def manage_job_button_click(
    n_clicks: Optional[List[Optional[int]]] = None,
    session_data: Optional[Dict[str, Any]] = None,
    job_label: Optional[str] = None,
    buttons_class_name: Optional[str] = None,
):
    """
    Start, pause, stop or restart the given job.
    """
    if not n_clicks or not any(n_clicks):
        raise PreventUpdate

    ctx = dash.callback_context.triggered
    if not ctx or ctx[0]['value'] is None:
        raise PreventUpdate

    session_id = (session_data or {}).get('session-id', None)
    component_dict = json.loads(ctx[0]['prop_id'].split('.' + 'n_clicks')[0])
    job_name = component_dict['index']
    manage_job_action = component_dict['action']
    if not console_jobs.job_rights(access.resolve_viewer(session_data)).get(manage_job_action, False):
        username = get_username_from_session(session_id)
        return (
            alert_from_success_tuple((False, f"User '{username}' may not {manage_job_action} jobs.")),
            no_update,
            no_update,
            no_update,
            no_update,
        )
    try:
        job = _support.get_job(job_name, job_label.replace('\n', ' ') if job_label else None)
    except Exception:
        job = None
    if job is None or not job.exists() or not console_jobs.job_visible_to_session(job, session_id):
        raise PreventUpdate

    if manage_job_action not in ('start', 'stop', 'pause', 'restart'):
        return (
            alert_from_success_tuple((False, f"Invalid action '{manage_job_action}'.")),
            no_update,
            no_update,
            no_update,
            no_update,
        )

    old_status = job.status
    try:
        success, msg = manage_job(
            job, manage_job_action, _session_username(access.resolve_viewer(session_data)),
        )
    except Exception:
        success, msg = False, traceback.format_exc()

    invalidate_job_snapshots()
    ### Wait for a status change before building the elements.
    timeout_seconds = 1.0
    check_interval_seconds = mrsm.get_config('system', 'cli', 'refresh_seconds')
    begin = time.perf_counter()
    while manage_job_action != 'restart' and (time.perf_counter() - begin) < timeout_seconds:
        if job.status != old_status:
            break
        time.sleep(check_interval_seconds)

    variant = _buttons_variant(buttons_class_name)
    return (
        alert_from_success_tuple((success, msg)),
        build_job_actions(job, variant),
        actions_class_name(job, variant),
        build_status_children(job),
        build_process_timestamps_children(job),
    )


@group.callback(
    Output({'type': 'job-delete-confirm-button', 'index': MATCH}, 'disabled'),
    Input({'type': 'job-delete-name-input', 'index': MATCH}, 'value'),
    State({'type': 'job-delete-name-input', 'index': MATCH}, 'id'),
    prevent_initial_call=True,
)
def enable_job_delete_confirm(typed_name: Optional[str], input_id: Dict[str, str]):
    """Delete is enabled once the job's name has been typed."""
    return (typed_name or '').strip() != input_id.get('index')


@group.callback(
    Output({'type': 'job-delete-modal', 'index': MATCH}, 'is_open'),
    Output({'type': 'job-delete-alert-div', 'index': MATCH}, 'children'),
    Output({'type': 'job-delete-name-input', 'index': MATCH}, 'value'),
    Input({'type': 'job-delete-button', 'index': MATCH}, 'n_clicks'),
    Input({'type': 'job-delete-cancel-button', 'index': MATCH}, 'n_clicks'),
    Input({'type': 'job-delete-confirm-button', 'index': MATCH}, 'n_clicks'),
    State({'type': 'job-delete-name-input', 'index': MATCH}, 'value'),
    State('session-store', 'data'),
    State({'type': 'job-label-p', 'index': MATCH}, 'children'),
    prevent_initial_call=True,
)
def job_delete_modal(
    open_clicks: Optional[int] = None,
    cancel_clicks: Optional[int] = None,
    confirm_clicks: Optional[int] = None,
    typed_name: Optional[str] = None,
    session_data: Optional[Dict[str, Any]] = None,
    job_label: Optional[str] = None,
):
    """
    Open the delete-job confirmation modal, cancel it, or delete the job once its name was typed.
    """
    ctx = dash.callback_context.triggered
    if not ctx or ctx[0]['value'] is None:
        raise PreventUpdate

    prop_id = ctx[0]['prop_id']
    if 'job-delete-button' in prop_id:
        return True, [], ''
    if 'job-delete-cancel-button' in prop_id:
        return False, [], ''

    ### Confirm button: actually delete the job (`jobs:delete`).
    session_id = (session_data or {}).get('session-id', None)
    if not console_jobs.job_rights(access.resolve_viewer(session_data)).get('delete', False):
        username = get_username_from_session(session_id)
        return True, alert_from_success_tuple(
            (False, f"User '{username}' may not delete jobs.")
        ), no_update

    component_dict = json.loads(prop_id.split('.' + 'n_clicks')[0])
    job_name = component_dict['index']
    if (typed_name or '').strip() != job_name:
        return True, alert_from_success_tuple((False, "Type the job's name to delete it.")), no_update
    try:
        job = _support.get_job(job_name, job_label.replace('\n', ' ') if job_label else None)
    except Exception:
        job = None
    if job is None or not job.exists() or not console_jobs.job_visible_to_session(job, session_id):
        return False, [], ''

    try:
        success, msg = delete_job(job)
    except Exception:
        success, msg = False, traceback.format_exc()
    invalidate_job_snapshots()

    if not success:
        return True, alert_from_success_tuple((success, msg)), no_update

    return False, [], ''


### "Follow logs" is handled by `meerschaum.api.dash.callbacks.execute` (the output pane).


@group.callback(
    Output({'type': 'manage-job-buttons-div', 'index': ALL}, 'children'),
    Output({'type': 'manage-job-buttons-div', 'index': ALL}, 'className'),
    Output({'type': 'manage-job-status-div', 'index': ALL}, 'children'),
    Output({'type': 'process-timestamps-div', 'index': ALL}, 'children'),
    Input('refresh-jobs-interval', 'n_intervals'),
    State('session-store', 'data'),
    State({'type': 'manage-job-buttons-div', 'index': ALL}, 'className'),
    prevent_initial_call=True,
)
def refresh_jobs_on_interval(
    n_intervals: Optional[int] = None,
    session_data: Optional[Dict[str, Any]] = None,
    class_names: Optional[List[Optional[str]]] = None,
):
    """
    When the jobs refresh interval fires, refresh the job cards' status lines, and rebuild a
    job's actions and timestamps only when its status changed (a button being replaced loses a
    click). Every card is read from one listing (`get_job_snapshots`).
    """
    session_id = (session_data or {}).get('session-id', None)
    may_manage = console_jobs._signed_in(session_id)

    job_names = [
        component_dict['id']['index']
        for component_dict in dash.callback_context.outputs_grouping[0]
    ]
    if not job_names:
        raise PreventUpdate
    class_names = list(class_names or [None] * len(job_names))

    try:
        snapshots = console_jobs.get_job_snapshots()
    except Exception:
        snapshots = {}

    ### NOTE: The job may have been deleted, but the card may still exist.
    jobs = []
    for name in job_names:
        try:
            ### A job the listing does not have (another executor's) is read on its own.
            job = snapshots.get(name) or _support.get_job(name)
            job = job if console_jobs.job_visible_to_session(job, session_id) else None
        except Exception:
            job = None
        jobs.append(job)

    buttons, buttons_classes, statuses, timestamps = [], [], [], []
    for job, class_name in zip(jobs, class_names):
        variant = _buttons_variant(class_name)
        new_class_name = actions_class_name(job, variant)
        changed = new_class_name.split() != str(class_name or '').split()
        statuses.append(build_status_children(job))
        timestamps.append(build_process_timestamps_children(job))
        if not changed:
            buttons.append(no_update)
            buttons_classes.append(no_update)
            continue
        buttons.append(build_job_actions(job, variant) if may_manage else [])
        buttons_classes.append(new_class_name)

    return buttons, buttons_classes, statuses, timestamps
