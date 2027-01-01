"""Choose a command and schedule, preview the command and create a new job."""

from __future__ import annotations

import time

from dash import no_update
from dash.dependencies import Input, Output, State
from dash.exceptions import PreventUpdate

from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import jobs as console_jobs
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.job_form import (
    NEW_JOB_PREVIEW_PAUSE_MS, action_selects_pipeline, action_selects_pipes, form_sysargs,
    job_action_options, job_command_preview, read_pipelines, read_pipes_options,
    schedule_summary, validate_new_job_name,
)
from meerschaum.api.dash.jobs import invalidate_job_snapshots
from meerschaum.jobs import get_jobs
from meerschaum.utils.packages import attempt_import
from meerschaum.utils.typing import Optional, List, SuccessTuple

dash = attempt_import('dash', lazy=False, check_update=CHECK_UPDATE)

group = CallbackGroup()


def _new_job_instance():
    """The instance the New job form selects pipes on (the console's global instance)."""
    from meerschaum.api.dash.instances import get_instance
    return get_instance()


@group.callback(
    Output('new-job-modal', 'is_open'),
    Output('new-job-action', 'options'),
    Output('new-job-action', 'value'),
    Output('new-job-name', 'value'),
    Output('new-job-alert-div', 'children'),
    Output('new-job-connector-keys', 'options'),
    Output('new-job-metric-keys', 'options'),
    Output('new-job-location-keys', 'options'),
    Output('new-job-tags', 'options'),
    Output('new-job-pipeline', 'options'),
    Output('new-job-connector-keys', 'value'),
    Output('new-job-metric-keys', 'value'),
    Output('new-job-location-keys', 'value'),
    Output('new-job-tags', 'value'),
    Output('new-job-pipeline', 'value'),
    Output('new-job-arguments', 'value'),
    Output('new-job-repeat', 'value'),
    Output('new-job-schedule', 'value'),
    Output('new-job-min-seconds', 'value'),
    Output('new-job-restart', 'value'),
    Input('jobs-new-button', 'n_clicks'),
    Input('new-job-cancel-button', 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def toggle_new_job_modal(new_clicks, cancel_clicks, session_data):
    """Open the New job form (filled with this instance's pipes and Pipelines), or close it."""
    trigger = dash.callback_context.triggered_id
    if trigger == 'new-job-cancel-button':
        if not cancel_clicks:
            raise PreventUpdate
        return (False,) + (no_update,) * 19
    if not new_clicks:
        raise PreventUpdate
    session_id = (session_data or {}).get('session-id', None)
    if not console_jobs.job_rights(console_jobs._viewer_of(session_id)).get('create', False):
        raise PreventUpdate

    from meerschaum.utils.daemon import get_new_daemon_name
    instance = _new_job_instance()
    keys, keys_problem = read_pipes_options(instance)
    try:
        actions = job_action_options()
    except Exception:
        actions = [{'label': 'sync pipes', 'value': 'sync pipes'}]
    return (
        True,
        actions,
        'sync pipes',
        get_new_daemon_name(),
        alert_from_success_tuple((False, keys_problem)) if keys_problem else [],
        keys['connector_keys'],
        keys['metric_keys'],
        keys['location_keys'],
        keys['tags'],
        read_pipelines(instance),
        [], [], [], [], None, '', 'schedule', '', None, False,
    )


NEW_JOB_FIELDS = (
    State('new-job-action', 'value'),
    State('new-job-connector-keys', 'value'),
    State('new-job-metric-keys', 'value'),
    State('new-job-location-keys', 'value'),
    State('new-job-tags', 'value'),
    State('new-job-pipeline', 'value'),
    State('new-job-arguments', 'value'),
    State('new-job-repeat', 'value'),
    State('new-job-schedule', 'value'),
    State('new-job-min-seconds', 'value'),
    State('new-job-restart', 'value'),
    State('new-job-name', 'value'),
)


### The text fields register every key (Create reads them); the command waits for a pause.
group.clientside_callback(
    "function() { return window.mrsmNewJobTyped(%d); }" % NEW_JOB_PREVIEW_PAUSE_MS,
    Output('new-job-typed', 'data'),
    Input('new-job-arguments', 'value'),
    Input('new-job-schedule', 'value'),
    Input('new-job-min-seconds', 'value'),
    Input('new-job-name', 'value'),
    prevent_initial_call=True,
)


@group.callback(
    Output('new-job-preview', 'children'),
    Output('new-job-preview', 'className'),
    Output('new-job-create-button', 'disabled'),
    Output('new-job-pipes-div', 'hidden'),
    Output('new-job-pipeline-div', 'hidden'),
    Output('new-job-schedule-div', 'hidden'),
    Output('new-job-loop-div', 'hidden'),
    Output('new-job-restart-div', 'hidden'),
    Output('new-job-schedule-next', 'children'),
    Output('new-job-name-problem', 'children'),
    Input('new-job-action', 'value'),
    Input('new-job-connector-keys', 'value'),
    Input('new-job-metric-keys', 'value'),
    Input('new-job-location-keys', 'value'),
    Input('new-job-tags', 'value'),
    Input('new-job-pipeline', 'value'),
    State('new-job-arguments', 'value'),
    Input('new-job-repeat', 'value'),
    State('new-job-schedule', 'value'),
    State('new-job-min-seconds', 'value'),
    Input('new-job-restart', 'value'),
    State('new-job-name', 'value'),
    State('session-store', 'data'),
    Input('new-job-typed', 'data'),
)
def preview_new_job(action, connector_keys, metric_keys, location_keys, tags, pipeline, arguments,
                    repeat, schedule, min_seconds, restart, name, session_data, _typed=None):
    """
    Show the command the form describes (or why there is none), the fields it needs and when its
    schedule runs next. What is wrong with the name or the schedule shows beside its field.
    """
    if not console_jobs.job_rights(console_jobs._viewer_of((session_data or {}).get('session-id'))).get('create', False):
        raise PreventUpdate
    instance = _new_job_instance()
    selection = (action, connector_keys, metric_keys, location_keys, tags, pipeline, arguments)
    sysargs, message = form_sysargs(*selection, repeat, schedule, min_seconds, restart, instance)
    valid_name, name_message = validate_new_job_name(name)
    ready = sysargs is not None and valid_name
    if sysargs is None and repeat == 'schedule':
        sysargs, message = form_sysargs(*selection, 'once', None, None, False, instance)
        if sysargs is not None:
            sysargs += ['-s', str(schedule or '').strip() or '…']
    return (
        message if sysargs is None else job_command_preview(sysargs, name),
        'mrsm-output new-job-preview' + ('' if sysargs is not None else ' new-job-preview-invalid'),
        not ready,
        not action_selects_pipes(action),
        not action_selects_pipeline(action),
        repeat != 'schedule',
        repeat != 'loop',
        repeat != 'once',
        schedule_summary(schedule) if repeat == 'schedule' else [],
        name_message,
    )


def create_job_from_form(
    sysargs: List[str],
    name: str,
    session_id: Optional[str],
) -> SuccessTuple:
    """
    Create and start a job from the New job form with the console's executor: a session that may
    run actions (administrators only under `--secure`; a non-administrator only what the server's
    console policy allows) on a server serving the `jobs` routes.
    """
    from meerschaum.api import no_auth
    ### New job runs an action as a job: `jobs:write` and `actions:execute`.
    creator = console_jobs._viewer_of(session_id)
    if not console_jobs.job_rights(creator).get('create', False):
        return False, "You are not allowed to create jobs."
    if not console_jobs.jobs_route_group_allowed():
        return False, "This server does not manage jobs (the 'jobs' route group is disabled)."
    existing = list(get_jobs(executor_keys='local', include_hidden=True, combine_local_and_systemd=True))
    valid, message = validate_new_job_name(name, existing=existing)
    if not valid:
        return False, message
    ### The Main API admits and starts the job as the session user's, in their primary team
    ### (the execute policy, and team execution for a member who may only run in their team).
    from meerschaum.api.dash._server_jobs import create_job
    success, msg = create_job(name.strip(), sysargs, None if no_auth else creator.username)
    if not success:
        return False, msg
    return True, f"Created job '{name.strip()}'."


@group.callback(
    Output('new-job-modal', 'is_open', allow_duplicate=True),
    Output('new-job-alert-div', 'children', allow_duplicate=True),
    Output('jobs-alert-div', 'children'),
    Output('jobs-created', 'data'),
    Input('new-job-create-button', 'n_clicks'),
    *NEW_JOB_FIELDS,
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def create_new_job(create_clicks, action, connector_keys, metric_keys, location_keys, tags,
                   pipeline, arguments, repeat, schedule, min_seconds, restart, name,
                   session_data):
    """Create and start the job the New job form describes (the table then lists it)."""
    if not create_clicks:
        raise PreventUpdate
    session_id = (session_data or {}).get('session-id', None)
    sysargs, message = form_sysargs(
        action, connector_keys, metric_keys, location_keys, tags, pipeline, arguments,
        repeat, schedule, min_seconds, restart, _new_job_instance(),
    )
    if sysargs is None:
        return no_update, alert_from_success_tuple((False, message)), no_update, no_update
    success, message = create_job_from_form(sysargs, str(name or ''), session_id)
    invalidate_job_snapshots()
    if not success:
        return no_update, alert_from_success_tuple((False, message)), no_update, no_update
    return False, [], alert_from_success_tuple((True, message)), time.time()
