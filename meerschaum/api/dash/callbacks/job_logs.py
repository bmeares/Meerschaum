"""Follow job logs on the detail page or in a dialog and keep automatic runs as jobs."""

from __future__ import annotations

import time

from dash import no_update
from dash.dependencies import Input, Output, State, ALL, MATCH
from dash.exceptions import PreventUpdate

from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import access, ui, _support, jobs as console_jobs
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.job_logs import JOB_LOGS_REFRESH_MS
from meerschaum.api.dash.jobs import invalidate_job_snapshots
from meerschaum.api.dash.sessions import get_username_from_session
from meerschaum.utils.packages import attempt_import, import_html
from meerschaum.utils.typing import Optional, Dict, Any

dash = attempt_import('dash', lazy=False, check_update=CHECK_UPDATE)
html = import_html(check_update=CHECK_UPDATE)

group = CallbackGroup()


def read_job_logs(job_name: str, session_id: Optional[str]) -> Optional[Dict[str, Any]]:
    """The logs and status of a job the session may read, or `None`."""
    try:
        job = _support.get_job(job_name)
    except Exception:
        return None
    if job is None or not job.exists() or not console_jobs.job_visible_to_session(job, session_id):
        return None
    text = job.get_logs() or ''
    return {'job': job_name, 'text': text, 'status': job.status, 'digest': _digest(text)}


def _digest(text: str) -> str:
    """Tell whether the logs changed (a rotated log may keep its length)."""
    import hashlib
    return hashlib.sha1(text.encode('utf-8', 'replace')).hexdigest()


@group.callback(
    Output('job-logs-modal', 'is_open'),
    Output('job-logs-modal-title', 'children'),
    Output('job-logs-meta', 'data'),
    Output('job-logs-text', 'data'),
    Output('job-logs-interval', 'disabled'),
    Input({'type': 'job-view-logs-button', 'index': ALL}, 'n_clicks'),
    Input('job-logs-interval', 'n_intervals'),
    Input('job-logs-modal', 'is_open'),
    State('job-logs-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def view_job_logs(view_clicks, n_intervals, is_open, meta, session_store_data):
    """
    "Logs" > "View": open the logs modal on the job's logs, and re-read them while the job runs
    (only what changed is sent; the browser keeps its scroll position unless it follows the end).
    """
    ctx = dash.callback_context
    return job_logs_outputs(
        ctx.triggered_id,
        ctx.triggered[0]['value'] if ctx.triggered else None,
        is_open,
        meta,
        session_store_data,
    )


def job_logs_outputs(trigger_id, triggered_value, is_open, meta, session_store_data):
    """
    The outputs of `view_job_logs`: the modal's state, title, the meta and text stores, and
    whether the refresh interval is disabled.
    """
    if trigger_id == 'job-logs-modal':
        if is_open:
            raise PreventUpdate
        return no_update, no_update, None, None, True

    ### Job logs may contain connector URIs and query text: `logs:read`, on a job the viewer sees.
    if not access.resolve_viewer(session_store_data).can('logs:read'):
        raise PreventUpdate
    session_id = (session_store_data or {}).get('session-id')

    if isinstance(trigger_id, dict):
        ### A card appeared (no click).
        if not triggered_value:
            raise PreventUpdate
        logs = read_job_logs(trigger_id['index'], session_id)
        if logs is None:
            raise PreventUpdate
        status = logs['status']
        return (
            True,
            build_logs_modal_title(logs['job'], status),
            {'job': logs['job'], 'status': status, 'digest': logs['digest']},
            {'job': logs['job'], 'text': logs['text'], 'opened': time.time()},
            status not in ('running', 'paused'),
        )

    if not is_open or not meta:
        return no_update, no_update, no_update, no_update, True
    logs = read_job_logs(meta['job'], session_id)
    if logs is None:
        return no_update, no_update, no_update, no_update, True
    status, digest = logs['status'], logs['digest']
    if status == meta.get('status') and digest == meta.get('digest'):
        raise PreventUpdate
    return (
        no_update,
        build_logs_modal_title(logs['job'], status) if status != meta.get('status') else no_update,
        {'job': logs['job'], 'status': status, 'digest': digest},
        {'job': logs['job'], 'text': logs['text']} if digest != meta.get('digest') else no_update,
        status not in ('running', 'paused'),
    )


def build_logs_modal_title(job_name: str, status: str):
    """The logs dialog's title: the job's name and state."""
    return [html.B(job_name), ' ', ui.status(status)]


@group.callback(
    Output('job-page-logs-meta', 'data'),
    Output('job-page-logs-text', 'data'),
    Output('job-page-logs-interval', 'interval'),
    Input('job-page-logs-interval', 'n_intervals'),
    State('job-page-logs-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def refresh_job_page_logs(n_intervals, meta, session_store_data):
    """Read the logs of the job's page again: only what changed is sent."""
    if not meta or not access.resolve_viewer(session_store_data).can('logs:read'):
        raise PreventUpdate
    logs = read_job_logs(meta['job'], (session_store_data or {}).get('session-id'))
    if logs is None:
        raise PreventUpdate
    status, digest = logs['status'], logs['digest']
    ### A stopped job may start again: look less often.
    interval = JOB_LOGS_REFRESH_MS if status in ('running', 'paused') else 4 * JOB_LOGS_REFRESH_MS
    if status == meta.get('status') and digest == meta.get('digest'):
        return no_update, no_update, interval
    return (
        {'job': logs['job'], 'status': status, 'digest': digest},
        {'job': logs['job'], 'text': logs['text']} if digest != meta.get('digest') else no_update,
        interval,
    )


### Draw the logs with their ANSI colors (`assets/jobs.js`, over the Pipelines page's output
### renderer): a view opens at the end and follows new lines only while it is scrolled to the
### bottom, so scrolling up to read history is never interrupted.
for _logs_id in ('job-logs', 'job-page-logs'):
    group.clientside_callback(
        "function(data){ return window.mrsmJobLogs.render('" + _logs_id + "-view', data); }",
        Output(f'{_logs_id}-dummy', 'children'),
        Input(f'{_logs_id}-text', 'data'),
    )


@group.callback(
    Output({'type': 'manage-job-alert-div', 'index': MATCH}, 'children', allow_duplicate=True),
    Input({'type': 'retain-run-button', 'index': MATCH}, 'n_clicks'),
    State('session-store', 'data'), prevent_initial_call=True,
)
def retain_automatic_run(clicks, session):
    """Keep a run as a job, from its page."""
    session_id = (session or {}).get('session-id')
    if not clicks or not console_jobs.job_rights(console_jobs._viewer_of(session_id)).get('retain', False):
        raise PreventUpdate
    return retain_run(dash.callback_context.triggered_id['index'], get_username_from_session(session_id))


def retain_run(name: str, username: Optional[str]):
    """Keep a console run as a persistent job (`POST /execute/runs/{name}/retain`): the alert."""
    from meerschaum.api.dash.execute import execution_request
    from urllib.parse import quote
    try:
        result = execution_request(
            '/execute/runs/' + quote(name, safe='') + '/retain', username, method='POST',
        )
        if isinstance(result, dict):
            result = (bool(result.get('success')), str(result.get('message', result.get('msg', ''))))
        invalidate_job_snapshots()
        if result and result[0]:
            return alert_from_success_tuple((True, f"Kept '{name}' as a job."))
        return alert_from_success_tuple(tuple(result))
    except Exception as exc:
        return alert_from_success_tuple((False, str(exc)))
