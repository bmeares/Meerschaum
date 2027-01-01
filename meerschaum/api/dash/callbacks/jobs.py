"""Route job pages, filter and refresh the Jobs and Runs tables, and handle row actions."""

from __future__ import annotations

import time
import traceback
from datetime import datetime

import dash_bootstrap_components as dbc
from dash import no_update
from dash.dependencies import Input, Output, State, ALL
from dash.exceptions import PreventUpdate

import meerschaum as mrsm
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import ui, _support, job_views, jobs as console_jobs
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.callbacks import job_logs
from meerschaum.api.dash.callbacks.job_controls import manage_job, delete_job, _session_username
from meerschaum.api.dash.callbacks.job_logs import retain_run
from meerschaum.api.dash.components import alert_from_success_tuple, build_icon
from meerschaum.api.dash.job_form import build_new_job_modal
from meerschaum.api.dash.job_logs import job_error
from meerschaum.api.dash.job_views import (
    group_class_name, actions_class_name, build_archived_run_row, build_job_page,
    build_job_row_actions, build_jobs_delete_modal, build_row_result, build_row_status,
    row_class_name,
)
from meerschaum.api.dash.jobs import (
    JOB_FILTER_STATES, JOB_GROUPS, JOBS_FILTER_THRESHOLD, JOBS_REFRESH_MS,
    invalidate_job_snapshots, job_filter_state, job_group, job_health,
    job_last_result, job_last_run, job_next_run,
)
from meerschaum.api.dash.sessions import get_username_from_session
from meerschaum.utils.packages import attempt_import, import_dcc, import_html
from meerschaum.utils.typing import Optional, Dict, Any, List, Tuple

dash = attempt_import('dash', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)

group = CallbackGroup()


#: The tabs of the Jobs page (`/dash/runs` opens `runs`).
JOBS_PAGE_TABS = ('jobs', 'runs')


@group.callback(
    Output('job-output-div', 'children'),
    Input('job-location', 'pathname'),
    State('session-store', 'data'),
    State('job-location', 'search'),
)
def render_job_page_from_url(
    pathname: str,
    session_data: Optional[Dict[str, Any]],
    search: Optional[str] = None,
):
    """
    Load the Jobs page (`/dash/jobs`, or `/dash/runs` for its Runs tab; `?status=stalled` shows
    the jobs in one state, as the Overview's Jobs tile links) or one job's page
    (`/dash/jobs/{name}`).
    """
    is_runs = str(pathname).startswith('/dash/runs')
    if not (str(pathname).startswith('/dash/jobs') or is_runs):
        return no_update

    session_id = (session_data or {}).get('session-id', None)
    rights = console_jobs.job_rights(console_jobs._viewer_of(session_id))

    job_name = pathname.replace('/dash/runs' if is_runs else '/dash/jobs', '').lstrip('/').rstrip('/')
    if job_name:
        job = _support.get_job(job_name)
        if not job.exists() or not console_jobs.job_visible_to_session(job, session_id):
            return ui.page('Job not found', ui.empty_state(
                f"No job is named '{job_name}'",
                actions=html.A('Jobs', href='/dash/jobs', className='btn btn-secondary'),
            ), back=('Jobs', '/dash/jobs'))
        logs = job_logs.read_job_logs(job_name, session_id) if rights.get('logs') else None
        return build_job_page(job, rights if console_jobs._signed_in(session_id) else {}, logs)

    from urllib.parse import parse_qs
    status = parse_qs(str(search or '').lstrip('?')).get('status', [None])[0]
    status = status if status in JOB_FILTER_STATES else None
    return ui.page('Jobs', [
        dbc.Tabs(
            [dbc.Tab(label='Jobs', tab_id='jobs'), dbc.Tab(label='Runs', tab_id='runs')],
            id='jobs-page-tabs',
            active_tab=('runs' if is_runs else 'jobs'),
        ),
        ui.filters(
            dbc.Input(
                id='jobs-filter-input',
                type='search',
                placeholder='Filter jobs',
                debounce=300,
                autoComplete='off',
                class_name='mrsm-search',
            ),
            dbc.Button(
                [JOB_FILTER_STATES.get(status, ''), ' ', build_icon('x')],
                id='jobs-status-filter-clear',
                color='secondary',
                title='Show every job',
                style=({} if status else {'display': 'none'}),
            ),
            id='jobs-filter-div',
            hidden=not status,
        ),
        dcc.Store(id='jobs-status-filter', data=status),
        html.Div(id='jobs-alert-div'),
        html.Div(id='jobs-page-tab-content'),
        build_new_job_modal(),
        build_jobs_delete_modal(),
        ### The refresh (`refresh_jobs_table`): the interval ticks, `gate_jobs_refresh`
        ### forwards a tick unless the viewer is using the table (`jobs-refresh-tick`), and a
        ### job that appeared rebuilds the table (`jobs-structure-changed`, then
        ### `jobs-list-refresh`, when the viewer is not using it either).
        dcc.Interval(id='jobs-list-interval', interval=JOBS_REFRESH_MS, n_intervals=0),
        dcc.Store(id='jobs-refresh-tick', data=None),
        dcc.Store(id='jobs-action-done', data=None),
        dcc.Store(id='jobs-created', data=None),
        dcc.Store(id='jobs-structure-changed', data=None),
        dcc.Store(id='jobs-list-refresh', data=0),
        dcc.Store(id='jobs-rendered-names', data=None),
    ], actions=html.Div(
        dbc.Button('New job', id='jobs-new-button', color='primary'),
        id='jobs-new-button-div',
        hidden=(is_runs or not rights.get('create', False)),
    ), class_name='jobs-page')


def _listed_jobs(is_runs: bool, session_id: Optional[str]) -> Dict[str, Any]:
    """The jobs of a tab the session may see, by name (from one listing: `get_job_snapshots`)."""
    jobs = console_jobs.get_job_snapshots()
    return {
        name: job
        for name, job in sorted(jobs.items())
        if console_jobs.is_automatic_job(job) == is_runs and console_jobs.job_visible_to_session(job, session_id)
    }


def _matches(job, filter_text: Optional[str], status: Optional[str] = None) -> bool:
    """
    Whether a job's name or command contains every word of the filter (and the job is in the
    `status` state, when one is given).
    """
    if status and job_filter_state(job) != status:
        return False
    words = str(filter_text or '').lower().split()
    if not words:
        return True
    try:
        haystack = (job.name + ' ' + ' '.join(job.sysargs)).lower()
    except Exception:
        haystack = str(getattr(job, 'name', '')).lower()
    return all(word in haystack for word in words)


@group.callback(
    Output('jobs-page-tab-content', 'children'),
    Output('jobs-rendered-names', 'data'),
    Output('jobs-filter-div', 'hidden'),
    Output('jobs-new-button-div', 'hidden'),
    Input('jobs-page-tabs', 'active_tab'),
    Input('jobs-filter-input', 'value'),
    Input('jobs-list-refresh', 'data'),
    Input('jobs-status-filter', 'data'),
    State('session-store', 'data'),
)
def render_jobs_page_tab(
    active_tab: Optional[str],
    filter_text: Optional[str],
    refresh: Any,
    status: Optional[str],
    session_data: Optional[Dict[str, Any]],
):
    """
    Build the active tab of the Jobs page: the table of the jobs, or of the console's runs.
    """
    if active_tab not in JOBS_PAGE_TABS:
        raise PreventUpdate
    session_id = (session_data or {}).get('session-id', None)
    is_runs = active_tab == 'runs'
    status = status if status in JOB_FILTER_STATES and not is_runs else None
    content, names, total = build_jobs_tab(
        is_runs, session_id, filter_text=filter_text, status=status, with_total=True,
    )
    return (
        content,
        {'tab': active_tab, 'names': names, 'filter': filter_text or '', 'status': status},
        total <= JOBS_FILTER_THRESHOLD and not filter_text and not status,
        is_runs or not console_jobs.job_rights(console_jobs._viewer_of(session_id)).get('create', False),
    )


@group.callback(
    Output('jobs-status-filter', 'data'),
    Output('jobs-status-filter-clear', 'style'),
    Input('jobs-status-filter-clear', 'n_clicks'),
    prevent_initial_call=True,
)
def clear_jobs_status_filter(n_clicks: Optional[int]):
    """Show every job again (the state filter of an Overview link goes away)."""
    if not n_clicks:
        raise PreventUpdate
    return None, {'display': 'none'}


def build_jobs_tab(
    is_runs: bool,
    session_id: Optional[str],
    filter_text: Optional[str] = None,
    with_total: bool = False,
    status: Optional[str] = None,
):
    """
    The table of a tab: the persistent jobs, or the console's runs (the automatic execution
    workers, then the summaries retained after their output expired). With `with_total`, return
    `(content, names, total)`: the names shown and how many jobs the tab has before filtering.
    """
    listed = _listed_jobs(is_runs, session_id)
    shown = [job for job in listed.values() if _matches(job, filter_text, status)]
    problem, archived = None, []
    if is_runs and console_jobs._viewer_of(session_id).can('jobs:read'):
        from meerschaum.api.dash.execute import execution_request
        try:
            records = execution_request('/execute/runs', get_username_from_session(session_id)) or []
            words = str(filter_text or '').lower().split()
            archived = [
                build_archived_run_row(record) for record in records
                if all(word in str(record.get('name', '')).lower() for word in words)
            ]
        except Exception as exc:
            problem = alert_from_success_tuple((False, f'Unable to load retained summaries: {exc}'))

    if shown or archived:
        ### Each control follows the viewer's job permissions (`job_rights`).
        content = job_views.build_jobs_table(
            shown, authenticated=console_jobs._signed_in(session_id), archived=archived, recent_first=is_runs,
        )
    elif filter_text:
        content = ui.empty_state(f"No {'runs' if is_runs else 'jobs'} match '{filter_text}'", className='jobs-empty')
    elif status:
        content = ui.empty_state(f"No {JOB_FILTER_STATES[status].lower()} jobs", className='jobs-empty')
    else:
        content = ui.empty_state('No runs' if is_runs else 'No jobs', className='jobs-empty')
    if problem is not None:
        content = [problem, content]
    if with_total:
        return content, [job.name for job in shown], len(listed)
    return content


### Forward a refresh tick unless the viewer is using the table: a menu of it is open, or text
### in it is selected (a refresh would close the menu or lose the selection), or the page is not
### visible. The next tick tries again. Without a table (no jobs yet, or none matching the
### filter) the tick goes on too: a job that appears rebuilds the tab.
JOBS_TABLE_BUSY_JS = """
    function jobsTableBusy(table){
        if (!table) return false;
        if (table.querySelector('.dropdown-menu.show')) return true;
        const selection = window.getSelection ? window.getSelection() : null;
        return Boolean(selection && !selection.isCollapsed && (
            table.contains(selection.anchorNode) || table.contains(selection.focusNode)
        ));
    }
"""

group.clientside_callback(
    "function(n){" + JOBS_TABLE_BUSY_JS + """
        if (document.hidden || jobsTableBusy(document.getElementById('jobs-table'))) {
            return dash_clientside.no_update;
        }
        return n;
    }""",
    Output('jobs-refresh-tick', 'data'),
    Input('jobs-list-interval', 'n_intervals'),
    prevent_initial_call=True,
)

### A job appeared (or came back into the filter): rebuild the table, unless the viewer is
### using it (then the next refresh asks again).
group.clientside_callback(
    "function(changed, refresh){" + JOBS_TABLE_BUSY_JS + """
        if (!changed) return dash_clientside.no_update;
        if (jobsTableBusy(document.getElementById('jobs-table'))) return dash_clientside.no_update;
        return (refresh || 0) + 1;
    }""",
    Output('jobs-list-refresh', 'data'),
    Input('jobs-structure-changed', 'data'),
    State('jobs-list-refresh', 'data'),
    prevent_initial_call=True,
)


#: What the refresh sends for each row of the jobs table, in the order of its outputs.
ROW_OUTPUTS = (
    'row_class', 'status', 'status_class', 'last_run', 'last_run_title', 'result', 'result_class',
    'next_run', 'next_run_title', 'actions', 'actions_class', 'error',
)


def table_refresh_outputs(
    row_names: List[str],
    current: Dict[str, List[Any]],
    group_names: List[str],
    group_classes: List[Optional[str]],
    group_counts: List[Any],
    rendered: Dict[str, Any],
    session_id: Optional[str],
    snapshots: Optional[Dict[str, Any]] = None,
    now: Optional[datetime] = None,
) -> Tuple[Any, ...]:
    """
    The outputs of `refresh_jobs_table` from the table's `current` state (a list per name of
    `ROW_OUTPUTS` the browser sends): for each row its group class (a job that went away, or out
    of the filter, is hidden), status, last run and how it ended, next run, error line and (when
    the job's status changed) actions, `no_update` where nothing changed; the groups' classes and
    counts; and `jobs-structure-changed` when a job that is not in the table appeared.
    """
    snapshots = console_jobs.get_job_snapshots() if snapshots is None else snapshots
    is_runs = rendered.get('tab') == 'runs'
    filter_text, status = rendered.get('filter'), rendered.get('status')
    shown = {
        name: job
        for name, job in snapshots.items()
        if console_jobs.is_automatic_job(job) == is_runs
        and console_jobs.job_visible_to_session(job, session_id)
        and _matches(job, filter_text, status)
    }
    rights = console_jobs.job_rights(console_jobs._viewer_of(session_id)) if console_jobs._signed_in(session_id) else {}

    def changed(new, old):
        return no_update if new == old else new

    columns: Dict[str, List[Any]] = {name: [] for name in ROW_OUTPUTS}
    counts = {group: 0 for group, _ in JOB_GROUPS}
    for index, name in enumerate(row_names):
        old = {key: values[index] for key, values in current.items()}
        job = shown.get(name)
        if job is None:
            ### Gone (deleted, or out of the filter): hidden where it is, until it comes back.
            row_class = str(old['row_class'] or 'job-row')
            gone = row_class if 'job-row-gone' in row_class.split() else row_class + ' job-row-gone'
            new = {'row_class': changed(gone, old['row_class'])}
        else:
            counts[job_group(job)] += 1
            health = job_health(job)
            state = console_jobs.job_state(job, health)
            word, status_class = build_row_status(job, health)
            last_run, last_run_title = job_last_run(job, health, now=now)
            next_run, next_run_title = job_next_run(job, health, now=now)
            result, result_class = build_row_result(job_last_result(job, health, state))
            actions_class = actions_class_name(job, 'row')
            new = {
                'row_class': row_class_name(job),
                'status_class': status_class,
                'last_run': last_run,
                'last_run_title': last_run_title,
                'result_class': result_class,
                'next_run': next_run,
                'next_run_title': next_run_title,
                'actions_class': actions_class,
                'error': job_error(job, state, health) if rights.get('logs') else '',
            }
            new = {key: changed(value, old[key]) for key, value in new.items()}
            ### A button being replaced loses a click: only with the job's status.
            if new['actions_class'] is not no_update:
                new['actions'] = build_job_row_actions(job, rights=rights) if rights else []
            if new['status_class'] is not no_update:
                new['status'] = word
            if new['result_class'] is not no_update:
                new['result'] = result
        for key, values in columns.items():
            values.append(new.get(key, no_update))

    out_group_classes, out_group_counts = [], []
    for index, group in enumerate(group_names):
        count = counts.get(group, 0)
        out_group_classes.append(changed(group_class_name(group, count), group_classes[index]))
        out_group_counts.append(changed(str(count), group_counts[index]))
    appeared = sorted(set(shown) - set(row_names))
    structure = {'appeared': appeared, 'at': time.time()} if appeared else no_update
    return (*columns.values(), out_group_classes, out_group_counts, structure)


def _row_prop(kind: str, prop: str, dependency=Output):
    return dependency({'type': kind, 'index': ALL}, prop)


@group.callback(
    _row_prop('job-row', 'className'),
    _row_prop('job-row-status', 'children'),
    _row_prop('job-row-status', 'className'),
    _row_prop('job-row-last-run', 'children'),
    _row_prop('job-row-last-run', 'title'),
    _row_prop('job-row-result', 'children'),
    _row_prop('job-row-result', 'className'),
    _row_prop('job-row-next-run', 'children'),
    _row_prop('job-row-next-run', 'title'),
    _row_prop('job-row-actions', 'children'),
    _row_prop('job-row-actions', 'className'),
    _row_prop('job-row-error', 'children'),
    _row_prop('jobs-group', 'className'),
    _row_prop('jobs-group-count', 'children'),
    Output('jobs-structure-changed', 'data'),
    Input('jobs-refresh-tick', 'data'),
    Input('jobs-action-done', 'data'),
    Input('jobs-created', 'data'),
    State('jobs-rendered-names', 'data'),
    State('session-store', 'data'),
    _row_prop('jobs-group', 'className', State),
    _row_prop('jobs-group-count', 'children', State),
    _row_prop('job-row', 'className', State),
    _row_prop('job-row-status', 'className', State),
    _row_prop('job-row-last-run', 'children', State),
    _row_prop('job-row-last-run', 'title', State),
    _row_prop('job-row-result', 'className', State),
    _row_prop('job-row-next-run', 'children', State),
    _row_prop('job-row-next-run', 'title', State),
    _row_prop('job-row-actions', 'className', State),
    _row_prop('job-row-error', 'children', State),
    prevent_initial_call=True,
)
def refresh_jobs_table(
    tick, action_done, created, rendered, session_data, group_classes, group_counts, *row_states,
):
    """
    Refresh the table in place (every `JOBS_REFRESH_MS`, and after an action): what changed in
    each row, and the groups' counts. Nothing is rebuilt, so the page keeps its scroll position,
    open menus, filter and selection; a job that is not in the table yet rebuilds it (through
    `jobs-structure-changed`).
    """
    if not rendered or rendered.get('tab') not in JOBS_PAGE_TABS:
        raise PreventUpdate
    outputs = dash.callback_context.outputs_list
    row_names = [item['id']['index'] for item in outputs[0]]
    group_names = [item['id']['index'] for item in outputs[len(ROW_OUTPUTS)]]
    session_id = (session_data or {}).get('session-id', None)
    try:
        snapshots = console_jobs.get_job_snapshots()
    except Exception:
        raise PreventUpdate
    ### The states the browser sends: `ROW_OUTPUTS` without the children built from another one.
    names = [name for name in ROW_OUTPUTS if name not in ('status', 'result', 'actions')]
    return table_refresh_outputs(
        row_names, dict(zip(names, row_states)), group_names, group_classes, group_counts, rendered,
        session_id, snapshots=snapshots,
    )


@group.callback(
    Output('jobs-alert-div', 'children', allow_duplicate=True),
    Output('jobs-action-done', 'data'),
    Output('jobs-delete-modal', 'is_open'),
    Output('jobs-delete-target', 'data'),
    Output('jobs-delete-title', 'children'),
    Output('jobs-delete-label', 'children'),
    Output('jobs-delete-name-input', 'value'),
    Output('jobs-delete-name-input', 'placeholder'),
    Output('jobs-delete-alert-div', 'children'),
    Input({'type': 'job-row-action', 'action': ALL, 'index': ALL}, 'n_clicks'),
    Input('jobs-delete-cancel-button', 'n_clicks'),
    Input('jobs-delete-confirm-button', 'n_clicks'),
    State('jobs-delete-target', 'data'),
    State('jobs-delete-name-input', 'value'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def jobs_table_action(row_clicks, cancel_clicks, confirm_clicks, target, typed_name, session_data):
    """
    A jobs table row's action: Start, Resume, Pause, Stop and Restart run at once (the row
    then refreshes in place); Delete opens the page's delete dialog for the job, which deletes
    it once its name is typed.
    """
    ctx = dash.callback_context
    trigger = ctx.triggered_id
    value = ctx.triggered[0]['value'] if ctx.triggered else None
    session_id = (session_data or {}).get('session-id', None)
    rights = console_jobs.job_rights(console_jobs._viewer_of(session_id))
    username = get_username_from_session(session_id)

    def outputs(alert=no_update, done=no_update, is_open=no_update, target_=no_update,
                title=no_update, label=no_update, typed=no_update, placeholder=no_update,
                modal_alert=no_update):
        return alert, done, is_open, target_, title, label, typed, placeholder, modal_alert

    if trigger == 'jobs-delete-cancel-button':
        if not cancel_clicks:
            raise PreventUpdate
        return outputs(is_open=False, target_=None, typed='', modal_alert=[])

    if trigger == 'jobs-delete-confirm-button':
        if not confirm_clicks or not target:
            raise PreventUpdate
        if not rights.get('delete', False):
            return outputs(modal_alert=alert_from_success_tuple(
                (False, f"User '{username}' may not delete jobs.")
            ))
        if (typed_name or '').strip() != target:
            return outputs(modal_alert=alert_from_success_tuple((False, "Type the job's name to delete it.")))
        try:
            job = _support.get_job(target)
        except Exception:
            job = None
        if job is None or not job.exists() or not console_jobs.job_visible_to_session(job, session_id):
            invalidate_job_snapshots()
            return outputs(done=time.time(), is_open=False, target_=None, typed='', modal_alert=[])
        try:
            success, msg = delete_job(job)
        except Exception:
            success, msg = False, traceback.format_exc()
        invalidate_job_snapshots()
        if not success:
            return outputs(modal_alert=alert_from_success_tuple((success, msg)))
        return outputs(
            alert=alert_from_success_tuple((True, f"Deleted job '{target}'.")),
            done=time.time(), is_open=False, target_=None, typed='', modal_alert=[],
        )

    if not isinstance(trigger, dict) or not value:
        raise PreventUpdate
    job_name, action = trigger.get('index'), trigger.get('action')
    if action == 'delete':
        if not rights.get('delete', False):
            raise PreventUpdate
        return outputs(
            is_open=True,
            target_=job_name,
            title=['Delete job ', html.B(job_name), '?'],
            label=['Type ', html.Code(job_name), ' to confirm'],
            typed='',
            placeholder=job_name,
            modal_alert=[],
        )
    if not rights.get(action, False):
        return outputs(alert=alert_from_success_tuple((False, f"User '{username}' may not {action} jobs.")))
    try:
        job = _support.get_job(job_name)
    except Exception:
        job = None
    if job is None or not job.exists() or not console_jobs.job_visible_to_session(job, session_id):
        raise PreventUpdate
    if action == 'retain':
        return outputs(alert=retain_run(job_name, username), done=time.time())
    if action not in ('start', 'stop', 'pause', 'restart'):
        return outputs(alert=alert_from_success_tuple((False, f"Invalid action '{action}'.")))
    old_status = job.status
    try:
        success, msg = manage_job(job, action, _session_username(console_jobs._viewer_of(session_id)))
    except Exception:
        success, msg = False, traceback.format_exc()
    ### Wait (briefly) for the status to change, so the row moves with this refresh.
    begin = time.perf_counter()
    interval = mrsm.get_config('system', 'cli', 'refresh_seconds')
    while success and action != 'restart' and (time.perf_counter() - begin) < 1.0:
        if job.status != old_status:
            break
        time.sleep(interval)
    invalidate_job_snapshots()
    return outputs(alert=alert_from_success_tuple((success, msg)), done=time.time())


@group.callback(
    Output('jobs-delete-confirm-button', 'disabled'),
    Input('jobs-delete-name-input', 'value'),
    State('jobs-delete-target', 'data'),
)
def enable_jobs_delete_confirm(typed_name: Optional[str], target: Optional[str]):
    """The table's Delete is enabled once the job's name has been typed."""
    return not target or (typed_name or '').strip() != target
