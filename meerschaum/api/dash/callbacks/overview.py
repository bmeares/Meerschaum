#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Overview loads after the page and refreshes every `OVERVIEW_REFRESH_MS`: one callback reads
everything once (`read_overview`) and redraws the parts that changed. Another one starts
the retries of Needs attention, follows them and is the only writer of their stores.
"""

from __future__ import annotations

import json
import hashlib
import time
from datetime import datetime, timedelta, timezone

import dash
from dash.dependencies import ALL, ClientsideFunction, Input, Output, State
from dash.exceptions import PreventUpdate

from meerschaum.utils.typing import Any, Callable, Dict, List, Optional, Tuple
from meerschaum.api.dash import dash_app
from meerschaum.api.dash import attention, overview, pipes_bulk, ui
from meerschaum.api.dash.callbacks import pipes_bulk as bulk_callbacks

#: The parts of the page, each in `overview-<part>-body`.
PARTS = ('attention', 'pipes', 'pipelines', 'jobs', 'runs', 'activity', 'next')


def _viewer(session_data: Optional[Dict[str, Any]]):
    """
    Who is looking at the Overview (`meerschaum.api.dash.access.Viewer`), if they may: a
    signed-in user (or `--no-auth`); else no update. Every part shows only what they may see.
    """
    from meerschaum.api.dash.access import resolve_viewer
    viewer = resolve_viewer(session_data if isinstance(session_data, dict) else {})
    if not (viewer.no_auth or viewer.signed_in):
        raise PreventUpdate
    return viewer


def _instance(store: Optional[Dict[str, Any]], strict: bool = False):
    from meerschaum.api.dash.engine import get_instance
    return get_instance((store or {}).get('instance', None), strict=strict)


def _digest(children: Any) -> str:
    import plotly.utils
    return hashlib.sha1(
        json.dumps(children, cls=plotly.utils.PlotlyJSONEncoder, sort_keys=True).encode('utf-8')
    ).hexdigest()


def read_overview(
    instance: Any,
    viewer: Any,
    session: Optional[Dict[str, Any]] = None,
    retries: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Everything the page shows, for `viewer`: `pipes`, `pipelines`, `jobs`, `runs`, `activity` and
    `attention` (`(rows, {kind: how many})`), each its value or the exception that kept it from
    being read. Nothing here is cached: what a viewer may see is decided at every refresh.
    """
    from meerschaum.api.dash import access, performance
    now = datetime.now(timezone.utc)
    since = now - timedelta(hours=overview.HISTORY_HOURS)
    reads: Dict[str, Callable[[], Any]] = {'jobs': lambda: overview.jobs_summary(viewer)}
    if viewer.can('pipes:read'):
        reads.update({
            'registrations': lambda: access.visible_registrations(viewer, instance),
            'syncs': lambda: attention.read_syncs(instance, since),
            'definitions': lambda: overview._list_pipelines(instance, viewer=viewer),
            'history': lambda: overview._get_runs(instance, overview.MAX_RECENT_READ, viewer=viewer),
            'names': lambda: overview._get_run_activity(instance, since),
            'activity': lambda: performance.metrics(
                str(instance), session, f'{overview.HISTORY_HOURS}h', with_options=False,
                buckets=overview.HISTORY_HOURS,
            ),
        })
    read = overview.read_all(instance, reads)

    def _failed(*names: str) -> Optional[Exception]:
        return next((read[name] for name in names if isinstance(read.get(name), Exception)), None)

    out: Dict[str, Any] = {'jobs': read['jobs'], 'activity': read.get('activity')}
    registrations = read.get('registrations') or []
    statuses, nodes = read['syncs'] if isinstance(read.get('syncs'), tuple) else ({}, [])
    definitions, history = read.get('definitions') or {}, read.get('history') or []
    names = read.get('names') or {}
    pipes = _failed('registrations', 'syncs') or overview.pipes_summary(
        instance, registrations=registrations, statuses=statuses,
    )
    pipelines = _failed('definitions', 'history') or overview.pipelines_summary(
        instance, definitions=definitions, runs=history, activity=({} if isinstance(names, Exception) else names),
    )
    if viewer.can('pipes:read'):
        out.update({'pipes': pipes, 'pipelines': pipelines, 'runs': _failed('history') or overview.recent_runs(
            instance, definitions=({} if isinstance(definitions, Exception) else definitions), runs=history,
        )})
    out['attention'] = _failed('registrations', 'syncs', 'definitions', 'history', 'jobs') or (
        attention.read_attention(
            viewer, instance, registrations, statuses, nodes, pipelines, out['jobs'], retries,
        )
    )
    return out


def build_overview(read: Dict[str, Any], instance_query: Optional[str] = None) -> Dict[str, Any]:
    """The page's parts (`PARTS`) from `read_overview()`."""
    def _part(key: str, what: str, build: Callable[[Any], Any]) -> Any:
        value = read.get(key, None)
        if isinstance(value, PermissionError) or value is None:
            return None
        if isinstance(value, Exception):
            ### The metrics' error can quote their query: the Performance page does not show it either.
            return overview.build_error(f'Could not read {what}' + (f': {value}' if key != 'activity' else ''))
        return build(value)

    jobs = read.get('jobs')
    next_runs = jobs.get('next_runs') if isinstance(jobs, dict) else None
    rows, total = read['attention'] if isinstance(read['attention'], tuple) else ([], {})
    ### Without pipes (or the right to see them) nothing can be said to run.
    idle = not rows and not (isinstance(read.get('pipes'), dict) and read['pipes']['total'])
    return {
        'attention': (
            None if idle or isinstance(read['attention'], Exception)
            else attention.build_attention(rows, total, instance_query)
        ),
        'pipes': _part('pipes', 'the pipes', lambda value: overview.build_pipes_panel(value, instance_query)),
        'pipelines': _part('pipelines', 'the Pipelines', lambda value: overview.build_pipelines_panel(value, instance_query)),
        'jobs': _part('jobs', 'the jobs', overview.build_jobs_panel),
        'runs': _part('runs', 'the runs', lambda value: overview.build_runs(value, instance_query)),
        'activity': _part('activity', 'the activity', lambda value: overview.build_activity(value, instance_query)),
        'next': overview.build_next_runs(next_runs) if next_runs else None,
    }


@dash_app.callback(
    *(Output(f'overview-{part}-body', 'children') for part in PARTS),
    Output('overview-digests', 'data'),
    Output('overview-content', 'hidden'),
    Output('overview-loading', 'hidden'),
    Output('overview-empty', 'hidden'),
    Input('overview-interval', 'n_intervals'),
    Input('overview-retries', 'data'),
    State('overview-store', 'data'),
    State('overview-digests', 'data'),
    State('session-store', 'data'),
)
def render_overview(n_intervals, retries, store, digests, session_data):
    """
    Every part of the page, from one read. A part that would look the same is left alone, so what
    the reader opened, selected or focused stays. An instance without pipes also shows its empty
    state (New pipe, Open terminal); the other parts stay, since jobs are the server's.
    """
    viewer = _viewer(session_data)
    digests = digests if isinstance(digests, dict) else {}
    try:
        read = read_overview(_instance(store), viewer, session=session_data, retries=retries)
        parts = build_overview(read, (store or {}).get('query'))
        empty = isinstance(read.get('pipes'), dict) and not read['pipes']['total']
    except Exception as e:
        parts = {'attention': overview.build_error(f'Could not read the instance: {e}')}
        empty = False
    out, new_digests = [], {}
    for part in PARTS:
        children = parts.get(part, None)
        new_digests[part] = _digest(children)
        out.append(dash.no_update if new_digests[part] == digests.get(part) else children)
    return (
        *out, (dash.no_update if new_digests == digests else new_digests),
        False, True, not empty,
    )


def start_retry(viewer: Any, session_id: Optional[str], instance: Any, kind: str, name: str) -> Dict[str, Any]:
    """
    Retry one row as `viewer`: sync the pipe or the Pipeline, or start the job. The browser named
    it, so everything is checked here (and again by the server that runs it). Returns the row's
    entry of the `overview-retries` store: `{job, started}` while it runs, else
    `{done, success, message}`.
    """
    started = time.time()
    try:
        success, message, job = _start(viewer, session_id, instance, kind, name)
    except Exception as e:
        success, message, job = False, str(e), None
    if success and job:
        return {'job': job, 'started': started}
    return {
        'started': started, 'done': time.time(), 'success': bool(success),
        'message': '' if success else attention.clean_error(message),
    }


def _start(
    viewer: Any, session_id: Optional[str], instance: Any, kind: str, name: str,
) -> Tuple[bool, str, Optional[str]]:
    from meerschaum.api.dash import access
    from meerschaum.api.dash.execute import build_pipe_sysargs, new_console_run_id, run_action
    username = None if viewer.no_auth else viewer.username
    if not (viewer.no_auth or viewer.signed_in):
        return False, "Sign in again.", None

    if kind == 'pipe':
        from meerschaum.api.dash._native_execution import api_only, pipe_action
        unavailable = False, "This pipe is not available.", None
        if name.count('|') != 3:
            return unavailable
        instance_keys, ck, mk, lk = name.split('|')
        if ck == 'mrsm':
            return unavailable
        pipe = access.visible_pipe(ck, mk, lk, instance_keys, viewer=viewer)
        if pipe is None or pipe.get_id() is None:
            return unavailable
        allowed, reason = access.may_run_pipe_action(viewer, pipe, 'sync')
        if not allowed:
            return False, reason, None
        meta = {
            'connector_keys': str(pipe.connector_keys), 'metric_key': str(pipe.metric_key),
            'location_key': (None if pipe.location_key is None else str(pipe.location_key)),
            'instance_keys': str(pipe.instance_keys),
        }
        if api_only(viewer):
            return (*pipe_action(viewer, session_id, meta, 'sync'), None)
        sysargs, reason = build_pipe_sysargs(meta, 'sync', confirmed=True)
        if sysargs is None:
            return False, reason, None
        result = run_action(sysargs, username)
        return result['success'], result['msg'], result['job']

    if kind == 'pipeline':
        allowed, reason = access.may_sync_pipeline(viewer, name, instance)
        if not allowed:
            return False, reason, None
        definition = access.visible_pipelines(instance, viewer=viewer, include_members=False).get(name)
        if not definition:
            return False, f"Pipeline '{name}' is not available.", None
        run_id = new_console_run_id('pipeline')
        result = run_action(
            ['sync', 'pipelines', name, '-i', str(instance), '--run-id', run_id],
            username,
            metadata={'run_id': run_id, 'pipeline': {
                'name': name, 'registry': str(instance),
                'id': definition.get('id'), 'revision': definition.get('revision'),
            }},
        )
        return result['success'], result['msg'], result['job']

    if kind == 'job':
        from meerschaum.api.dash._server_jobs import job_action
        from meerschaum.api.dash.jobs import invalidate_job_snapshots, job_rights
        job = overview.list_jobs(viewer).get(name)
        if job is None:
            return False, "This job is not available.", None
        action = attention.job_retry_action(job)
        if not job_rights(viewer).get(action, False):
            return False, f"Your account may not {action} jobs.", None
        success, message = job_action(name, action, username)
        invalidate_job_snapshots()
        return success, message, None

    return False, "Nothing to retry.", None


def start_retry_all(viewer: Any, session_id: Optional[str], instance: Any, listed: List[str]) -> Dict[str, Any]:
    """
    Sync the `listed` pipes which failed by themselves, then what waited on them, as one job
    (`pipes_bulk.run()`, which checks each one).
    """
    from meerschaum.api.dash import access
    since = datetime.now(timezone.utc) - timedelta(hours=overview.HISTORY_HOURS)
    statuses, nodes = attention.read_syncs(instance, since)
    failed, waiting = attention.failed_pipes(
        viewer, instance, access.visible_registrations(viewer, instance), statuses, nodes, listed,
    )
    return pipes_bulk.run(viewer, session_id, instance, failed, 'sync', waiting=waiting)


def follow_retry_all(viewer: Any, instance: Any, started: Dict[str, Any], session_data: Any) -> Tuple[Any, Any]:
    """
    `(alert, store)` of the job Retry all started: how it ended as the Pipes table says it, once it
    has. A job that synced some of its pipes counts as a success, so the pipes that failed are
    counted from their own records.
    """
    alert, finished, wait = bulk_callbacks.finish_selected_pipes(
        {'job': started.get('job'), 'attempt': started.get('attempt')}, started, session_data,
    )
    if finished is dash.no_update:
        return dash.no_update, {**started, 'attempt': wait['attempt']}
    from meerschaum.api.dash import access
    visible = {
        overview.pipe_ref(str(instance), ck, mk, lk)
        for ck, mk, lk, _ in access.visible_registrations(viewer, instance)
    }
    refs = visible.intersection(ref for ref in started.get('refs') or [] if isinstance(ref, str))
    statuses = overview.get_sync_statuses(instance)
    failed = sum(overview.is_failing(statuses.get(ref)) for ref in refs)
    if failed and failed < len(refs):
        alert = bulk_callbacks._alert_lines(
            [
                ui.status('failed', f"{failed:,} of {pipes_bulk.count_text(len(refs))} failed"),
                bulk_callbacks._output_link(started.get('job')),
            ],
            [str(line) for line in started.get('refused') or []], int(started.get('refused_count') or 0),
            'warning',
        )
    return alert, {}


@dash_app.callback(
    Output('overview-retries', 'data'),
    Output('overview-retry-interval', 'disabled'),
    Output('overview-retry-all', 'data'),
    Output('overview-retry-alert', 'children'),
    Input({'type': 'overview-retry', 'kind': ALL, 'name': ALL}, 'n_clicks'),
    Input('overview-retry-interval', 'n_intervals'),
    State({'type': 'overview-retry', 'kind': ALL, 'name': ALL}, 'id'),
    State('overview-retries', 'data'),
    State('overview-retry-all', 'data'),
    State('overview-store', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def retry_row(clicks, n_intervals, buttons, retries, together, store, session_data):
    """
    Retry a row of Needs attention, or all its pipes, and follow the runs that retries started until
    they end (`start_retry` and `pipes_bulk.run()` check that the viewer may: the buttons' ids
    come from the browser).
    """
    triggered = dash.callback_context.triggered
    trigger = dash.callback_context.triggered_id
    viewer = _viewer(session_data)
    retries = retries if isinstance(retries, dict) else {}
    together = together if isinstance(together, dict) else {}
    updated, followed, alert = attention.follow(viewer, retries), together, dash.no_update
    clicked = isinstance(trigger, dict)
    ### A row drawn anew also triggers its button, without a click.
    if clicked and (not triggered or not triggered[0].get('value')):
        raise PreventUpdate
    if clicked and trigger.get('kind') == attention.RETRY_ALL:
        started, session_id = time.time(), (session_data or {}).get('session-id', None)
        listed = [str(button.get('name')) for button in buttons or [] if button.get('kind') == 'pipe']
        result = start_retry_all(viewer, session_id, _instance(store, strict=True), listed)
        followed, alert, job = {}, bulk_callbacks._alert(result, result['message']), result['job']
        if result['success'] and job:
            count = pipes_bulk.count_text(result['count'])
            followed = {
                'action': 'sync', 'job': job, 'count': result['count'], 'refs': result['refs'],
                'refused': pipes_bulk.refusal_lines(result['refused']), 'refused_count': len(result['refused']),
            }
            alert = bulk_callbacks._alert(
                result, [ui.status('running', f"Syncing {count}"), bulk_callbacks._output_link(job)], running=True,
            )
            updated.update({
                attention.retry_key('pipe', ref): {'job': job, 'started': started, 'together': True}
                for ref in result['refs'] if ref in listed
            })
        elif result['success']:
            alert = bulk_callbacks._alert(result, f"Synced {pipes_bulk.count_text(result['count'])}.")
    elif clicked:
        kind, name = str(trigger.get('kind')), str(trigger.get('name'))
        key = attention.retry_key(kind, name)
        if not attention.is_pending(updated.get(key)):
            updated[key] = start_retry(
                viewer, (session_data or {}).get('session-id', None), _instance(store, strict=True), kind, name,
            )
    elif together.get('job'):
        alert, followed = follow_retry_all(viewer, _instance(store), together, session_data)
    pending = bool(followed.get('job')) or any(attention.is_pending(entry) for entry in updated.values())
    return (
        (dash.no_update if updated == retries else updated), not pending,
        (dash.no_update if followed == together else followed), alert,
    )


### A clicked Retry is disabled at once; the row drawn with its result has a new button.
dash_app.clientside_callback(
    ClientsideFunction(namespace='mrsmOverview', function_name='retrying'),
    Output({'type': 'overview-retry', 'kind': ALL, 'name': ALL}, 'disabled'),
    Input({'type': 'overview-retry', 'kind': ALL, 'name': ALL}, 'n_clicks'),
    prevent_initial_call=True,
)
