#! /usr/bin/env python3
# vim:fenc=utf-8

"""
Callbacks of the Pipes table's selection: Select all, Sync, Verify, Add tag and Remove tag.
`assets/pipes.js` keeps the selection (`pipes-selection`); `pipes_bulk.py` checks and runs it.
"""

import time
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import dash
from dash.dependencies import Input, Output, State
from dash.exceptions import PreventUpdate
import dash_bootstrap_components as dbc

from meerschaum.api.dash import access, engine, pipes_bulk, pipes_table, ui
from meerschaum.api import CHECK_UPDATE
from meerschaum.utils.packages import import_html, import_dcc
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)


def _selection(rows_store: Any, selection: Any, session_data: Any):
    """`(viewer, instance, refs)` of a selection the viewer may act on, else no update."""
    viewer = access.resolve_viewer(session_data)
    if not rows_store or not viewer.can_read_pipes or not viewer.can('pipes:write'):
        raise PreventUpdate
    try:
        instance = engine.get_instance(rows_store.get('instance'), strict=True)
    except Exception:
        raise PreventUpdate
    return viewer, instance, pipes_bulk.selected_refs(selection, str(instance))


def result_alert(result: Dict[str, Any], message: Any, running: bool = False) -> Any:
    """What an action did, and each pipe it refused."""
    refused_count = len(result['refused'])
    return lines_alert(
        message, pipes_bulk.refusal_lines(result['refused']), refused_count,
        'info' if running else 'danger' if not result['success'] else 'warning' if refused_count else 'success',
    )


def lines_alert(message: Any, refused: List[str], refused_count: int, color: str) -> Any:
    return dbc.Alert(
        [
            html.Div(message, className='pipes-bulk-message'),
            html.Details(
                [
                    html.Summary(f"{pipes_bulk.count_text(refused_count)} refused"),
                    html.Ul([html.Li(line) for line in refused]),
                ],
                open=refused_count <= 3,
            ) if refused else None,
        ],
        color=color,
        dismissable=True,
    )


def left_out(count: Any) -> Any:
    """The pipes which waited on a failed one and were not started with it (Retry on the Overview)."""
    return f"Left out: {pipes_bulk.count_text(int(count))} which waited on them" if count else None


def output_link(job: Optional[str]) -> Any:
    return dcc.Link('Output', href='/dash/jobs/' + quote(str(job), safe='')) if job else None


def select_matching_pipes(n_clicks, rows_store, search, status, scope, sort, session_data):
    """Every pipe the filters leave, in the table's order (at most `pipes_bulk.MAX_SELECTED`)."""
    if not n_clicks:
        raise PreventUpdate
    viewer, _, _ = _selection(rows_store, None, session_data)
    instance, rows = pipes_table.store_rows(rows_store, viewer=viewer)
    matching, _, _, _ = pipes_table.visible_rows(
        rows, pipes_table.known_stats(instance, rows), search, status,
        column=str((sort or {}).get('column') or 'pipe'), ascending=bool((sort or {}).get('ascending', True)),
        page_size=pipes_bulk.MAX_SELECTED, scope=scope, me=pipes_table.viewer_summary(viewer),
    )
    return {'refs': [row['ref'] for row in matching], 'at': time.time()}


def run_on_selected_pipes(sync_clicks, verify_clicks, selection, rows_store, session_data):
    """Sync or verify the selected pipes as one job; `assets/pipes.js` follows it to its end."""
    action = {
        'pipes-bulk-sync': 'sync', 'pipes-bulk-verify': 'verify',
    }.get(dash.callback_context.triggered_id)
    if not action or not {'sync': sync_clicks, 'verify': verify_clicks}[action]:
        raise PreventUpdate
    viewer, instance, refs = _selection(rows_store, selection, session_data)
    asked = time.time()
    result = pipes_bulk.run(viewer, (session_data or {}).get('session-id'), instance, refs, action)
    if not result['success']:
        return dash.no_update, result_alert(result, result['message'])
    running, done = pipes_bulk.ACTION_LABELS[action]
    count = pipes_bulk.count_text(result['count'])
    job = result['job']
    if job is None:
        pipes_table.clear_cache()
        return {'action': action, 'at': time.time()}, result_alert(result, f"{done} {count}.")
    return (
        {
            'action': action, 'job': job, 'stream': result['stream'], 'count': result['count'], 'at': asked,
            'refs': result['refs'],
            ### The alert of the end names them again.
            'refused': pipes_bulk.refusal_lines(result['refused']), 'refused_count': len(result['refused']),
        },
        result_alert(result, [ui.status('running', f"{running} {count}"), output_link(job)], running=True),
    )


def finish_selected_pipes(check, started, session_data):
    """
    Say how the job ended, once it has (the table then reads its pipes again:
    `load_pipes_rows`). `(alert, finished, wait)`: a job still running, or one whose result is not
    written yet, is asked about again (`wait`, `assets/pipes.js`).
    """
    viewer = access.resolve_viewer(session_data)
    if (
        not isinstance(check, dict) or not isinstance(started, dict) or not viewer.can_read_pipes
        or not started.get('job') or check.get('job') != started['job']
    ):
        raise PreventUpdate
    from meerschaum.api.dash.jobs import get_job_snapshots
    name = str(started['job'])
    try:
        attempt = max(0, int(check.get('attempt') or 0))
    except (TypeError, ValueError, OverflowError):
        attempt = 0
    try:
        job = access.filter_jobs(viewer, get_job_snapshots(max_age=0)).get(name)
    except Exception:
        job = None
    success = pipes_bulk.job_success(job)
    if success is None and ((job is not None and job.status != 'stopped') or attempt < pipes_bulk.RESULT_ATTEMPTS):
        ### A job seen running resets the attempts: only a missing result runs out of them.
        running = job is not None and job.status != 'stopped'
        return dash.no_update, dash.no_update, {
            'job': name, 'attempt': 0 if running else attempt + 1, 'checks': int(check.get('checks') or 0) + 1,
        }
    action = str(started.get('action') or '')
    done = pipes_bulk.ACTION_LABELS.get(action, ('', 'Finished'))[1]
    count = pipes_bulk.count_text(int(started.get('count') or 0))
    failed = unknown = pipes = 0
    if success is not None and isinstance(started.get('refs'), list):
        pipes_table.clear_cache()
        failed, unknown, pipes = pipes_bulk.outcomes_since(viewer, started['refs'], started.get('at'))
    some = 0 < failed < pipes
    unread = f"The result of {pipes_bulk.count_text(unknown)} is not known"
    message = (
        ui.status('failed', f"{failed:,} of {pipes_bulk.count_text(pipes)} failed") if some and not unknown
        else ui.status('failed', f"{failed:,} of {pipes_bulk.count_text(pipes)} failed. {unread}") if some
        else ui.status('failed', f"Could not {action} {count}") if failed
        else ui.status(None, f"{done} {pipes_bulk.count_text(pipes - unknown)}. {unread}") if success and 0 < unknown < pipes
        else ui.status(None, unread) if success and unknown
        else ui.status('succeeded', f"{done} {count}") if success
        else ui.status('failed', f"Could not {action} every pipe") if success is False
        else ui.status(None, "The job's result is not available")
    )
    refused = [str(line) for line in started.get('refused') or []]
    color = (
        'warning' if some else 'danger' if failed or success is False
        else 'warning' if refused or unknown or success is None else 'success'
    )
    return (
        lines_alert([message, left_out(started.get('left')), output_link(name)], refused, int(started.get('refused_count') or 0), color),
        time.time(),
        dash.no_update,
    )


def open_tag_dialog(tag_clicks, untag_clicks, selection, rows_store, session_data):
    """Ask for the tag to add, or which of the selected pipes' tags to remove."""
    remove = dash.callback_context.triggered_id == 'pipes-bulk-untag'
    if not (untag_clicks if remove else tag_clicks):
        raise PreventUpdate
    viewer, instance, refs = _selection(rows_store, selection, session_data)
    title = f"{'Remove a tag from' if remove else 'Add a tag to'} {pipes_bulk.count_text(len(refs))}"
    tags = pipes_bulk.removable_tags(viewer, instance, refs) if remove else []
    known = [] if remove else pipes_table.filter_options(
        instance, viewer=viewer, max_age=pipes_table.LISTING_TTL_SECONDS,
    )['tags']
    return (
        True, title, '',
        [{'label': f"{tag} ({pipes_bulk.count_text(count)})", 'value': tag} for tag, count in tags],
        (tags[0][0] if tags else None),
        remove, not remove,
        ('Remove tag' if remove else 'Add tag'),
        ('remove' if remove else 'add'),
        [html.Option(value=tag) for tag in known],
        (
            f"Select at most {pipes_bulk.count_text(pipes_bulk.MAX_TAGGED)}." if len(refs) > pipes_bulk.MAX_TAGGED
            else "These pipes have no tags to remove." if remove and not tags else ''
        ),
    )


def change_selected_tags(clicks, submits, mode, typed, chosen, selection, rows_store, session_data):
    """Add the tag to the selected pipes, or remove it; the table then reads them again."""
    if not clicks and not submits:
        raise PreventUpdate
    viewer, instance, refs = _selection(rows_store, selection, session_data)
    remove = mode == 'remove'
    tag = str((chosen if remove else typed) or '').strip()
    result = pipes_bulk.change_tag(viewer, instance, refs, tag, remove=remove)
    if not result['success'] and not result['refused']:
        return dash.no_update, result['message'], dash.no_update, dash.no_update
    verb = 'Removed' if remove else 'Added'
    message = [f"{verb} ", ui.tag(tag), f" {'from' if remove else 'to'} {pipes_bulk.count_text(result['count'])}."]
    return False, '', result_alert(result, message), (time.time() if result['count'] else dash.no_update)


def close_tag_dialog(n_clicks):
    if not n_clicks:
        raise PreventUpdate
    return False


def register_callbacks(app: Any) -> None:
    """Register the selection's callbacks on `app` once."""
    if getattr(app, '_mrsm_pipes_bulk_registered', False):
        return
    setattr(app, '_mrsm_pipes_bulk_registered', True)

    app.callback(
        Output('pipes-select-refs', 'data'),
        Input('pipes-select-matching', 'n_clicks'),
        State('pipes-rows-store', 'data'),
        State('pipes-search', 'value'),
        State('pipes-status-select', 'value'),
        State('pipes-scope-select', 'value', allow_optional=True),
        State('pipes-sort-store', 'data'),
        State('session-store', 'data'),
        prevent_initial_call=True,
    )(select_matching_pipes)

    app.callback(
        Output('pipes-bulk-job', 'data'),
        Output('pipes-bulk-alert', 'children'),
        Input('pipes-bulk-sync', 'n_clicks'),
        Input('pipes-bulk-verify', 'n_clicks'),
        State('pipes-selection', 'data'),
        State('pipes-rows-store', 'data'),
        State('session-store', 'data'),
        prevent_initial_call=True,
    )(run_on_selected_pipes)

    app.callback(
        Output('pipes-bulk-alert', 'children', allow_duplicate=True),
        Output('pipes-bulk-finished', 'data'),
        Output('pipes-bulk-wait', 'data'),
        Input('pipes-bulk-check', 'data'),
        State('pipes-bulk-job', 'data'),
        State('session-store', 'data'),
        prevent_initial_call=True,
    )(finish_selected_pipes)

    app.callback(
        Output('pipes-tag-modal', 'is_open'),
        Output('pipes-tag-title', 'children'),
        Output('pipes-tag-input', 'value'),
        Output('pipes-tag-select', 'options'),
        Output('pipes-tag-select', 'value'),
        Output('pipes-tag-add-field', 'hidden'),
        Output('pipes-tag-remove-field', 'hidden'),
        Output('pipes-tag-confirm', 'children'),
        Output('pipes-tag-mode', 'data'),
        Output('pipes-tag-options', 'children'),
        Output('pipes-tag-error', 'children', allow_duplicate=True),
        Input('pipes-bulk-tag', 'n_clicks'),
        Input('pipes-bulk-untag', 'n_clicks'),
        State('pipes-selection', 'data'),
        State('pipes-rows-store', 'data'),
        State('session-store', 'data'),
        prevent_initial_call=True,
    )(open_tag_dialog)

    app.callback(
        Output('pipes-tag-modal', 'is_open', allow_duplicate=True),
        Output('pipes-tag-error', 'children'),
        Output('pipes-bulk-alert', 'children', allow_duplicate=True),
        Output('pipes-tags-changed', 'data'),
        Input('pipes-tag-confirm', 'n_clicks'),
        Input('pipes-tag-input', 'n_submit'),
        State('pipes-tag-mode', 'data'),
        State('pipes-tag-input', 'value'),
        State('pipes-tag-select', 'value'),
        State('pipes-selection', 'data'),
        State('pipes-rows-store', 'data'),
        State('session-store', 'data'),
        prevent_initial_call=True,
    )(change_selected_tags)

    app.callback(
        Output('pipes-tag-modal', 'is_open', allow_duplicate=True),
        Input('pipes-tag-cancel', 'n_clicks'),
        prevent_initial_call=True,
    )(close_tag_dialog)

    ### The selection and the active filters are the browser's (`assets/pipes.js`).
    app.clientside_callback(
        "function(answer) { if (answer && window.mrsmPipes) window.mrsmPipes.selectMatching(answer.refs); return dash_clientside.no_update; }",
        Output('pipes-bulk-dummy', 'children'),
        Input('pipes-select-refs', 'data'),
    )

    app.clientside_callback(
        "function(started) { if (started && window.mrsmPipes) window.mrsmPipes.followBulk(started); return dash_clientside.no_update; }",
        Output('pipes-bulk-dummy', 'title'),
        Input('pipes-bulk-job', 'data'),
    )

    app.clientside_callback(
        "function(wait) { if (wait && window.mrsmPipes) window.mrsmPipes.checkBulkLater(wait); return dash_clientside.no_update; }",
        Output('pipes-bulk-dummy', 'lang'),
        Input('pipes-bulk-wait', 'data'),
    )

    app.clientside_callback(
        """
        function(connectors, metrics, locations, tags, status, scope) {
            return window.mrsmPipes.activeFilters({
                'pipes-connector-keys-dropdown': connectors, 'pipes-metric-keys-dropdown': metrics,
                'pipes-location-keys-dropdown': locations, 'pipes-tags-dropdown': tags,
                'pipes-status-select': status, 'pipes-scope-select': scope,
            });
        }
        """,
        Output('pipes-active-filters', 'children'),
        Output('pipes-active-filters-row', 'hidden'),
        Output('pipes-filters-button', 'children'),
        Input('pipes-connector-keys-dropdown', 'value'),
        Input('pipes-metric-keys-dropdown', 'value'),
        Input('pipes-location-keys-dropdown', 'value'),
        Input('pipes-tags-dropdown', 'value'),
        Input('pipes-status-select', 'value'),
        Input('pipes-scope-select', 'value'),
    )
