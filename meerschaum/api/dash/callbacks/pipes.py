#! /usr/bin/env python3
# vim:fenc=utf-8

"""
Load, fill, render and sort the table at `/dash/pipes`.
"""

import json
import time
from typing import Optional, Dict, Any

import dash
from dash.dependencies import Input, Output, State
from dash.exceptions import PreventUpdate

from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash import (
    access, connectors, pipe_jobs, pipe_stats, pipes_bulk, pipes_cache, pipes_table,
    pipes_table_html,
)
from meerschaum.api.dash.callbacks import pipes_filters


group = CallbackGroup()

#: The direction a column sorts in when its header is first clicked.
DEFAULT_ASCENDING = {'pipe': True, 'rows': False, 'sync_time': False, 'status': True, 'team': True}


@group.callback(
    Output('pipes-rows-store', 'data'),
    Output('pipes-alert', 'children'),
    Input('pipes-location', 'search'),
    Input('pipes-refresh-button', 'n_clicks'),
    State('pipes-location', 'pathname'),
    State('pipes-page-meta', 'data'),
    State('session-store', 'data'),
    State('pipes-rows-store', 'data'),
    Input('pipes-tags-changed', 'data'),
    Input('pipes-bulk-finished', 'data'),
)
def load_pipes_rows(
    search, refresh_clicks, pathname, page_meta, session_data, rows_store=None, tags_changed=None,
    bulk_finished=None,
):
    """
    Read the pipes matching the URL's filters (keys, tags and targets only: fast) and tell the
    page which rows it shows: they stay on the server (`pipes_table.store_rows`). Refresh, and an
    action on the selected pipes, forget every statistic. A URL that changed only its search or
    status keeps the rows (those narrow the table without a new read).
    """
    viewer = access.resolve_viewer(session_data)
    if not pipes_filters.is_table_path(pathname) or not viewer.can_read_pipes:
        raise PreventUpdate
    refreshed = {
        'pipes-refresh-button': refresh_clicks,
        'pipes-tags-changed': tags_changed,
        'pipes-bulk-finished': bulk_finished,
    }.get(dash.callback_context.triggered_id)
    if refreshed is not None:
        if not refreshed:
            raise PreventUpdate
        pipes_cache.clear_cache()
    filters = pipes_table.filters_from_search(search)
    instance_keys = (page_meta or {}).get('instance') or connectors.default_instance_keys()
    rows_key = pipes_table.rows_key(filters, instance_keys)
    if (
        not refreshed
        and isinstance(rows_store, dict)
        and rows_store.get('rows_key') == rows_key
    ):
        raise PreventUpdate
    store = {
        'instance': instance_keys,
        'filters': {key: filters[key] for key, _ in pipes_filters.KEY_FILTERS},
        ### A failed read (no key) is tried again on the next change of the URL.
        'rows_key': None,
        'loaded': time.time(),
        ### Whether the Team column has anything to say.
        'teams': bool(viewer.own_teams),
    }
    if not refreshed and (page_meta or {}).get('instance_blocked'):
        return store, []
    from meerschaum.api.dash import instances
    instance = None
    try:
        instance = instances.get_instance(instance_keys, strict=True)
        rows = pipes_table.list_rows(
            instance, viewer=viewer, max_age=pipes_filters.SAME_LOAD_SECONDS, **store['filters'],
        )
    except Exception as e:
        return store, alert_from_success_tuple((
            False,
            f"Failed to get pipes for instance '{instance_keys}':\n{pipes_table.error_text(e, instance)}",
        ))
    store['rows_key'] = rows_key
    store['teams'] = bool(store['teams'] or any(row.get('team') for row in rows))
    return store, []


def _sort_args(sort: Optional[Dict[str, Any]]):
    sort = sort or {}
    column = sort.get('column', 'pipe')
    if column not in dict(pipes_table.SORT_COLUMNS):
        column = 'pipe'
    return column, bool(sort.get('ascending', True))


### After each render of the table, ask for the statistics it still needs in a new chain of
### callbacks: chained to the rows, the render would wait for the statistics (Dash holds a callback
### while another one writing its inputs is pending), and chained through an output of the render,
### the statistics would not render again (a cycle of callbacks runs once per chain).
group.clientside_callback(
    """
    function(rendered) {
        if (window.mrsmPipes) window.mrsmPipes.rendered(rendered);
        if (!rendered || rendered.complete) return dash_clientside.no_update;
        setTimeout(function () {
            if (window.location.pathname.replace(/\\/+$/, '') !== '/dash/pipes'
                || !document.getElementById('pipes-table-body')) return;
            dash_clientside.set_props('pipes-stats-request', {data: rendered});
        }, 0);
        return dash_clientside.no_update;
    }
    """,
    Output('pipes-stats-dummy', 'children'),
    Input('pipes-render-done', 'data'),
)


@group.callback(
    Output('pipes-stats-store', 'data'),
    Input('pipes-stats-request', 'data'),
    State('pipes-rows-store', 'data'),
    State('pipes-sort-store', 'data'),
    State('pipes-search', 'value'),
    State('pipes-status-select', 'value'),
    State('session-store', 'data'),
    State('pipes-scope-select', 'value', allow_optional=True),
    prevent_initial_call=True,
)
def fill_pipes_stats(rendered, rows_store, sort, search, status, session_data, scope=None):
    """
    After the table renders, read the slow columns (rows, sync time) of the rows on screen, or of
    every matching row when sorting by one of them or listing the pipes never synced; the table
    then renders again with what the server knows. A long read answers in steps
    (`STATS_BUDGET_SECONDS`), and asks for the next one the same way.
    """
    viewer = access.resolve_viewer(session_data)
    if not rows_store or not isinstance(rendered, dict) or not viewer.can_read_pipes:
        raise PreventUpdate
    try:
        instance, rows = pipes_table.store_rows(rows_store, viewer=viewer)
    except Exception:
        raise PreventUpdate
    column, ascending = _sort_args(sort)
    needed, _ = pipes_table.rows_needing_stats(
        rows, pipe_stats.known_stats(instance, rows), search, status, column, ascending,
        int(rendered.get('page') or 1), scope=scope, me=pipes_table.viewer_summary(viewer),
    ) if rows else ([], 0)
    if not needed or not pipe_stats.compute_stats(
        str(instance), needed, viewer=viewer, budget=pipes_table.STATS_BUDGET_SECONDS,
    ):
        raise PreventUpdate
    return {'at': time.time()}


@group.callback(
    Output('pipes-table-markdown', 'children'),
    Output('pipes-summary', 'children'),
    Output('pipes-pagination', 'max_value'),
    Output('pipes-pagination', 'active_page'),
    Output('pipes-pagination-div', 'hidden'),
    Output('pipes-render-done', 'data'),
    Input('pipes-rows-store', 'data'),
    Input('pipes-stats-store', 'data'),
    Input('pipes-search', 'value'),
    Input('pipes-status-select', 'value'),
    Input('pipes-sort-store', 'data'),
    Input('pipes-pagination', 'active_page'),
    Input('pipes-scope-select', 'value', allow_optional=True),
    State('pipes-page-meta', 'data'),
    State('session-store', 'data'),
)
def render_pipes_table(rows_store, stats_read, search, status, sort, page, scope, page_meta, session_data=None):
    """
    Search, filter, sort and page the rows (the table's HTML) with what is known of them;
    `pipes-render-done` then asks for the statistics the page still needs (above).
    """
    viewer = access.resolve_viewer(session_data)
    if not rows_store or not viewer.can_read_pipes:
        raise PreventUpdate
    if dash.callback_context.triggered_id in (
        'pipes-search', 'pipes-status-select', 'pipes-sort-store', 'pipes-scope-select',
    ):
        page = 1
    try:
        instance, rows = pipes_table.store_rows(rows_store, viewer=viewer)
    except Exception:
        instance, rows = None, []
    stats = pipe_stats.known_stats(instance, rows) if rows else {}
    column, ascending = _sort_args(sort)
    me = pipes_table.viewer_summary(viewer)
    page_rows, page, num_pages, num_matching = pipes_table.visible_rows(
        rows, stats, search, status, column, ascending, page or 1, scope=scope, me=me,
    )
    needed, candidates = pipes_table.rows_needing_stats(
        rows, stats, search, status, column, ascending, page, scope=scope, me=me,
    ) if rows else ([], 0)
    ### An order (or a list of pipes never synced) that is not known yet is not shown.
    loading = bool(needed and candidates)
    if page_rows and not loading:
        jobs = pipe_jobs.get_jobs_index(str(instance), page_rows)
        stats.update({row['ref']: {**stats[row['ref']], 'jobs': jobs.get(row['ref'], [])} for row in page_rows})
    table = pipes_table_html.render_table_html(
        page_rows, stats, (page_meta or {}).get('global'),
        sort={'column': column, 'ascending': ascending},
        empty_text=('No pipes match.' if rows else 'No pipes yet.'),
        loading=loading,
        progress=(f"{candidates - len(needed):,} of {candidates:,}" if loading else ''),
        show_team=bool(rows_store.get('teams', True)),
        selectable=viewer.can('pipes:write'),
    )
    summary = pipes_table.summary_text(num_matching, len(rows), page, num_pages)
    rendered = {
        'page': page,
        'at': time.time(),
        'complete': not needed,
        ### What the selected rows were chosen from (`assets/pipes.js` drops them when it changes).
        'filters': json.dumps([rows_store.get('rows_key'), str(search or '').split(), status, scope]),
        'matching': num_matching,
        'most': pipes_bulk.MAX_SELECTED,
    }
    return table, summary, num_pages, page, num_pages <= 1 or loading, rendered


@group.callback(
    Output('pipes-sort-store', 'data'),
    Output('pipes-sort-select', 'value'),
    Input('pipes-sort-click', 'data'),
    Input('pipes-sort-select', 'value'),
    State('pipes-sort-store', 'data'),
    prevent_initial_call=True,
)
def sort_pipes(click, select_value, sort):
    """
    Sort by a header (`pipes-sort-click`, from `assets/pipes.js`; again: the other direction) or
    by the phone's Sort select.
    """
    trigger = dash.callback_context.triggered_id
    column, ascending = _sort_args(sort)
    if trigger == 'pipes-sort-select':
        try:
            new_column, direction = str(select_value).split(':', 1)
        except ValueError:
            raise PreventUpdate
        if new_column not in dict(pipes_table.SORT_COLUMNS):
            raise PreventUpdate
        new_sort = {'column': new_column, 'ascending': direction != 'desc'}
        if new_sort == {'column': column, 'ascending': ascending}:
            raise PreventUpdate
        return new_sort, dash.no_update
    if trigger != 'pipes-sort-click' or not isinstance(click, dict):
        raise PreventUpdate
    new_column = str(click.get('column') or '')
    if new_column not in dict(pipes_table.SORT_COLUMNS):
        raise PreventUpdate
    new_ascending = (not ascending) if new_column == column else DEFAULT_ASCENDING.get(new_column, True)
    return (
        {'column': new_column, 'ascending': new_ascending},
        f"{new_column}:{'asc' if new_ascending else 'desc'}",
    )
