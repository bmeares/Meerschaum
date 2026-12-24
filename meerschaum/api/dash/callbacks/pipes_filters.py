#! /usr/bin/env python3
# vim:fenc=utf-8

"""
Callbacks of the Pipes table's filters and its address: each follows the other
(`assets/pipes_table.js` tells of a navigation).
"""

from typing import Any, Dict, List, Optional

import dash
from dash.dependencies import Input, Output, State
from dash.exceptions import PreventUpdate

from meerschaum.api.dash import access, pipes_table

#: The keys filters' dropdowns, in order.
KEY_FILTERS = (
    ('connector_keys', 'pipes-connector-keys-dropdown'),
    ('metric_keys', 'pipes-metric-keys-dropdown'),
    ('location_keys', 'pipes-location-keys-dropdown'),
    ('tags', 'pipes-tags-dropdown'),
)

#: The filters and the rows of one page load read the instance's pipes once.
SAME_LOAD_SECONDS: float = 2.0


def is_table_path(pathname: Optional[str]) -> bool:
    """Whether a path is the table's."""
    return str(pathname or '').rstrip('/') == '/dash/pipes'


def init_pipes_filters(pathname, search, page_meta, session_data):
    """Fill the key and tag filters from the URL and the instance's keys."""
    viewer = access.resolve_viewer(session_data)
    if not is_table_path(pathname) or not viewer.can_read_pipes:
        raise PreventUpdate
    filters = pipes_table.filters_from_search(search)
    instance_keys = (page_meta or {}).get('instance') or pipes_table.global_instance_keys()
    from meerschaum.api.dash import engine
    try:
        options = pipes_table.filter_options(
            engine.get_instance(instance_keys, strict=True),
            viewer=viewer,
            max_age=SAME_LOAD_SECONDS,
        )
    except Exception:
        options = {key: [] for key, _ in KEY_FILTERS}
    out_options, out_values = [], []
    for key, _ in KEY_FILTERS:
        selected = [str(value) for value in filters.get(key, [])]
        out_options.append(sorted(set(options.get(key, [])) | set(selected), key=str.lower))
        out_values.append(selected)
    return (*out_options, *out_values)


def follow_navigation(navigated, page_meta, session_data):
    """
    Set every filter as the address says after a navigation which stays on the table (quick
    search, Back and Forward: `assets/pipes.js`). The filters' own changes write the address.
    """
    if not isinstance(navigated, dict):
        raise PreventUpdate
    search = str(navigated.get('search') or '')
    filters = pipes_table.filters_from_search(search)
    options_and_values = init_pipes_filters('/dash/pipes', search, page_meta, session_data)
    scope = filters['scope'] or 'all'
    if scope == 'teams' and not access.resolve_viewer(session_data).own_teams:
        scope = 'all'
    return (*options_and_values, filters['status'] or 'any', filters['q'], scope)


def update_location_on_pipes_filter_change(
    connector_keys: Optional[List[str]],
    metric_keys: Optional[List[str]],
    location_keys: Optional[List[str]],
    tags: Optional[List[str]],
    status: Optional[str],
    clear_all_button_n_clicks: Optional[int],
    scope: Optional[str],
    current_search: Optional[str],
    page_meta: Optional[Dict[str, Any]],
    search_text: Optional[str] = None,
):
    """
    Keep the filters in the URL (`?connector_keys=...&tags=...&status=...&scope=mine&q=...`), so
    a filtered table can be shared; a deep link's `instance` stays. Typing in the search box
    updates `q` in place (below), without a history entry per word.
    """
    if dash.callback_context.triggered_id == 'pipes-clear-all-button':
        if not clear_all_button_n_clicks:
            raise PreventUpdate
        connector_keys, metric_keys, location_keys, tags, status = [], [], [], [], 'any'
        search_text = ''
        scope = 'all'
    page_meta = page_meta or {}
    instance = page_meta.get('instance', None)
    if instance == page_meta.get('global', None):
        instance = None
    search = pipes_table.search_from_filters(
        connector_keys, metric_keys, location_keys, tags, status, instance=instance, q=search_text,
        scope=scope,
    )
    if _meaning(search, page_meta) == _meaning(current_search, page_meta):
        raise PreventUpdate
    return search


def _meaning(search: Optional[str], page_meta: Dict[str, Any]) -> Dict[str, Any]:
    """The filters an address stands for: two spellings of them are one entry of the history."""
    filters = pipes_table.filters_from_search(search)
    return {**filters, 'instance': filters['instance'] or page_meta.get('global')}


def clear_pipes_filters(n_clicks):
    """Clear all: no keys, tags, status, owner filter or search."""
    if not n_clicks:
        raise PreventUpdate
    return [], [], [], [], 'any', '', 'all'


def register_callbacks(app: Any) -> None:
    """Register the filters' callbacks on `app` once."""
    if getattr(app, '_mrsm_pipes_filters_registered', False):
        return
    setattr(app, '_mrsm_pipes_filters_registered', True)

    app.callback(
        *[Output(dropdown_id, 'options') for _, dropdown_id in KEY_FILTERS],
        *[Output(dropdown_id, 'value') for _, dropdown_id in KEY_FILTERS],
        Input('pipes-location', 'pathname'),
        State('pipes-location', 'search'),
        State('pipes-page-meta', 'data'),
        State('session-store', 'data'),
    )(init_pipes_filters)

    app.callback(
        *[Output(dropdown_id, 'options', allow_duplicate=True) for _, dropdown_id in KEY_FILTERS],
        *[Output(dropdown_id, 'value', allow_duplicate=True) for _, dropdown_id in KEY_FILTERS],
        Output('pipes-status-select', 'value', allow_duplicate=True),
        Output('pipes-search', 'value', allow_duplicate=True),
        Output('pipes-scope-select', 'value', allow_duplicate=True),
        Input('pipes-navigated', 'data'),
        State('pipes-page-meta', 'data'),
        State('session-store', 'data'),
        prevent_initial_call=True,
    )(follow_navigation)

    app.callback(
        Output('pipes-location', 'search'),
        Input('pipes-connector-keys-dropdown', 'value', allow_optional=True),
        Input('pipes-metric-keys-dropdown', 'value', allow_optional=True),
        Input('pipes-location-keys-dropdown', 'value', allow_optional=True),
        Input('pipes-tags-dropdown', 'value', allow_optional=True),
        Input('pipes-status-select', 'value', allow_optional=True),
        Input('pipes-clear-all-button', 'n_clicks', allow_optional=True),
        Input('pipes-scope-select', 'value', allow_optional=True),
        State('pipes-location', 'search'),
        State('pipes-page-meta', 'data'),
        State('pipes-search', 'value', allow_optional=True),
        prevent_initial_call=True,
    )(update_location_on_pipes_filter_change)

    ### The search is in the URL (`?q=`) so a searched table can be shared. Typing replaces the
    ### current history entry (the filters above add one per change). `dcc.Location` compares its
    ### props with the address bar and pushes its own `href` back when they differ, so its props are
    ### set to the new address too (the rows are not read again: `load_pipes_rows`).
    app.clientside_callback(
        """
        function(text) {
            if (window.location.pathname.replace(/\\/+$/, '') !== '/dash/pipes') {
                return dash_clientside.no_update;
            }
            const q = String(text || '').trim();
            const parts = window.location.search.replace(/^\\?/, '').split('&')
                .filter(part => part && part.split('=')[0] !== 'q');
            if (q) parts.push('q=' + encodeURIComponent(q).replace(/%20/g, '+'));
            const search = parts.length ? '?' + parts.join('&') : '';
            if (search === window.location.search) {
                return dash_clientside.no_update;
            }
            window.history.replaceState(
                window.history.state, '', window.location.pathname + search + window.location.hash,
            );
            dash_clientside.set_props(
                'pipes-location', {search: window.location.search, href: window.location.href},
            );
            return dash_clientside.no_update;
        }
        """,
        Output('pipes-search-url', 'children'),
        Input('pipes-search', 'value'),
    )

    app.callback(
        *[Output(dropdown_id, 'value', allow_duplicate=True) for _, dropdown_id in KEY_FILTERS],
        Output('pipes-status-select', 'value'),
        Output('pipes-search', 'value'),
        Output('pipes-scope-select', 'value'),
        Input('pipes-clear-all-button', 'n_clicks'),
        prevent_initial_call=True,
    )(clear_pipes_filters)
