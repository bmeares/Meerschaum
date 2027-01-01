#! /usr/bin/env python3
# vim:fenc=utf-8

"""
The Pipes pages, built per request (the console's router calls `layout(pathname, href)`):

- `/dash/pipes`: the table of the instance's pipes (`?connector_keys=`, `metric_keys=`,
  `location_keys=`, `tags=`, `status=`, `q=` and `instance=` filter it);
- `/dash/pipes/new`: the New pipe form (`?connector_keys=`, `metric_key=`, `location_key=` and
  `instance=` fill it in);
- `/dash/pipes/<connector>/<metric>[/<location>]?instance=...`: one pipe's page.
"""

from urllib.parse import parse_qs, urlparse, unquote

from meerschaum.api import CHECK_UPDATE
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.api.dash.components import build_pages_navbar

html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc


def _walk(node):
    if isinstance(node, (list, tuple)):
        for child in node:
            yield from _walk(child)
        return
    if node is None or isinstance(node, (str, int, float)):
        return
    yield node
    yield from _walk(getattr(node, 'children', None))


def _navbar(instance_keys):
    """The console's navbar with its global instance selector set to the page's instance."""
    from meerschaum.utils.misc import filter_keywords
    navbar = build_pages_navbar(**filter_keywords(
        build_pages_navbar,
        instance_select=True,
        instance_keys=instance_keys,
        active='pipes',
    ))
    for component in _walk(navbar):
        if getattr(component, 'id', None) == 'pages-instance-select':
            component.value = instance_keys
    return navbar


def split_path(pathname):
    """The unquoted path segments after `/dash/pipes`."""
    rest = str(pathname or '')[len('/dash/pipes'):].strip('/')
    return [unquote(part) for part in rest.split('/')] if rest else []


def table_layout(
    instance_keys,
    global_instance,
    filters,
    allowed_new=False,
    problem=None,
    viewer=None,
    instance_blocked=False,
):
    """
    The Pipes table: the header with New pipe, the filters, the table and its pages, and the
    actions on the selected pipes for a viewer who may change pipes.
    """
    from meerschaum.api.dash import ui
    from meerschaum.api.dash.pipes_table import SORT_COLUMNS, STATUS_FILTERS, SCOPE_FILTERS
    from meerschaum.api.dash.pipes_table_html import build_table_layout
    ### My teams is offered to a viewer in a team other than Everyone.
    scope_options = [
        {'label': label, 'value': value}
        for value, label in SCOPE_FILTERS
        if value != 'teams' or (viewer is not None and getattr(viewer, 'own_teams', None))
    ]
    scope = filters.get('scope', '') or 'all'
    if scope not in {option['value'] for option in scope_options}:
        scope = 'all'
    may_change = bool(viewer is not None and viewer.can_read_pipes and viewer.can('pipes:write'))

    def store(id, data=None):
        return dcc.Store(id=id, data=data)

    def dropdown(id, placeholder):
        return html.Div(
            dcc.Dropdown(id=id, options=[], value=[], placeholder=placeholder, multi=True, searchable=True),
            className='dbc_dark pipes-filter',
        )

    def label(id, text):
        """A field's name for screen readers (Bootstrap's components take no `aria-label`)."""
        return html.Label(text, htmlFor=id, className='visually-hidden')

    actions = [dbc.Button('Refresh', id='pipes-refresh-button', n_clicks=0, color='secondary')]
    if allowed_new:
        actions.append(dbc.Button('New pipe', id='pipes-new-button', href='/dash/pipes/new',
                                  color='primary'))
    page = ui.page(
        'Pipes',
        [
            dbc.Alert(problem, color='danger', id='pipes-instance-alert') if problem else None,
            html.Div(id='pipes-alert'),
            html.Div(id='pipes-bulk-alert', **{'aria-live': 'polite'}),
            ui.filters(
                label('pipes-search', 'Search pipes'),
                dbc.Input(
                    id='pipes-search',
                    type='search',
                    value=filters.get('q', '') or '',
                    placeholder='Search pipes',
                    debounce=150,
                    class_name='mrsm-search',
                    autocomplete='off',
                ),
                ### On a phone, this button opens the other filters.
                html.Button('Filters', id='pipes-filters-button', type='button',
                            className='btn btn-secondary pipes-filters-button',
                            **{'aria-expanded': 'false', 'aria-controls': 'pipes-more-filters'}),
                html.Div([
                    dropdown('pipes-connector-keys-dropdown', 'Connector'),
                    dropdown('pipes-metric-keys-dropdown', 'Metric'),
                    dropdown('pipes-location-keys-dropdown', 'Location'),
                    dropdown('pipes-tags-dropdown', 'Tags'),
                    label('pipes-status-select', 'Status'),
                    dbc.Select(
                        id='pipes-status-select',
                        options=[{'label': text, 'value': value} for value, text in STATUS_FILTERS],
                        value=filters.get('status', '') or 'any',
                        class_name='custom-select',
                    ),
                    dbc.RadioItems(
                        id='pipes-scope-select',
                        options=scope_options,
                        value=scope,
                        inline=True,
                        class_name='pipes-scope btn-group',
                        input_class_name='btn-check',
                        label_class_name='btn btn-outline-secondary',
                        label_checked_class_name='active',
                    ),
                    label('pipes-sort-select', 'Sort'),
                    dbc.Select(
                        id='pipes-sort-select',
                        options=[
                            {'label': f"{text} {arrow}", 'value': f"{column}:{direction}"}
                            for column, text in SORT_COLUMNS for arrow, direction in (('↑', 'asc'), ('↓', 'desc'))
                        ],
                        value='pipe:asc',
                        class_name='custom-select pipes-sort-select',
                    ),
                ], id='pipes-more-filters', className='pipes-more-filters'),
            ),
            html.Div(
                [
                    html.Div(id='pipes-active-filters', className='pipes-active-filters'),
                    dbc.Button('Clear all', id='pipes-clear-all-button', n_clicks=0, size='sm', color='link'),
                ],
                id='pipes-active-filters-row',
                className='pipes-active-filters',
                hidden=True,
            ),
            build_table_layout(selectable=may_change),
            html.Div(
                dbc.Pagination(id='pipes-pagination', max_value=1, active_page=1,
                               fully_expanded=False, previous_next=True, size='sm'),
                id='pipes-pagination-div',
                className='pipes-pagination',
                hidden=True,
            ),
            *(_bulk_actions() if may_change else []),
        ],
        actions=actions,
        meta=[
            html.Span(id='pipes-summary', **{'aria-live': 'polite'}),
            *([dbc.Badge(instance_keys, color='secondary', className='pipes-instance-badge')]
              if instance_keys != global_instance else []),
        ],
        id='pipes-page',
        class_name='pipes-table-page',
        **{'data-instance': instance_keys, 'data-global': str(global_instance)},
    )
    return [
        dcc.Location(id='pipes-location', refresh=False),
        ### Which rows the page shows; the rows and their statistics stay on the server.
        store('pipes-rows-store'),
        store('pipes-stats-store'),
        store('pipes-sort-store', {'column': 'pipe', 'ascending': True}),
        ### A header's sort button (`assets/pipes.js`); the table's latest render and the
        ### statistics it asked for (`callbacks/pipes.py`).
        store('pipes-sort-click'),
        store('pipes-render-done'),
        store('pipes-stats-request'),
        html.Div(id='pipes-stats-dummy', hidden=True),
        store('pipes-page-meta', {
            'instance': instance_keys,
            'global': global_instance,
            'filters': filters,
            'instance_blocked': bool(instance_blocked),
        }),
        html.Div(id='pipes-search-url', hidden=True),
        ### The selection, the job an action started, and what makes the table read again
        ### (`callbacks/pipes_bulk.py`).
        *[store(f'pipes-{name}') for name in (
            'selection', 'select-refs', 'bulk-job', 'bulk-check', 'bulk-wait', 'bulk-finished',
            'tags-changed', 'tag-mode', 'navigated',
        )],
        html.Div(id='pipes-bulk-dummy', hidden=True),
        page,
    ]


def _bulk_actions():
    """The bar of the selected pipes (shown by `assets/pipes.js` while there are any) and the tag dialog."""
    from meerschaum.api.dash.components import build_icon
    return [
        html.Div(
            [
                html.Span(id='pipes-selected-count', className='pipes-bulk-count', role='status'),
                dbc.Button('Select all', id='pipes-select-matching', size='sm', color='link', n_clicks=0),
                html.Div(
                    [
                        dbc.Button(label, id=f'pipes-bulk-{name}', size='sm', color='secondary', n_clicks=0)
                        for name, label in (
                            ('sync', 'Sync'), ('verify', 'Verify'), ('tag', 'Add tag'), ('untag', 'Remove tag'),
                        )
                    ],
                    className='pipes-bulk-actions',
                ),
                html.Button(build_icon('x'), id='pipes-clear-selection', type='button',
                            className='btn btn-sm btn-link pipes-bulk-clear', title='Clear selection',
                            **{'aria-label': 'Clear selection'}),
            ],
            id='pipes-bulk-bar',
            className='pipes-bulk-bar',
            role='region',
            hidden=True,
            **{'aria-label': 'Selected pipes'},
        ),
        dbc.Modal(
            [
                dbc.ModalHeader(dbc.ModalTitle('Add a tag', id='pipes-tag-title')),
                dbc.ModalBody([
                    html.Div(
                        [
                            dbc.Label('Tag', html_for='pipes-tag-input'),
                            dbc.Input(id='pipes-tag-input', type='text', value='', autocomplete='off',
                                      list='pipes-tag-options', maxlength=128),
                            html.Datalist([], id='pipes-tag-options'),
                        ],
                        id='pipes-tag-add-field',
                    ),
                    html.Div(
                        [
                            dbc.Label('Tag', html_for='pipes-tag-select'),
                            dbc.Select(id='pipes-tag-select', options=[], class_name='custom-select'),
                        ],
                        id='pipes-tag-remove-field',
                        hidden=True,
                    ),
                    html.Div(id='pipes-tag-error', className='pipes-field-error', role='alert'),
                ]),
                dbc.ModalFooter([
                    dbc.Button('Cancel', id='pipes-tag-cancel', color='secondary', n_clicks=0),
                    dbc.Button('Add tag', id='pipes-tag-confirm', color='primary', n_clicks=0),
                ]),
            ],
            id='pipes-tag-modal',
            is_open=False,
            autofocus=True,
        ),
    ]


def layout(pathname=None, href=None):
    """The layout of a Pipes path (`/dash/pipes`, `/dash/pipes/new` or a pipe's page)."""
    from meerschaum.api.dash import access, connectors, instances
    from meerschaum.api.dash.pipes_table import filters_from_search
    query = urlparse(href or '').query
    filters = filters_from_search(query)
    requested = filters.get('instance', None)
    instance_keys, problem, instance_blocked = instances.page_instance(requested)
    global_instance = connectors.default_instance_keys()
    parts = split_path(pathname)

    viewer = access.resolve_viewer({})
    if parts == ['new']:
        from meerschaum.api.dash import new_pipe
        allowed, reason = viewer.can_register_pipes()
        keys = parse_qs(query)
        page = new_pipe.layout(
            instance_keys, allowed=allowed, reason=reason,
            connector_keys=(keys.get('connector_keys', [None])[0] or None),
            metric_key=(keys.get('metric_key', [None])[0] or None),
            location_key=(keys.get('location_key', [None])[0] or None),
            viewer=viewer,
        )
    elif len(parts) in (2, 3):
        from meerschaum.api.dash import pipe_data, pipe_detail
        tab = (parse_qs(query).get('tab', [None])[0] or None)
        page = pipe_detail.layout(
            parts[0], parts[1], (parts[2] if len(parts) == 3 else None),
            instance_keys,
            global_instance,
            tab=tab,
            problem=problem,
            viewer=viewer,
            view=pipe_data.view_from_query(parse_qs(query, keep_blank_values=True)),
        )
        problem = None
    else:
        allowed_new, _ = viewer.can_register_pipes()
        page = table_layout(
            instance_keys, global_instance, filters, allowed_new=allowed_new,
            problem=problem, viewer=viewer, instance_blocked=instance_blocked,
        )
        problem = None

    if problem:
        page = [dbc.Alert(problem, color='danger', id='pipes-instance-alert')] + list(page)
    return [_navbar(instance_keys)] + list(page)
