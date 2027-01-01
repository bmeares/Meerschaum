#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Pipe cards, their accordion sections and the editors shared with a pipe's page.
"""

from __future__ import annotations

import json
import shlex
from textwrap import dedent

from meerschaum.utils.typing import List, Optional, Dict, Any, Tuple, Union
from meerschaum.utils.packages import attempt_import, import_dcc, import_html
from meerschaum.utils.sql import get_pd_type, sql_item_name
from meerschaum.utils.misc import _format_timespan
from meerschaum.utils.yaml import yaml
from meerschaum.utils.warnings import warn
from meerschaum.utils.dataframe import to_simple_lines
from meerschaum.api.dash._support import get_pipe_query
from meerschaum.api import CHECK_UPDATE, debug, _get_pipes
from meerschaum.api.dash.connectors import get_web_connector
from meerschaum.api.dash.components import (
    alert_from_success_tuple,
    build_cards_grid,
)
from meerschaum.api.dash.sessions import is_session_authenticated
from meerschaum.config import get_config
import meerschaum as mrsm
from meerschaum.api.dash import access, editors, ui

dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)
dash_ace = attempt_import('dash_ace', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)


def pipe_from_ctx(ctx, trigger_property: str = 'n_clicks') -> Union[mrsm.Pipe, None]:
    """
    Return a `meerschaum.Pipe` object from a dynamic object with an
    index of a pipe's meta dictionary, or `None` when the request's viewer may not see that pipe
    (the id comes from the browser: `meerschaum.api.dash.access.visible_pipe_from_meta`).
    """
    try:
        ### I know this looks confusing and feels like a hack.
        ### Because Dash JSON-ifies the ID dictionary and we are including a JSON-ified dictionary,
        ### we have to do some crazy parsing to get the pipe's meta-dict back out of it
        meta = json.loads(json.loads(ctx[0]['prop_id'].split('.' + trigger_property)[0])['index'])
    except Exception:
        meta = None
    if meta is None:
        return None
    from meerschaum.api.dash.access import visible_pipe_from_meta
    return visible_pipe_from_meta(meta)


def keys_from_state(
    state: Dict[str, Any],
    with_tags: bool = False,
) -> Union[
    Tuple[List[str], List[str], List[str]],
    Tuple[List[str], List[str], List[str], List[str]],
]:
    """
    Read the current state and return the selected keys lists.
    """
    _filters = {
        'ck': state.get("connector-keys-dropdown.value", None),
        'mk': state.get("metric-keys-dropdown.value", None),
        'lk': state.get("location-keys-dropdown.value", None),
        'tags': state.get("tags-dropdown.value", None),
    }
    for k in _filters:
        _filters[k] = [] if _filters[k] is None else _filters[k]
        if not isinstance(_filters[k], list):
            try:
                _filters[k] = shlex.split(_filters[k])
            except Exception as e:
                print(e)
                _filters[k] = []
    keys = [_filters['ck'], _filters['mk'], _filters['lk']]
    if with_tags:
        keys.append(_filters['tags'])
    return tuple(keys)


def pipes_from_state(
    state: Dict[str, Any],
    **kw
):
    _ck, _mk, _lk, _tags = keys_from_state(state, with_tags=True)
    try:
        _pipes = _get_pipes(
            _ck, _mk, _lk,
            tags=(_tags or []),
            mrsm_instance=get_web_connector(state), 
            **kw
        )
    except Exception as e:
        return False, str(e)
    return _pipes


def build_pipe_card(
    pipe: mrsm.Pipe,
    authenticated: bool = False,
    include_manage: bool = True,
    header_only: bool = False,
    _build_references_num: int = 10,
    _build_parents_num: int = 10,
    _build_children_num: int = 10,
) -> 'dbc.Card':
    """
    Return a card for the given pipe.

    Parameters
    ----------
    pipe: mrsm.Pipe
        The pipe from which to build the card.

    authenticated: bool, default False
        If `True`, allow editing functionality to the card.

    include_manage: bool, default True
        If `True` and `authenticated` is `True`, include the "Manage" dropdown.

    header_only: bool, default False
        If `True`, only build the card header.

    Returns
    -------
    A dash bootstrap components Card representation of the pipe.
    """
    meta_str = json.dumps(pipe.meta)
    footer_children = dbc.Row(
        [
            dbc.Col(
                (
                    dbc.DropdownMenu(
                        label="Manage",
                        children=[
                            dbc.DropdownMenuItem(
                                'Open in Python',
                                id={
                                    'type': 'manage-pipe-button',
                                    'index': meta_str,
                                    'action': 'python',
                                },
                            ),
                            dbc.DropdownMenuItem(
                                'Delete',
                                id={
                                    'type': 'manage-pipe-button',
                                    'index': meta_str,
                                    'action': 'delete',
                                },
                            ),
                            dbc.DropdownMenuItem(
                                'Drop',
                                id={
                                    'type': 'manage-pipe-button',
                                    'index': meta_str,
                                    'action': 'drop',
                                },
                            ),
                            dbc.DropdownMenuItem(
                                'Clear',
                                id={
                                    'type': 'manage-pipe-button',
                                    'index': meta_str,
                                    'action': 'clear',
                                },
                            ),
                            dbc.DropdownMenuItem(
                                'Verify',
                                id={
                                    'type': 'manage-pipe-button',
                                    'index': meta_str,
                                    'action': 'verify',
                                },
                            ),
                            dbc.DropdownMenuItem(
                                'Sync',
                                id={
                                    'type': 'manage-pipe-button',
                                    'index': meta_str,
                                    'action': 'sync',
                                },
                            ),
                        ],
                        direction="up",
                        size='sm',
                        color='secondary',
                    )
                ) if authenticated and include_manage else [],
                width=2,
            ),
            dbc.Col(width=6),
            dbc.Col(
                dbc.Button(
                    'Download CSV',
                    size='sm',
                    color='link',
                    style={'float': 'right'},
                    id={'type': 'pipe-download-csv-button', 'index': meta_str},
                ),
                width=4,
            ),
        ],
        justify='start',
    )
    card_body_children = [
        html.Div(
            dbc.Accordion(
                accordion_items_from_pipe(
                    pipe,
                    authenticated=authenticated,
                    _build_references_num=_build_references_num,
                    _build_parents_num=_build_parents_num,
                    _build_children_num=_build_children_num,
                ),
                flush=True,
                start_collapsed=True,
                id={'type': 'pipe-accordion', 'index': meta_str},
            )
        )

    ]

    from meerschaum.api.dash import pipe_refs
    pipe_url = pipe_refs.pipe_href(pipe_refs.ref_from_pipe(pipe))

    card_header_children = dbc.Row(
        [
            dbc.Col(
                html.H5(
                    html.B(str(pipe)),
                    className='card-title',
                    style={'font-family': ['monospace']}
                ),
                width=11,
            ),
            dbc.Col(
                dbc.Button(
                    "🔗",
                    href=pipe_url,
                    external_link=True,
                    target="_blank",
                    style={'float': 'right'},
                    outline=True,
                    color='link',
                    id={'type': 'share-pipe-button', 'index': meta_str},
                ),
                width=1,
            ),
        ],
        justify='start',
    )

    if header_only:
        return dbc.Card(dbc.CardHeader(card_header_children))

    return dbc.Card([
        dbc.CardHeader(children=card_header_children),
        dbc.CardBody(children=card_body_children),
        dbc.CardFooter(children=footer_children),
    ])


def get_pipes_cards(*keys, session_data: Optional[Dict[str, Any]] = None):
    """
    Returns a tuple:
        - pipes as a list of cards
        - alert list
    """
    cards = []
    session_id = (session_data or {}).get('session-id', None)
    authenticated = is_session_authenticated(str(session_id))

    pipes = pipes_from_state(*keys, as_list=True)
    alerts = [alert_from_success_tuple(pipes)]
    if not isinstance(pipes, list):
        pipes = []
    from meerschaum.api.dash.access import resolve_viewer, visible_pipes
    pipes = visible_pipes(resolve_viewer(session_data), pipes)

    max_num_pipes_cards = get_config('dash', 'max_num_pipes_cards')
    overflow_pipes = pipes[max_num_pipes_cards:]

    for pipe in pipes[:max_num_pipes_cards]:
        cards.append(build_pipe_card(pipe, authenticated=authenticated))

    if overflow_pipes:
        cards.append(
            dbc.Card([
                dbc.CardBody(
                    html.Ul(
                        [
                            html.Li(html.H5(
                                html.B(str(pipe)),
                                className = 'card-title',
                                style = {'font-family': ['monospace']}
                            ))
                            for pipe in overflow_pipes
                        ]
                    )
                )
            ])
        )

    return cards, alerts


def accordion_items_from_pipe(
    pipe: mrsm.Pipe,
    active_items: Optional[List[str]] = None,
    authenticated: bool = False,
    _build_references_num: int = 10,
    _build_parents_num: int = 10,
    _build_children_num: int = 10,
) -> 'List[dbc.AccordionItem]':
    """
    Build the accordion items for a given pipe (each section's body comes from its builder below,
    which the pipe page's tabs reuse).
    """
    if active_items is None:
        active_items = []

    items_titles = {
        'overview': '🔑 Keys',
        'stats': '🧮 Statistics',
        'columns': '🏛️ Columns',
        'parameters': '📔 Parameters',
    }
    if pipe.connector_keys.startswith('sql:'):
        items_titles['sql'] = '📃 SQL Query'
    items_titles.update({
        'relations': '🕸️ Parents & Children',
        'recent-data': '🗃️ Recent Data',
        'query-data': '🔍 Query Data',
        'sync-data': '📝 Sync Documents',
    })

    skip_items = (
        ['sync-data']
        if not authenticated
        else []
    )
    for item in skip_items:
        _ = items_titles.pop(item, None)

    from meerschaum.api.dash import pipe_relations
    builders = {
        'overview': lambda: build_keys_body(editors.shown(access.current_viewer(), pipe)),
        'stats': lambda: build_stats_body(pipe),
        'columns': lambda: build_columns_body(pipe),
        'parameters': lambda: build_parameters_body(
            pipe,
            authenticated=authenticated,
            _build_references_num=_build_references_num,
            _build_parents_num=_build_parents_num,
            _build_children_num=_build_children_num,
        ),
        'sql': lambda: build_sql_body(pipe),
        'recent-data': lambda: build_recent_data_body(pipe),
        'query-data': lambda: build_query_data_body(pipe),
        'sync-data': lambda: build_sync_documents_body(pipe, authenticated=authenticated),
        'relations': lambda: pipe_relations.build_relations_body(pipe, authenticated=authenticated),
    }

    ### Only generate items if they're in the `active_items` list.
    items_bodies = {
        item_id: builders[item_id]()
        for item_id in active_items
        if item_id in items_titles and item_id in builders
    }

    return [
        dbc.AccordionItem(items_bodies.get(item_id, ''), title=title, item_id=item_id)
        for item_id, title in items_titles.items()
    ]


def _pipe_meta_str(pipe: mrsm.Pipe) -> str:
    """The `index` of a pipe's pattern-matching ids (its sorted `meta`)."""
    return json.dumps(pipe.meta, sort_keys=True)


def get_target_label(pipe: mrsm.Pipe) -> str:
    """The pipe's target table, quoted and schema-qualified for SQL instances."""
    try:
        if pipe.instance_connector.type != 'sql':
            return str(pipe.target)
        return sql_item_name(
            pipe.target,
            flavor=pipe.instance_connector.flavor,
            schema=pipe.instance_connector.get_pipe_schema(pipe),
        )
    except Exception:
        return str(pipe.target)


def indices_rows(pipe: mrsm.Pipe) -> List[Any]:
    """A table row per index of the pipe: its key, columns, name and whether it identifies rows."""
    columns = pipe.columns
    try:
        index_names = {} if 'MRSM{' in f"{pipe.target} {pipe.indices}" else pipe.get_indices()
    except Exception:
        index_names = {}
    rows = []
    for key, index_columns in pipe.indices.items():
        column = columns.get(key, None)
        if not column and not index_columns:
            continue
        if not isinstance(index_columns, (list, tuple)):
            index_columns = [index_columns]
        rows.append(html.Tr([
            html.Td(key),
            ui.cell('Columns', html.Code(column or ', '.join(str(name) for name in index_columns))),
            ui.cell('Name', html.Code(index_names.get(key, None) or '—')),
            ui.cell('Identifies rows', 'Yes' if (column or key == 'unique') else 'No'),
        ]))
    return rows


def build_indices_table(pipe: mrsm.Pipe) -> Any:
    """The pipe's indices (`indices_rows()`) as a table, or `None` when it declares none."""
    rows = indices_rows(pipe)
    return ui.table(['Key', 'Columns', 'Name', 'Identifies rows'], rows, className='mrsm-table-list') if rows else None


def build_keys_body(pipe: mrsm.Pipe) -> Any:
    """The Keys section: the pipe's keys, target table, indices and tags."""
    overview_header = [html.Thead(html.Tr([html.Th("Attribute"), html.Th("Value")]))]
    overview_rows = [
        html.Tr([html.Td("Connector"), html.Td(html.Pre(f"{pipe.connector_keys}"))]),
        html.Tr([html.Td("Metric"), html.Td(html.Pre(f"{pipe.metric_key}"))]),
        html.Tr([html.Td("Location"), html.Td(html.Pre(f"{pipe.location_key}"))]),
        html.Tr([html.Td("Instance"), html.Td(html.Pre(f"{pipe.instance_keys}"))]),
        html.Tr([html.Td("Target Table"), html.Td(html.Pre(get_target_label(pipe)))]),
    ]

    indices_table = build_indices_table(pipe)
    if indices_table is not None:
        num_indices = len(indices_rows(pipe))
        overview_rows.append(
            html.Tr([
                html.Td("Indices" if num_indices != 1 else "Index"),
                html.Td(indices_table),
            ])
        )

    tags = pipe.tags
    if tags:
        tags_items = html.Ul([
            html.Li(tag)
            for tag in tags
        ])
        overview_rows.append(
            html.Tr([
                html.Td("Tags"),
                html.Td(html.Pre(tags_items)),
            ])
        )

    return html.Div(
        dbc.Table(
            overview_header + [html.Tbody(overview_rows)],
            bordered=False,
            hover=True,
            striped=False,
        ),
        style={'overflowX': 'auto'},
    )


def build_rowcount_button(pipe: mrsm.Pipe, label: str = "Calculate") -> Any:
    """
    The exact row count on demand: a button replaced by the count when clicked
    (`calculate_rowcount_button_click`).
    """
    pipe_meta_str = _pipe_meta_str(pipe)
    return html.Div(
        dbc.Button(
            label,
            color='link',
            size='sm',
            style={'text-decoration': 'none'},
            id={'type': 'calculate-rowcount-button', 'index': pipe_meta_str},
        ),
        id={'type': 'calculate-rowcount-div', 'index': pipe_meta_str},
    )


def build_stats_body(pipe: mrsm.Pipe) -> Any:
    """The Statistics section: timespan, oldest and newest times, precision and row count."""
    stats_header = [html.Thead(html.Tr([html.Th("Statistic"), html.Th("Value")]))]
    try:
        oldest_time = pipe.get_sync_time(newest=False, round_down=False, debug=debug)
        newest_time = pipe.get_sync_time(newest=True, round_down=False, debug=debug)
        interval = (
            (newest_time - oldest_time) if newest_time is not None and oldest_time is not None
            else None
        )
    except Exception:
        oldest_time = None
        newest_time = None
        interval = None

    stats_rows = []
    if interval is not None and not isinstance(interval, int):
        stats_rows.append(
            html.Tr([html.Td("Timespan"), html.Td(_format_timespan(
                interval.total_seconds() if hasattr(interval, 'total_seconds') else interval
            ))])
        )
    if oldest_time is not None:
        stats_rows.append(html.Tr([html.Td("Oldest time"), html.Td(str(oldest_time))]))
    if newest_time is not None:
        stats_rows.append(html.Tr([html.Td("Newest time"), html.Td(str(newest_time))]))

    precision = editors.shown_precision(access.current_viewer(), pipe)
    if precision:
        stats_rows.append(
            html.Tr([
                html.Td("Precision"),
                html.Td(str(precision.get('interval', 1)) + ' ' + str(precision.get('unit', 'unit')))
            ])
        )

    try:
        exists = pipe.exists(debug=debug)
    except Exception:
        exists = False
    stats_rows.append(
        html.Tr([
            html.Td("Row count"),
            html.Td(
                build_rowcount_button(pipe)
                if exists
                else html.Div('0', id={'type': 'calculate-rowcount-div', 'index': _pipe_meta_str(pipe)})
            )
        ])
    )

    return html.Div(
        dbc.Table(stats_header + [html.Tbody(stats_rows)], hover=True),
        style={'overflowX': 'auto'},
    )


def build_columns_body(pipe: mrsm.Pipe) -> Any:
    """The Columns section: each column's database and pandas types."""
    try:
        columns_header = [html.Thead(html.Tr([
            html.Th("Column"), html.Th("DB Type"), html.Th("PD Type")
        ]))]
        columns_types = {
            col: typ.replace('_', ' ')
            for col, typ in pipe.get_columns_types(debug=debug).items()
        }
        columns_rows = [
            html.Tr([
                html.Td(html.Pre(col)),
                html.Td(html.Pre(typ)),
                html.Td(html.Pre(get_pd_type(typ))),
            ]) for col, typ in columns_types.items()
        ]
        columns_body = [html.Tbody(columns_rows)]
        columns_table = dbc.Table(columns_header + columns_body, bordered=False, hover=True)
        return html.Div(columns_table, style={'overflowX': 'auto'})
    except Exception as e:
        return html.P(f"Could not retrieve columns:\n{e}")


def build_editor(id: Any, text: str, mode: str = 'norm', read_only: bool = False) -> Any:
    """A code editor as tall as its text, within bounds."""
    height = max(8, min(str(text or '').count('\n') + 2, 32)) * 19
    return dash_ace.DashAceEditor(
        id=id,
        value=text,
        mode=mode,
        tabSize=4,
        theme='twilight',
        width='100%',
        height=f'{height}px',
        readOnly=read_only,
        showGutter=True,
        showPrintMargin=False,
        highlightActiveLine=(not read_only),
        wrapEnabled=True,
        style={'min-height': '120px'},
    )


def _format_button(label: str, id: Any) -> Any:
    return dbc.Button(label, id=id, color='secondary', size='sm')


def _editor_actions(*children: Any, main: Any = None) -> Any:
    """The row under an editor: its choices, then the button that saves it."""
    return html.Div(
        [child for child in children if child is not None]
        + ([html.Div(main, className='mrsm-page-actions')] if main is not None else []),
        className='pipes-editor-actions',
    )


def build_parameters_body(
    pipe: mrsm.Pipe,
    authenticated: bool = False,
    read_only: bool = False,
    include_relatives: bool = True,
    show_resolve: bool = True,
    _build_references_num: int = 10,
    _build_parents_num: int = 10,
    _build_children_num: int = 10,
) -> Any:
    """
    The Parameters section: the parameters editor (YAML or JSON; **Show resolved values** shows
    them read-only with their references resolved, unless not `show_resolve`), with Update for authenticated
    sessions unless `read_only`, and its relatives' headers when `include_relatives`.
    """
    pipe_meta_str = _pipe_meta_str(pipe)
    text = yaml.dump(pipe.get_parameters(apply_symlinks=False, refresh=True, debug=debug))
    editing = authenticated and not read_only
    parameters_div_children = [
        build_editor({'type': 'parameters-editor', 'index': pipe_meta_str}, text, read_only=read_only),
        dcc.Store(id={'type': 'parameters-base', 'index': pipe_meta_str}, data=text),
        dcc.Store(id={'type': 'parameters-draft', 'index': pipe_meta_str}),
        _editor_actions(
            _format_button('YAML', {'type': 'parameters-as-yaml-button', 'index': pipe_meta_str}),
            _format_button('JSON', {'type': 'parameters-as-json-button', 'index': pipe_meta_str}),
            (dbc.Switch(
                label="Show resolved values",
                value=False,
                id={'type': 'resolve-symlinks-parameters-switch', 'index': pipe_meta_str},
            ) if show_resolve else None),
            main=(dbc.Button(
                "Update",
                id={'type': 'update-parameters-button', 'index': pipe_meta_str},
                size='sm',
            ) if editing else None),
        ),
        html.Div(id={'type': 'update-parameters-success-div', 'index': pipe_meta_str}),
    ]
    if not include_relatives:
        return html.Div(parameters_div_children)

    ### Only the relatives the viewer may see have cards (`access.visible_pipes`).
    from meerschaum.api.dash.access import current_viewer, visible_pipes
    viewer = current_viewer()

    def _relatives(pipes):
        try:
            return visible_pipes(viewer, list(pipes or []))
        except Exception:
            return []

    references = _relatives(pipe.references) if _build_references_num > 0 else []
    parents = _relatives(pipe.parents) if _build_parents_num > 0 else []
    children = _relatives(pipe.children) if _build_children_num > 0 else []

    if _build_references_num > 0 and references:
        references_cards = [
            build_pipe_card(
                reference_pipe,
                authenticated=authenticated,
                header_only=True,
                _build_references_num=(_build_references_num - 1),
            )
            for reference_pipe in references
        ]
        references_grid = build_cards_grid(references_cards, num_columns=1)
        references_div_items = [
            html.Br(),
            html.H3('Reference Pipes'),
            html.Br(),
            references_grid,

        ]
        parameters_div_children.extend([html.Br()] + references_div_items)

    if _build_parents_num > 0 and parents:
        parents_cards = [
            build_pipe_card(
                parent_pipe,
                authenticated=authenticated,
                header_only=True,
                _build_parents_num=(_build_parents_num - 1),
            )
            for parent_pipe in parents
        ]
        parents_grid = build_cards_grid(parents_cards, num_columns=1)
        parents_div_items = [html.Br(), html.H3('Parent Pipes'), html.Br(), parents_grid]
        parameters_div_children.extend([html.Br()] + parents_div_items)

    if _build_children_num > 0 and children:
        children_cards = [
            build_pipe_card(
                child_pipe,
                authenticated=authenticated,
                header_only=True,
                _build_children_num=(_build_children_num - 1),
            )
            for child_pipe in children
        ]
        children_grid = build_cards_grid(children_cards, num_columns=1)
        children_div_items = [html.Br(), html.H3('Children Pipes'), html.Br(), children_grid]
        parameters_div_children.extend([html.Br()] + children_div_items)

    return html.Div(parameters_div_children)


def build_sql_body(
    pipe: mrsm.Pipe,
    read_only: bool = False,
    show_resolve: bool = True,
) -> Any:
    """
    The SQL Query section: the pipe's SQL definition as written, in an editor with Update (unless
    `read_only`) and **Show resolved query** (when `show_resolve`), which shows it read-only with
    its `{{ Pipe(...) }}` references resolved.
    """
    pipe_meta_str = _pipe_meta_str(pipe)
    query = dedent(get_pipe_query(pipe, apply_symlinks=False, warn=False) or '').strip()
    return html.Div([
        build_editor({'type': 'sql-editor', 'index': pipe_meta_str}, query, mode='sql', read_only=read_only),
        dcc.Store(id={'type': 'sql-draft', 'index': pipe_meta_str}),
        _editor_actions(
            (dbc.Switch(
                label="Show resolved query",
                value=False,
                id={'type': 'resolve-symlinks-switch', 'index': pipe_meta_str},
            ) if show_resolve else None),
            main=(dbc.Button(
                "Update",
                id={'type': 'update-sql-button', 'index': pipe_meta_str},
                size='sm',
            ) if not read_only else None),
        ),
        html.Div(id={'type': 'update-sql-success-div', 'index': pipe_meta_str}),
    ])


from meerschaum.api.dash._table_format import build_recent_data_table


def build_recent_data_body(pipe: mrsm.Pipe, limit: int = 10) -> Any:
    """The Recent Data section: the newest rows as a table."""
    return build_recent_data_table(pipe, limit=limit, debug=debug)


def build_query_data_body(pipe: mrsm.Pipe) -> Any:
    """The Query Data section: a `params` editor, begin and end bounds, a row limit and Query."""
    pipe_meta_str = _pipe_meta_str(pipe)
    query_editor = dash_ace.DashAceEditor(
        value='{\n    \n}',
        mode='norm',
        tabSize=4,
        theme='twilight',
        id={'type': 'query-editor', 'index': pipe_meta_str},
        width='100%',
        height='140px',
        readOnly=False,
        showGutter=True,
        showPrintMargin=False,
        highlightActiveLine=True,
        wrapEnabled=True,
        style={'min-height': '120px'},
    )
    query_data_button = dbc.Button(
        "Query",
        id={'type': 'query-data-button', 'index': pipe_meta_str},
    )

    begin_id = {'type': 'query-data-begin-input', 'index': pipe_meta_str}
    end_id = {'type': 'query-data-end-input', 'index': pipe_meta_str}
    limit_id = {'type': 'limit-input', 'index': pipe_meta_str}
    labeled = lambda label, component: html.Div(
        [dbc.Label(label, size='sm'), component],
        className='pipes-query-field',
    )
    limit_input = dbc.Input(
        type="number",
        min=0,
        max=100,
        value=10,
        step=1,
        placeholder="Limit",
        id=limit_id,
        size='sm',
    )
    query_result_div = html.Div(
        id={'type': 'query-result-div', 'index': pipe_meta_str},
        style={'overflowX': 'auto'},
    )

    return html.Div([
        dbc.Label('Params', size='sm'),
        query_editor,
        html.Div(
            [
                labeled('Begin', dbc.Input(id=begin_id, placeholder='2026-01-01', size='sm')),
                labeled('End', dbc.Input(id=end_id, placeholder='2026-02-01', size='sm')),
                labeled('Rows', limit_input),
                html.Div(query_data_button, className='pipes-query-button'),
            ],
            className='pipes-query-row',
        ),
        query_result_div,
    ])


def build_sync_documents_body(pipe: mrsm.Pipe, authenticated: bool = False) -> Any:
    """The Sync Documents section: the newest rows as JSON or lines, synced back with Sync rows."""
    pipe_meta_str = _pipe_meta_str(pipe)
    try:
        backtrack_text = get_backtrack_text(pipe)
    except Exception:
        backtrack_text = '[]'
    return html.Div([
        build_editor({'type': 'sync-editor', 'index': pipe_meta_str}, backtrack_text),
        _editor_actions(
            _format_button('JSON', {'type': 'sync-as-json-button', 'index': pipe_meta_str}),
            _format_button('Lines', {'type': 'sync-as-lines-button', 'index': pipe_meta_str}),
            main=(dbc.Button(
                "Sync rows",
                id={'type': 'update-sync-button', 'index': pipe_meta_str},
                size='sm',
            ) if authenticated else None),
        ),
        html.Div(id={'type': 'sync-success-div', 'index': pipe_meta_str}),
    ])


def _json_default(obj: Any) -> Any:
    if hasattr(obj, 'isoformat'):
        return obj.isoformat()
    return str(obj)


def get_backtrack_text(
    pipe: mrsm.Pipe,
    lines: bool = False,
    limit: int = 5,
) -> str:
    """
    Return the newest documents as text for the sync editor.
    """
    backtrack_docs = pipe.get_data(order='desc', limit=limit, as_docs=True, debug=debug)
    if lines:
        return to_simple_lines(backtrack_docs)
    try:
        if not backtrack_docs:
            return '[]'
        return json.dumps(
            backtrack_docs,
            indent=4,
            separators=(',', ': '),
            ensure_ascii=False,
            default=_json_default,
        )
    except Exception as e:
        warn(e)
        return '[]'
