#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Connectors page: the connectors the viewer may see, grouped by type. Administrators also see
where each one connects, test it in its row and open its masked settings. Every request is built
from the current viewer's permissions.
"""

from __future__ import annotations

import json
from urllib.parse import quote

from meerschaum.utils.typing import Any, Dict, List, Optional
from meerschaum.api import CHECK_UPDATE
from meerschaum.utils.packages import import_html, import_dcc
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc

from meerschaum.api.dash import ui
from meerschaum.api.dash.components import (
    alert_from_success_tuple, build_icon, build_pages_navbar, get_nav_state,
)

#: The table's columns: `(field, header, who sees it)`: everyone, or a viewer who may see a
#: connector's `details` or `test` it.
COLUMNS = (
    ('keys', 'Connector', None),
    ('flavor', 'Flavor', 'details'),
    ('host', 'Host or file', 'details'),
    ('source', 'Source', None),
    ('test', 'Connection', 'test'),
)

#: The connector types' group headings (any other type is shown as it is spelled) and icons.
TYPE_LABELS = {'sql': 'SQL', 'api': 'API', 'valkey': 'Valkey', 'plugin': 'Plugin'}
TYPE_ICONS = {'sql': 'database', 'api': 'server', 'valkey': 'bolt', 'plugin': 'puzzle'}


def _text(value: Any) -> str:
    return '' if value is None else str(value)


def connector_plugin(row: Dict[str, Any]) -> Optional[str]:
    """The plugin behind a connector: a data plugin's `plugin:<name>`, or the plugin of its type."""
    if row.get('plugin'):
        return str(row['plugin'])
    typ, _, label = str(row.get('keys', '')).partition(':')
    return label if typ == 'plugin' and label else None


def source_parts(row: Dict[str, Any]) -> List[Any]:
    """
    Where a connector comes from (`Config`, `Default`, `Environment MRSM_SQL_FOO`, `Runtime`) and a
    View source link (an icon; the label is its accessible name and tooltip) to the plugin behind
    it. A plugin's connectors say nothing more: the plugin's name is in their keys, or on its page.
    """
    parts = []
    if row.get('source') != 'Plugin':
        source = str(row.get('source') or '')
        parts.append(html.Span(source, className=f"connectors-source connectors-source-{source.lower()}"))
        if row.get('source_detail'):
            parts.append(html.Code(row['source_detail'], className='connectors-source-detail'))
    plugin = connector_plugin(row)
    if plugin:
        parts.append(dcc.Link(
            [build_icon('code'), html.Span('View source', className='visually-hidden')],
            href='/dash/plugins/installed/' + quote(plugin, safe=''),
            className='connectors-plugin',
            title='View source',
        ))
    return parts


def is_file(row: Dict[str, Any]) -> bool:
    """Whether a connector's database is a file on this server."""
    from meerschaum.api.dash.connector_listing import FILE_FLAVORS
    return bool(row.get('type') == 'sql' and row.get('flavor') in FILE_FLAVORS and row.get('database'))


def _cell(field: str, row: Dict[str, Any]) -> Any:
    if field == 'keys':
        return html.Button(
            html.Code(row['keys'], className='connectors-keys'),
            id={'type':'connector-info-button','index':row['keys']},
            type='button', n_clicks=0, className='btn btn-link connector-key-button',
            **{'aria-haspopup':'dialog'},
        )
    if field == 'source':
        return source_parts(row)
    if field == 'host' and is_file(row):
        return html.Code(row['database'], className='connectors-file')
    if field == 'host' and row.get('host') and row.get('port'):
        return f"{row['host']}:{row['port']}"
    if field == 'test':
        return [
            html.Div(
                id={'type': 'connector-test-result', 'index': row['keys']},
                role='status',
                className='connectors-test-result',
            ),
            ### `connectors.css` shows the one of these that fits: before, during and after a test.
            dbc.Button(
                [
                    html.Span('Test', className='connectors-test-first'),
                    html.Span('Testing', className='connectors-test-running'),
                    html.Span([build_icon('refresh'), html.Span('Test again', className='visually-hidden')],
                              className='connectors-test-again', title='Test again'),
                ],
                id={'type': 'connector-test-button', 'index': row['keys']},
                n_clicks=0,
                color='secondary',
                size='sm',
                class_name='connectors-test-button',
            ),
        ] if row.get('testable') else ''
    return _text(row.get(field, None))


def type_label(typ: str) -> str:
    return TYPE_LABELS.get(typ, typ)


def _search_text(row: Dict[str, Any]) -> str:
    return ' '.join(
        _text(row.get(field, None)) for field in (
            'keys', 'type', 'plugin', 'source', 'source_detail', 'flavor', 'host', 'database', 'schema',
        )
    ).lower()


def _group_heading(typ: str, count: int, columns: int) -> Any:
    return html.Tr(
        html.Th(
            [
                build_icon(TYPE_ICONS.get(typ, 'plug')),
                html.Span(type_label(typ), className='connectors-group-name'),
                ' ',
                html.Span(str(count), className='connectors-group-count'),
            ],
            colSpan=columns,
            scope='rowgroup',
        ),
        className='connectors-group-heading',
    )


def build_table(rows: List[Dict[str, Any]], testable: bool, details: bool = True) -> Any:
    """
    One row group per connector type (in `list_connectors()`'s order: `sql`, `api`, `valkey`, the
    other types, then `plugin`). Without `details` a row has only its keys and source; the
    settings are read when a connector's dialog opens.
    """
    if not rows:
        return ui.empty_state('No connectors')
    if not details:
        rows = [
            {key: value for key, value in row.items()
             if key in ('keys', 'type', 'source', 'source_detail', 'plugin', 'testable')}
            for row in rows
        ]
    seen = {None: True, 'details': details, 'test': testable}
    columns = [(field, header) for field, header, who in COLUMNS if seen[who]]
    groups: Dict[str, List[Any]] = {}
    for row in rows:
        cells = []
        for field, header in columns:
            content = _cell(field, row)
            cells.append(html.Td(
                ### One box per cell, so on a phone (a card per connector) its parts wrap beside
                ### the label instead of running past the card; an empty cell stays `:empty`.
                (
                    None if (not content if isinstance(content, (str, list)) else False)
                    else html.Div(content, className='connectors-cell')
                ),
                className=f'connectors-col-{field}',
                **{'data-label': ('File' if is_file(row) else 'Host') if field == 'host' else header},
            ))
        typ = str(row.get('type') or str(row['keys']).split(':', 1)[0])
        groups.setdefault(typ, []).append(html.Tr(
            cells,
            **{'data-search': _search_text(row), 'data-keys': row['keys']},
        ))
    headers = [
        html.Th(header, scope='col', className=f'connectors-col-{field}') for field, header in columns
    ]
    return html.Div(
        html.Table(
            [html.Thead(html.Tr(headers))] + [
                html.Tbody(
                    [_group_heading(typ, len(body), len(columns))] + body,
                    className='connectors-group',
                    **{'data-type': typ},
                )
                for typ, body in groups.items()
            ],
            id='connectors-table',
            className='mrsm-table connectors-table',
        ),
        className='mrsm-table-frame',
    )


def connector_modal():
    return dbc.Modal([
        dbc.ModalHeader(dbc.ModalTitle(id='connector-info-title')),
        dbc.ModalBody(id='connector-info-body'),
    ],id='connector-info-modal',is_open=False,size='lg',scrollable=True,
       class_name='connector-info-modal')


#: The connection settings the modal lists first: `(field, label)`.
SUMMARY = (('flavor', 'Flavor'), ('host', 'Host'), ('port', 'Port'), ('database', 'Database'),
           ('schema', 'Schema'))


def connector_info(row, details):
    """
    The dialog's body for a freshly authorized, secret-masked listing row: its source, and with
    `details` the connection settings, each value shown once (the title holds the keys).
    """
    entries = [html.Dt('Source'), html.Dd(source_parts(row), className='connector-info-source')]
    shown = {}
    for field, label in SUMMARY:
        value = row.get(field)
        if details and value not in (None, ''):
            entries += [html.Dt(label), html.Dd(str(value))]
            shown[field] = value
    body = [html.Dl(entries, className='connector-info-summary')]
    if details:
        body.append(connector_inspection(row, shown))
    return body


def connector_inspection(row, shown=None):
    """
    The settings the summary does not already show (a URI stays: it is how the connector is
    configured), and the keys its type requires and supports. `None` when there is nothing more.
    """
    shown = shown or {}
    attributes = {
        key: value for key, value in (row.get('attributes') or {}).items()
        if not (key in shown and str(value) == str(shown[key]))
    }
    fields = row.get('fields') or {}
    metadata = []
    for key,label in (('required','Required keys'),('supported','Supported keys')):
        if fields.get(key):
            metadata += [html.Dt(label),html.Dd(', '.join(fields[key]))]
    if not attributes and not metadata:
        return None
    return html.Section([
        html.H5('Other settings' if shown else 'Settings') if attributes else None,
        html.Pre(json.dumps(attributes,indent=2,sort_keys=True,
                            default=str,ensure_ascii=False),className='connectors-attributes')
        if attributes else None,
        html.Dl(metadata,className='connectors-fields') if metadata else None,
    ],className='connector-inspection')


def route(pathname: Optional[str] = None, href: Optional[str] = None) -> List[Any]:
    """The Connectors page."""
    from meerschaum.api.dash.access import resolve_viewer
    from meerschaum.api.dash.connector_listing import list_connectors, mask_text
    state = get_nav_state()
    session_id = state.get('session_id', None)
    viewer = resolve_viewer({'session-id': session_id} if session_id else {})
    if not viewer.can_view_connectors:
        children = ui.empty_state('The connectors are not available to your account')
    else:
        try:
            children = [
                ui.filters(ui.html.Label(
                    'Filter connectors', htmlFor='connectors-filter', className='visually-hidden',
                ), dbc.Input(
                    id='connectors-filter',
                    type='search',
                    placeholder='Filter connectors',
                    debounce=False,
                    class_name='mrsm-search',
                )),
                build_table(
                    list_connectors(viewer=viewer),
                    viewer.can_test_connectors,
                    details=viewer.can_see_connector_details,
                ),
            ]
        except Exception as e:
            children = alert_from_success_tuple((False, f"Could not list the connectors: {mask_text(e)}"))
    return [
        build_pages_navbar(),
        ui.page('Connectors', children, id='connectors-page'),
        html.Div(id='connectors-filter-dummy', hidden=True),
        connector_modal(),
    ]
