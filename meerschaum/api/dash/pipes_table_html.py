#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Pipes table's HTML (`pipes_table.py` reads, filters and sorts its rows).
"""

from __future__ import annotations

from meerschaum.utils.typing import Any, Dict, List, Optional
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import pipes_table, ui

html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)

# The table is one `dcc.Markdown` of HTML (`dangerously_allow_html`, which the component parses
# as JSX): Dash's renderer takes time that grows faster than the number of components one callback
# returns (a page of 100 rows built from components took seconds to appear, 200 rows about 20 s),
# while the same rows as HTML appear at once. Every value is escaped (`ui.esc`); the rows' links are
# `dccLink`s (in-place navigation; the component drops their class and title), and the headers' sort buttons and the rows' checkboxes answer
# through `assets/pipes.js`.

_JSX_ATTRIBUTE_NAMES = {'class_name': 'className', 'col_span': 'colSpan'}


def _tag(name: str, children: Any = '', **attributes: Any) -> str:
    """`<name attributes>children</name>`; `children` is HTML (escape text with `ui.esc`)."""
    attrs = ''.join(
        f' {_JSX_ATTRIBUTE_NAMES.get(key, key.replace("_", "-"))}="{ui.esc(value)}"'
        for key, value in attributes.items()
        if value is not None and value is not False
    )
    content = ''.join(children) if isinstance(children, (list, tuple)) else str(children)
    return f'<{name}{attrs}>{content}</{name}>'


def pipe_title_html(
    connector_keys: str,
    metric_key: str,
    location_key: Optional[str] = None,
) -> str:
    """`pipe_title()` as the table's HTML."""
    args = [('connector', connector_keys), ('metric', metric_key)]
    if location_key is not None:
        args.append(('location', location_key))
    return _tag('span', 'Pipe(' + ', '.join(
        _tag('span', ui.esc(repr(str(value))), class_name=f'mrsm-repr-{kind}') for kind, value in args
    ) + ')', class_name='mrsm-pipe-repr')


def job_links_html(jobs: List[Dict[str, Any]]) -> str:
    """`pipes_table.job_badges()` as the table's HTML."""
    return ''.join(
        _tag(
            'span', _tag('dccLink', ui.esc(job['name']), href=pipes_table.job_href(job)),
            title=pipes_table.job_title(job),
            class_name=f"mrsm-status mrsm-status-{ui.state_kind(job.get('status'))} pipes-job",
        )
        for job in pipes_table.unique_jobs(jobs)
    )


def lock_html(locks: List[str]) -> str:
    """A lock icon titled with the locks (empty for an unlocked pipe)."""
    if not locks:
        return ''
    title = pipes_table.locks_title(locks)
    return _tag(
        'span',
        [
            _tag('span', '', class_name='mrsm-icon mrsm-icon-lock', aria_hidden='true'),
            _tag('span', ui.esc(title), class_name='visually-hidden'),
        ],
        class_name='pipes-lock', title=title,
    )


def team_html(row: Dict[str, Any]) -> str:
    """The Team cell: the team (Everyone when none), and `private` or `everyone` visibility."""
    from meerschaum.api.dash.access import EVERYONE
    html_text = ui.esc(row.get('team') or EVERYONE)
    visibility = row.get('visibility') or 'team'
    if visibility != 'team':
        html_text += ' ' + ui.tag_html(visibility)
    return html_text


#: The colors of `status_kind()` (`ui.STATE_KINDS`).
_STATUS_STATES = {'failing': 'failed', 'ok': 'ok'}


def render_rows_html(
    rows: List[Dict[str, Any]],
    stats: Dict[str, Dict[str, Any]],
    global_instance: Optional[str] = None,
    show_team: bool = True,
    selectable: bool = False,
) -> str:
    """The table body's rows (each opens its pipe's page); `selectable` ones have a checkbox."""
    out = []
    for row in rows:
        entry = stats.get(row['ref']) or {}
        status_text, status_title, kind = pipes_table.status_cell(entry)
        sync_time, sync_time_title = pipes_table.sync_time_cell(entry)
        pipe_cell = _tag(
            'dccLink', pipe_title_html(row['ck'], row['mk'], row['lk']),
            href=row['href'],
        ) + lock_html(list(row.get('locks') or []))
        if global_instance and row['instance'] != str(global_instance):
            pipe_cell += _tag('span', ui.esc(row['instance']), class_name='badge bg-secondary pipes-instance-badge')
        cells = [
            (_tag('td', _select_html(f"Select {row['label']}", 'pipes-select'),
                  class_name='pipes-col-select') if selectable else ''),
            _tag('td', pipe_cell, class_name='pipes-col-pipe'),
            _tag('td', ('…' if kind == 'loading' else ui.status_html(_STATUS_STATES.get(kind), status_text)),
                 class_name='pipes-col-status', title=status_title),
            _tag('td', ui.esc(pipes_table.rows_text(entry)), class_name='pipes-col-rows mrsm-num',
                 title=str(entry.get('error') or ''), data_label='Rows'),
            _tag('td', ui.esc(sync_time), class_name='pipes-col-sync-time',
                 title=sync_time_title, data_label='Newest row'),
            (_tag('td', team_html(row), class_name='pipes-col-team', data_label='Team')
             if show_team else ''),
            _tag('td', _tag('div', [ui.tag_html(tag) for tag in row['tags']], class_name='pipes-tags')
                 if row['tags'] else '', class_name='pipes-col-tags', data_label='Tags'),
            _tag('td', job_links_html(entry.get('jobs') or []),
                 class_name='pipes-col-jobs', data_label='Jobs'),
        ]
        out.append(_tag('tr', cells, class_name='pipes-table-row', data_href=row['href'], data_ref=row['ref']))
    return ''.join(out)


def _select_html(label: str, class_name: str) -> str:
    return f'<input type="checkbox" className="form-check-input {class_name}" aria-label="{ui.esc(label)}" />'


def sort_header_class(column: str, sort: Optional[Dict[str, Any]]) -> str:
    sort = sort or {}
    if sort.get('column', 'pipe') != column:
        return 'pipes-sort-button'
    return 'pipes-sort-button ' + ('pipes-sort-asc' if sort.get('ascending', True) else 'pipes-sort-desc')


def table_header_html(
    sort: Optional[Dict[str, Any]] = None,
    show_team: bool = True,
    selectable: bool = False,
) -> str:
    """
    The header row: a sort button per sortable column (`aria-sort` on the sorted one). The Team
    column is left out (`show_team`) on an instance whose pipes are all Everyone's.
    """
    sort = sort or {'column': 'pipe', 'ascending': True}
    cells = [_tag(
        'th', _select_html('Select every pipe on this page', 'pipes-select-page'),
        scope='col', class_name='pipes-col-select',
    )] if selectable else []
    for column, label in pipes_table.SORT_COLUMNS:
        if column == 'team' and not show_team:
            continue
        if sort.get('column', 'pipe') == column:
            aria_sort = 'ascending' if sort.get('ascending', True) else 'descending'
        else:
            aria_sort = 'none'
        cells.append(_tag(
            'th',
            _tag('button', ui.esc(label), type='button', id=f'pipes-sort-{column}',
                 class_name=sort_header_class(column, sort), data_sort=column),
            id=f'pipes-header-{column}', scope='col', aria_sort=aria_sort,
            class_name=f'pipes-col-{column.replace("_", "-")}' + (' mrsm-num' if column == 'rows' else ''),
        ))
    cells += [
        _tag('th', 'Tags', scope='col', class_name='pipes-col-tags'),
        _tag('th', 'Jobs', scope='col', class_name='pipes-col-jobs'),
    ]
    return _tag('thead', _tag('tr', cells))


#: A row's spinner while the table loads (Bootstrap's, as `dbc.Spinner(size='sm')`).
SPINNER_HTML: str = _tag('div', '', class_name='spinner-border spinner-border-sm text-secondary', role='status')


def render_table_html(
    rows: List[Dict[str, Any]],
    stats: Dict[str, Dict[str, Any]],
    global_instance: Optional[str] = None,
    sort: Optional[Dict[str, Any]] = None,
    empty_text: str = 'No pipes match.',
    loading: bool = False,
    show_team: bool = True,
    selectable: bool = False,
    progress: str = '',
) -> str:
    """The whole table: the header and the rows, a spinner (`loading`, with its `progress`) or `empty_text`."""
    if loading or not rows:
        columns = len(pipes_table.SORT_COLUMNS) + 2 - (0 if show_team else 1) + (1 if selectable else 0)
        note = (SPINNER_HTML + ui.esc(progress)) if loading else ui.esc(empty_text)
        body = _tag('tr', _tag('td', note, col_span=columns, class_name='pipes-empty-row'))
    else:
        body = render_rows_html(rows, stats, global_instance, show_team=show_team, selectable=selectable)
    return _tag(
        'table',
        [table_header_html(sort, show_team, selectable), _tag('tbody', body, id='pipes-table-body')],
        id='pipes-table', class_name='mrsm-table pipes-table',
    )


def build_table_layout(selectable: bool = False) -> Any:
    """The table (a spinner until the rows load), in its scrolling frame."""
    return html.Div(
        dcc.Markdown(
            render_table_html([], {}, loading=True, selectable=selectable),
            id='pipes-table-markdown',
            dangerously_allow_html=True,
            className='pipes-table-markdown',
        ),
        className='mrsm-table-frame',
    )
