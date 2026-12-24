#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The rows of a pipe page's Data tab (`pipe_data.py`): one page of them as a table. A page is
read through `pipe.get_data()`, checked and capped as the chart's rows are.
"""

from __future__ import annotations

import json
from datetime import timedelta

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, List, Optional
from meerschaum.api.dash import ui
from meerschaum.api.dash.pipe_data import (
    ROW_CAP, DEFAULT_COLUMNS, _EPOCH, _axis_bound, _chosen, _number, axis_number, check_params, read_facts, resolve_range
)

#: The most values one read asks for (a wide pipe sorts fewer rows).
CELL_CAP: int = 1_000_000
PAGE_SIZE: int = 50
#: Text up to this length is shown in its cell; longer text opens, up to `MAX_TEXT`.
SHORT_TEXT: int = 80
MAX_TEXT: int = 10_000


def _sort_value(value: Any, kind: str) -> Any:
    if kind in ('number', 'int', 'bool'):
        return _number(value)
    return str(value).lower()


def read_table(pipe: mrsm.Pipe, query: Dict[str, Any]) -> Dict[str, Any]:
    """
    One page of rows for a table query (`columns`, `sort`, `page`, `range`, `begin`, `end`,
    `params`): `{docs, columns, facts, page, start, more, total, capped, sort}`. Newest first;
    another column sorts the newest rows, up to the cap. Raises `ValueError` as `read_chart()`.
    """
    query = query if isinstance(query, dict) else {}
    facts = read_facts(pipe)
    names = list(facts['columns'])
    columns = _chosen(facts, query.get('columns'), names, 'a column') or names[:DEFAULT_COLUMNS]
    params = check_params(facts, query.get('params'))
    begin, end = resolve_range(pipe, facts, query, params)
    axis = facts['datetime']

    sort = str(query.get('sort') or '')
    descending = sort.startswith('-')
    column = sort[1:] if descending else sort
    if column and column not in facts['columns']:
        raise ValueError(f'There is no column {column!r} to sort by.')
    if not column:
        column, descending = axis, True
    in_order = column == axis
    ### The oldest of the newest rows come after them: read those first, as the chart does.
    reversed_window = in_order and not descending and query.get('range') == 'newest'
    read_columns = list(dict.fromkeys([*columns, *([column] if column else [])]))
    cap = min(ROW_CAP, CELL_CAP // max(len(read_columns), 1))
    try:
        page = max(1, int(query.get('page') or 1))
    except (TypeError, ValueError, OverflowError):
        page = 1
    page = min(page, -(-cap // PAGE_SIZE))
    start = (page - 1) * PAGE_SIZE
    ### There is no offset: a page reads the rows before it too, so never past the cap.
    limit = min(cap, start + PAGE_SIZE) + 1 if in_order and not reversed_window else cap + 1
    docs = pipe.get_data(
        select_columns=read_columns,
        begin=_axis_bound(begin, facts),
        end=_axis_bound(end, facts, up=True),
        params=(params or None),
        order=('desc' if axis and (descending or reversed_window or not in_order) else 'asc'),
        limit=limit,
        as_docs=True,
    ) or []
    capped, total = False, None
    if reversed_window:
        capped = len(docs) > cap
        docs = docs[:cap][::-1]
        total = len(docs)
        more = total > start + PAGE_SIZE
    elif in_order:
        more = len(docs) > start + PAGE_SIZE
        capped = len(docs) > cap
        more = more and not capped
        total = len(docs) if len(docs) < limit else None
        docs = docs[:cap]
    else:
        capped = len(docs) > cap
        docs = docs[:cap]
        kind = facts['columns'][column]
        empty = [doc for doc in docs if doc.get(column) is None or _sort_value(doc[column], kind) is None]
        full = [doc for doc in docs if doc.get(column) is not None and _sort_value(doc[column], kind) is not None]
        full.sort(key=lambda doc: _sort_value(doc[column], kind), reverse=descending)
        docs = full + empty
        total = len(docs)
        more = total > start + PAGE_SIZE
    return {
        'docs': docs[start:start + PAGE_SIZE],
        'columns': columns,
        'facts': facts,
        'page': page,
        'start': start,
        'more': more,
        'total': total,
        'capped': capped,
        'sort': (column, descending),
    }


def summary_text(table: Dict[str, Any], exact: Optional[int] = None) -> str:
    """`1–50 of 3,000`, or `1–50 of the newest 50,000`."""
    shown = len(table['docs'])
    if not shown:
        return '0 rows'
    text = f"{table['start'] + 1:,}–{table['start'] + shown:,}"
    if table['total'] is not None:
        return f"{text} of {'the newest ' if table['capped'] else ''}{table['total']:,}"
    return text if exact is None else f'{text} of {exact:,}'


def count_rows(pipe: mrsm.Pipe, query: Dict[str, Any], facts: Dict[str, Any]) -> Optional[int]:
    """The rows a table query matches, or `None` for a pipe too large to count for a label."""
    from meerschaum.api.dash import pipes_table
    try:
        rows, estimated = pipes_table.get_rowcount(pipe)
        if estimated:
            return None
        params = check_params(facts, query.get('params'))
        begin, end = resolve_range(pipe, facts, query, params)
        if params or begin is not None or end is not None:
            rows = int(pipe.get_rowcount(
                begin=_axis_bound(begin, facts), end=_axis_bound(end, facts, up=True), params=(params or None),
            ))
        return min(rows, ROW_CAP) if query.get('range') == 'newest' else rows
    except Exception:
        return None


def _decimals(values: List[Any]) -> int:
    """The decimals that show every number of a column on the page (at most 4), so they line up."""
    most = 0
    for value in values:
        number = _number(value)
        if number is not None and 1e-4 <= abs(number) < 1e15:
            most = max(most, len(f'{number:.4f}'.rstrip('0').partition('.')[2]))
    return most


def _number_text(value: Any, decimals: Optional[int]) -> str:
    number = _number(value)
    if number is None or decimals is None:
        return str(value)
    if number and not 1e-4 <= abs(number) < 1e15:
        return f'{number:.6g}'
    return f'{int(number):,}' if not decimals else f'{number:,.{decimals}f}'


def cell_html(value: Any, kind: str, decimals: Optional[int] = None) -> str:
    """
    A value as a `<td>`: `NULL` marked as such, numbers and times formatted (the stored value in
    `title`), long text shortened and opened in place. A number without `decimals` is shown as
    stored (it names something).
    """
    esc = ui.esc
    if value is None or value != value:
        return '<td><span className="pipe-data-null">NULL</span></td>'
    if kind in ('number', 'int'):
        return f'<td className="mrsm-num" title="{esc(value)}">{esc(_number_text(value, decimals))}</td>'
    if kind == 'bool':
        number = _number(value)
        return f'<td>{esc(value if number is None else ("true" if number else "false"))}</td>'
    if kind == 'datetime':
        number = axis_number(value, {})
        if number is None:
            return f'<td>{esc(str(value)[:SHORT_TEXT])}</td>'
        moment = _EPOCH + timedelta(seconds=number)
        text = moment.strftime('%Y-%m-%d %H:%M:%S')
        if moment.microsecond:
            text += f'.{moment.microsecond:06d}'.rstrip('0')
        return f'<td className="pipe-data-time" title="{esc(value)}">{esc(text)}</td>'
    if isinstance(value, (bytes, bytearray, memoryview)):
        value = bytes(value)
        text, short = value[:MAX_TEXT // 2].hex(' '), f'{len(value):,} bytes'
        size = len(value) * 3
    else:
        text = json.dumps(value, default=str) if isinstance(value, (dict, list)) else str(value)
        size = len(text)
        if size <= SHORT_TEXT and '\n' not in text:
            return f'<td>{esc(text)}</td>'
        short = ' '.join(text[:SHORT_TEXT].split()) + '…'
        if kind == 'json' and size <= MAX_TEXT:
            try:
                text = json.dumps(json.loads(text), indent=2, ensure_ascii=False)
            except ValueError:
                pass
    if size > MAX_TEXT:
        text = text[:MAX_TEXT] + f'… ({size:,} characters)'
    return (
        f'<td><details className="pipe-data-long"><summary>{esc(short)}</summary>'
        f'<pre>{esc(text)}</pre></details></td>'
    )


def table_html(table: Dict[str, Any]) -> str:
    """The page of rows as one block of escaped HTML (README.md: components are slow to render)."""
    facts, (sorted_by, descending) = table['facts'], table['sort']
    esc = ui.esc
    header = []
    for name in table['columns']:
        kind = facts['columns'][name]
        order = ('descending' if descending else 'ascending') if name == sorted_by else 'none'
        numeric = ' className="mrsm-num"' if kind in ('number', 'int') else ''
        header.append(
            f'<th{numeric} aria-sort="{order}" scope="col"><button type="button" className="pipe-data-sort" '
            f'data-sort="{esc(name)}">{esc(name)}</button></th>'
        )
    ### A number that names something (an id, an integer time axis) is not a quantity.
    names = {*facts['ids'], *(() if facts['time'] else (facts['datetime'],))}
    decimals = {
        name: _decimals([doc.get(name) for doc in table['docs']])
        for name in table['columns'] if facts['columns'][name] in ('number', 'int') and name not in names
    }
    rows = [
        '<tr>' + ''.join(
            cell_html(doc.get(name), facts['columns'][name], decimals.get(name)) for name in table['columns']
        ) + '</tr>'
        for doc in table['docs']
    ]
    return (
        '<table className="mrsm-table pipe-data-rows"><thead><tr>' + ''.join(header)
        + '</tr></thead><tbody>' + ''.join(rows) + '</tbody></table>'
    )
