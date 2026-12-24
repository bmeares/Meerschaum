#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The parts every page of the console is built from, styled by `assets/01_ui.css` in the tokens of
`assets/00_tokens.css`: a page with its header, sections, filters, fields, tables, states, tags and empty
states. Use these instead of a page's own classes, so the pages keep one look.

`status_html()`, `tag_html()` and `esc()` are the same parts as escaped HTML, for the tables
drawn as one `dcc.Markdown` (see README.md: thousands of components are slow to render).
"""

from __future__ import annotations

import html as _html

import dash_bootstrap_components as dbc
from meerschaum.utils.typing import Any, List, Optional
from meerschaum.api import CHECK_UPDATE
from meerschaum.utils.packages import import_html, import_dcc
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)

#: The color of each state of a pipe, Pipeline, run or job: `ok`, `run`, `warn`, `bad`, `paused`,
#: `idle` or `none` (nothing recorded yet).
STATE_KINDS = {
    'ok': 'ok', 'synced': 'ok', 'succeeded': 'ok', 'success': 'ok', 'caught_up': 'ok',
    'running': 'run', 'syncing': 'run', 'started': 'run',
    'stalled': 'warn', 'pending': 'warn', 'warning': 'warn', 'flush_pending': 'warn',
    'rebuild_pending': 'warn',
    'failed': 'bad', 'failing': 'bad', 'error': 'bad', 'upstream_failed': 'bad', 'flush': 'bad',
    'rebuild': 'bad',
    'paused': 'paused',
    'stopped': 'idle', 'cancelled': 'idle', 'skipped': 'idle', 'observe': 'idle',
}


def _join(*names: Optional[str]) -> str:
    return ' '.join(name for name in names if name)


def _listed(children: Any) -> List[Any]:
    if children is None:
        return []
    return list(children) if isinstance(children, (list, tuple)) else [children]


def esc(value: Any) -> str:
    """Text or an attribute of a `dcc.Markdown` table's HTML: escaped, braces (JSX) and newlines too."""
    return (
        _html.escape(str(value), quote=True)
        .replace('{', '&#123;').replace('}', '&#125;')
        .replace('\r', '&#13;').replace('\n', '&#10;')
    )


def page_header(
    title: Any,
    actions: Any = None,
    meta: Any = None,
    back: Any = None,
    title_id: Optional[str] = None,
) -> Any:
    """
    The header of a page: its title (an `h1`), short facts beside it (`meta`: a count, a badge)
    and its actions on the right, the main one (`color='primary'`) last. `back` is a
    `(label, href)` link above the title.
    """
    row = [html.H1(title, className='mrsm-page-title', **({'id': title_id} if title_id else {}))]
    if meta is not None:
        row.append(html.Div(meta, className='mrsm-page-meta'))
    if _listed(actions):
        row.append(html.Div(_listed(actions), className='mrsm-page-actions'))
    header = html.Header(row, className='mrsm-page-header')
    if back is None:
        return header
    label, href = back
    return html.Div([dcc.Link(label, href=href, className='mrsm-back'), header])


def page(
    title: Any,
    children: Any,
    actions: Any = None,
    meta: Any = None,
    back: Any = None,
    id: Optional[str] = None,
    title_id: Optional[str] = None,
    narrow: bool = False,
    class_name: Optional[str] = None,
    **kwargs: Any
) -> Any:
    """The `<main>` of a console page: its header, then `children`. `narrow` is for a form."""
    if id:
        kwargs['id'] = id
    return html.Main(
        [page_header(title, actions=actions, meta=meta, back=back, title_id=title_id)]
        + _listed(children),
        className=_join('mrsm-page', 'mrsm-page-narrow' if narrow else None, class_name),
        **kwargs
    )


def section(title: Any, children: Any, actions: Any = None, **kwargs: Any) -> Any:
    """A titled part of a page, with its own actions on the right."""
    header = [html.H2(title, className='mrsm-section-title')]
    if _listed(actions):
        header.append(html.Div(_listed(actions), className='mrsm-section-actions'))
    class_name = kwargs.pop('className', None)
    return html.Section(
        [html.Div(header, className='mrsm-section-header')] + _listed(children),
        className=_join('mrsm-section', class_name),
        **kwargs
    )


def sentence(text: str) -> str:
    """A text with its first letter in upper case: a table's cell reads `Just now`."""
    return text[:1].upper() + text[1:]


def filters(*children: Any, **kwargs: Any) -> Any:
    """The row of filters above a table; give the search field the class `mrsm-search`."""
    class_name = kwargs.pop('className', None)
    return html.Div(list(children), className=_join('mrsm-filters', class_name), **kwargs)


def field(label: str, control: Any, control_id: Any = None, **kwargs: Any) -> Any:
    """A field of a form: its label above its control (`control_id` ties the two together)."""
    class_name = kwargs.pop('className', None)
    label_kwargs = {'htmlFor': control_id} if isinstance(control_id, str) else {}
    return html.Div(
        [html.Label(label, className='mrsm-field-label', **label_kwargs)] + _listed(control),
        className=_join('mrsm-field', class_name),
        **kwargs
    )


def table(header: Optional[List[Any]], rows: List[Any], **kwargs: Any) -> Any:
    """
    A table in the console's frame. `header` is a list of labels (or `html.Th`, or nothing for a
    table of facts), `rows` a list of `html.Tr`. With the class `mrsm-table-list` each row is a
    list on a phone (`cell`): the first cell and the `mrsm-cell-actions` one share the first line.
    For more than about 50 rows, draw one `dcc.Markdown` instead (README.md).
    """
    class_name = kwargs.pop('className', None)
    cells = [
        label if getattr(label, '_type', None) == 'Th' else html.Th(label) for label in (header or [])
    ]
    return html.Div(
        html.Table(
            ([html.Thead(html.Tr(cells))] if cells else []) + [html.Tbody(rows)],
            className=_join('mrsm-table', class_name),
            **kwargs
        ),
        className='mrsm-table-frame',
    )


def cell(label: str, children: Any, **kwargs: Any) -> Any:
    """A cell of a `mrsm-table-list` table: on a phone its row is a list, with `label` beside it."""
    return html.Td(children, **{'data-label': label}, **kwargs)


def row_menu(items: List[Any], label: str = 'Actions', **kwargs: Any) -> Any:
    """The `⋮` menu of a table's row, in a cell of the class `mrsm-cell-actions`."""
    class_name = kwargs.pop('class_name', None)
    return dbc.DropdownMenu(
        items,
        label=[html.Span('⋮', **{'aria-hidden': 'true'}), html.Span(label, className='visually-hidden')],
        toggle_class_name='job-row-menu-toggle',
        color='link',
        size='sm',
        align_end=True,
        class_name=_join('mrsm-row-menu', class_name),
        **kwargs
    )


def empty_state(title: Any, actions: Any = None, heading: bool = False, **kwargs: Any) -> Any:
    """
    What a page or a table shows when it has nothing: a short title and what to do next. The
    title is the page's `h1` with `heading`.
    """
    children = [(html.H1 if heading else html.P)(title, className='mrsm-empty-title')]
    if _listed(actions):
        children.append(html.Div(_listed(actions), className='mrsm-empty-actions'))
    class_name = kwargs.pop('className', None)
    return html.Div(children, className=_join('mrsm-empty', class_name), **kwargs)


def state_kind(state: Any) -> str:
    """The color of a state (`STATE_KINDS`); an unknown one is `none`."""
    return STATE_KINDS.get(str(state or '').strip().lower().replace(' ', '_').replace('-', '_'), 'none')


def state_label(state: Any) -> str:
    """A state as shown: `upstream_failed` is `Upstream failed`."""
    text = str(state or '').strip().replace('_', ' ')
    return (text[:1].upper() + text[1:]) if text else 'None'


def status(state: Any, label: Any = None, **kwargs: Any) -> Any:
    """A state as a colored dot and a word: `status('failed', 'Failed 2 min ago')`."""
    class_name = kwargs.pop('className', None)
    return html.Span(
        label if label is not None else state_label(state),
        className=_join('mrsm-status', f'mrsm-status-{state_kind(state)}', class_name),
        **kwargs
    )


def status_html(state: Any, label: Optional[str] = None) -> str:
    """`status()` as escaped HTML."""
    text = esc(label if label is not None else state_label(state))
    return f'<span className="mrsm-status mrsm-status-{state_kind(state)}">{text}</span>'


def tag(text: Any) -> Any:
    """A pipe's tag."""
    return html.Span(str(text), className='mrsm-tag')


def tag_html(text: Any) -> str:
    """`tag()` as escaped HTML."""
    return f'<span className="mrsm-tag">{esc(text)}</span>'
