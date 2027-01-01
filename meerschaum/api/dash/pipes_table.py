#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Pipes page (`/dash/pipes`): a searchable, sortable table of the instance's pipes.

The table loads in two steps. The listing supplies keys, tags and targets in one bulk read.
`pipe_stats.py` reads sync statuses and fills the slow columns for the rows on screen.
The caches stay on the server in `pipes_cache.py`. `pipes_table_html.py` draws the rows.
"""

from __future__ import annotations

import threading
import time
from datetime import datetime, timezone
from urllib.parse import parse_qs, quote, quote_plus

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import editors, pipes_cache, ui

html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
#: Rows per page of the table.
PAGE_SIZE: int = 100

#: Sorting by these columns needs every filtered row's statistics.
SLOW_COLUMNS = frozenset({'rows', 'sync_time'})

#: The most rows whose statistics are computed for a sort or the Never synced filter, and for how
#: long (seconds) one request computes them before the page shows how far it got.
MAX_STATS_ROWS: int = 2000
STATS_BUDGET_SECONDS: float = 1.0

#: The sortable columns, in table order: `(column, header)`.
SORT_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ('pipe', 'Pipe'),
    ('status', 'Status'),
    ('rows', 'Rows'),
    ('sync_time', 'Newest row'),
    ('team', 'Team'),
)

#: The values of the `status` filter (`?status=` in the URL).
STATUS_FILTERS: Tuple[Tuple[str, str], ...] = (
    ('any', 'Any status'),
    ('failing', 'Failing'),
    ('ok', 'Synced'),
    ('never', 'Never synced'),
)

#: The values of the owner filter (`?scope=` in the URL): the viewer's own pipes, their teams'
#: pipes, or every pipe they may see.
SCOPE_FILTERS: Tuple[Tuple[str, str], ...] = (
    ('all', 'All'),
    ('mine', 'Mine'),
    ('teams', 'My teams'),
)

#: How long (seconds) a viewer's listing is reused while they search, sort and page (opening the
#: page reads it again), and how many listings are kept.
LISTING_TTL_SECONDS: float = 60.0
MAX_LISTINGS: int = 32


# ------------------------------------------------------------------------------------------------
# Keys and labels
# ------------------------------------------------------------------------------------------------

def pipe_path(
    connector_keys: str,
    metric_key: str,
    location_key: Optional[str] = None,
    instance_keys: Optional[str] = None,
) -> str:
    """The console path of a pipe's page (`/dash/pipes/<ck>/<mk>[/<lk>]?instance=...`)."""
    parts = [connector_keys, metric_key] + ([location_key] if location_key is not None else [])
    path = '/dash/pipes/' + '/'.join(quote(str(part), safe='') for part in parts)
    if instance_keys:
        path += '?instance=' + quote(str(instance_keys), safe='')
    return path


def pipe_title(
    connector_keys: str,
    metric_key: str,
    location_key: Optional[str] = None,
    instance_keys: Optional[str] = None,
) -> Any:
    """
    `Pipe('ck', 'mk', 'lk')` in monospace, colored like the CLI's `pipe_repr()` (the connector
    keys green, the metric blue, the location magenta), with `instance='...'` when given.
    """
    def _arg(value: str, kind: str):
        return html.Span(repr(str(value)), className=f'mrsm-repr-{kind}')

    parts = [html.Span('Pipe(', className='mrsm-repr-type'), _arg(connector_keys, 'connector')]
    parts += [html.Span(', ', className='mrsm-repr-punctuation'), _arg(metric_key, 'metric')]
    if location_key is not None:
        parts += [html.Span(', ', className='mrsm-repr-punctuation'), _arg(location_key, 'location')]
    if instance_keys:
        parts += [
            html.Span(', instance=', className='mrsm-repr-punctuation'),
            _arg(instance_keys, 'instance'),
        ]
    parts.append(html.Span(')', className='mrsm-repr-type'))
    return html.Span(parts, className='mrsm-pipe-repr')


def pipe_label(
    connector_keys: str,
    metric_key: str,
    location_key: Optional[str] = None,
) -> str:
    """The plain text of `pipe_title()` (without the instance)."""
    args = [repr(str(connector_keys)), repr(str(metric_key))]
    if location_key is not None:
        args.append(repr(str(location_key)))
    return f"Pipe({', '.join(args)})"


def error_text(error: Any, connector: Any = None) -> str:
    """An exception's message for the page, with `connector`'s secrets (and URIs' credentials) masked."""
    from meerschaum.utils.misc import remove_ansi
    text = remove_ansi(str(error) or type(error).__name__).strip()
    ### Without the CLI's leading symbol (`🛑 Unable to parse ...`).
    while text and not (text[0].isalnum() or text[0] in '\'"([{<`'):
        text = text[1:].lstrip()
    text = text or type(error).__name__
    try:
        from meerschaum.api.dash.connector_listing import collect_secrets, scrub
        attributes = {
            key: value
            for key, value in vars(connector).items()
            if not str(key).startswith('_')
        } if connector is not None else {}
        return scrub(text, collect_secrets(attributes))
    except Exception:
        return text


# ------------------------------------------------------------------------------------------------
# Filters in the URL
# ------------------------------------------------------------------------------------------------

def _query_list(query: Dict[str, List[str]], key: str) -> List[str]:
    values = []
    for value in query.get(key, []) or []:
        values.extend(part for part in str(value).split(',') if part != '')
    return values


def filters_from_search(search: Optional[str]) -> Dict[str, Any]:
    """
    The Pipes page's filters from its URL query (`?connector_keys=a,b&metric_keys=...
    &location_keys=...&tags=...&status=failing&q=...&instance=...`).
    """
    query = parse_qs((search or '').lstrip('?'))
    status = (query.get('status', [''])[0] or '').lower()
    if status == 'any':
        status = ''
    scope = (query.get('scope', [''])[0] or '').lower()
    if scope == 'all':
        scope = ''
    return {
        'connector_keys': _query_list(query, 'connector_keys'),
        'metric_keys': _query_list(query, 'metric_keys'),
        'location_keys': _query_list(query, 'location_keys'),
        'tags': _query_list(query, 'tags'),
        'status': status if status in {key for key, _ in STATUS_FILTERS} else '',
        'scope': scope if scope in {key for key, _ in SCOPE_FILTERS} else '',
        'q': (query.get('q', [''])[0] or '').strip(),
        'instance': query.get('instance', [None])[0] or None,
    }


#: The filters that choose which rows are read; the others narrow them.
KEY_FILTERS: Tuple[str, ...] = ('connector_keys', 'metric_keys', 'location_keys', 'tags')


def rows_key(filters: Dict[str, Any], instance_keys: str) -> List[Any]:
    """
    What the table's rows depend on: the instance and the key and tag filters. The search and the
    status filter narrow the same rows.
    """
    return [
        str(instance_keys),
        *[sorted(str(value) for value in (filters.get(key) or [])) for key in KEY_FILTERS],
    ]


def search_from_filters(
    connector_keys: Optional[List[str]] = None,
    metric_keys: Optional[List[str]] = None,
    location_keys: Optional[List[str]] = None,
    tags: Optional[List[str]] = None,
    status: Optional[str] = None,
    instance: Optional[str] = None,
    q: Optional[str] = None,
    scope: Optional[str] = None,
) -> str:
    """The URL query of the Pipes page's filters (the inverse of `filters_from_search`)."""
    parts = []
    for key, values in (
        ('connector_keys', connector_keys),
        ('metric_keys', metric_keys),
        ('location_keys', location_keys),
        ('tags', tags),
    ):
        values = [str(value) for value in (values or []) if value is not None and str(value) != '']
        if values:
            parts.append(key + '=' + ','.join(quote_plus(value) for value in values))
    if status and status != 'any':
        parts.append('status=' + quote_plus(status))
    if scope and scope != 'all':
        parts.append('scope=' + quote_plus(scope))
    q = str(q or '').strip()
    if q:
        parts.append('q=' + quote_plus(q))
    if instance:
        parts.append('instance=' + quote_plus(str(instance)))
    return ('?' + '&'.join(parts)) if parts else ''


# ------------------------------------------------------------------------------------------------
# Rows
# ------------------------------------------------------------------------------------------------

def _access_fields(parameters: Dict[str, Any]) -> Dict[str, Any]:
    """A row's `owner`, `team` (`None` for Everyone), `visibility` and `locks`."""
    from meerschaum.api.dash import access
    try:
        fields = access.access_fields(parameters)
    except Exception:
        fields = {'owner': None, 'team': None, 'visibility': 'team', 'edit': 'team'}
    try:
        locks = access.pipe_locks(parameters)
    except Exception:
        locks = []
    return {
        'owner': fields.get('owner'),
        'team': fields.get('team'),
        'visibility': fields.get('visibility') or 'team',
        'locks': locks,
    }


def _row(
    instance_keys: str,
    ck: str,
    mk: str,
    lk: Optional[str],
    tags: List[str],
    target: str,
    parameters: Dict[str, Any],
) -> Dict[str, Any]:
    from meerschaum.api.dash import pipe_refs
    from meerschaum.api.dash.access import EVERYONE
    access_fields = _access_fields(parameters)
    return {
        'ref': pipe_refs.pipe_ref(instance_keys, ck, mk, lk),
        'ck': ck,
        'mk': mk,
        'lk': lk,
        'instance': instance_keys,
        'tags': tags,
        'target': target,
        'label': pipe_label(ck, mk, lk),
        'href': pipe_path(ck, mk, lk, instance_keys),
        **access_fields,
        'search': ' '.join(
            [ck, mk, str(lk or ''), target, str(access_fields['team'] or EVERYONE)] + tags
        ).lower(),
        'order': (ck.lower(), mk.lower(), str(lk or '').lower(), instance_keys),
    }


def _row_from_pipe(pipe: mrsm.Pipe) -> Dict[str, Any]:
    try:
        tags = [str(tag) for tag in (pipe.tags or [])]
    except Exception:
        tags = []
    try:
        target = str(pipe.target)
    except Exception:
        target = ''
    try:
        parameters = dict(pipe.parameters or {})
    except Exception:
        parameters = {}
    lk = pipe.location_key
    return _row(
        str(pipe.instance_keys), str(pipe.connector_keys), str(pipe.metric_key),
        (None if lk is None else str(lk)), tags, target, parameters,
    )


#: The parameters a row shows, and what says that they are written somewhere else.
_TARGET_KEYS: Tuple[str, ...] = ('target', 'target_name', 'target_table', 'target_table_name')
_REFERENCE_KEYS: Tuple[str, ...] = ('reference', 'references')


def _row_from_registration(
    instance: Any,
    ck: str,
    mk: str,
    lk: Optional[str],
    parameters: Dict[str, Any], viewer: Any,
) -> Dict[str, Any]:
    """
    A row from the keys and parameters just read. Building a `Pipe` to resolve them takes about a
    millisecond, so that is left to the pipes whose tags or target refer to another place.
    """
    tags = parameters.get('tags', None) or []
    target = next((parameters[key] for key in _TARGET_KEYS if parameters.get(key)), None)
    written = f"{tags}{target or ''}"
    if (
        not isinstance(tags, (list, tuple))
        or 'MRSM{' in written
        or '{{' in written
        or any(key in parameters for key in _REFERENCE_KEYS)
    ):
        return _row_from_pipe(editors.shown(viewer, mrsm.Pipe(ck, mk, lk, instance=instance, parameters=parameters)))
    return _row(
        str(instance), ck, mk, lk, [str(tag) for tag in tags],
        str(target or '_'.join([ck.replace(':', '_'), mk] + ([lk] if lk is not None else []))),
        parameters,
    )


def _read_listing(instance: Any, viewer: Any, internal: bool) -> List[Dict[str, Any]]:
    from meerschaum.api.dash import access
    from meerschaum.api.dash.connector_listing import reserved_for_viewer
    my_reservation = reserved_for_viewer(instance, viewer)
    filters = {'connector_keys': ['mrsm']} if internal else {}
    rows = []
    for ck, mk, lk, parameters in access.visible_registrations(viewer, instance, **filters):
        if (ck == 'mrsm') != internal:
            continue
        row = _row_from_registration(instance, ck, mk, lk, parameters, viewer)
        row['my_reserved_team'] = bool(my_reservation and not row['team'])
        row['parameters'] = parameters
        rows.append(row)
    rows.sort(key=lambda row: row['order'])
    return rows


def listing(
    instance: Any,
    viewer: Any = None,
    max_age: float = 0.0,
    internal: bool = False,
) -> List[Dict[str, Any]]:
    """
    Every pipe of `instance` that `viewer` may see, as the table's rows in the order of their
    keys: one bulk read (keys with their parameters, whose `access` says who may see each pipe),
    reused for `max_age` seconds. `internal` lists the internal `mrsm` pipes (saved Pipelines'
    registry) instead. Treat the rows as read-only.
    """
    from meerschaum.api.dash import access
    viewer = viewer if viewer is not None else access.current_viewer()
    ### Everything the rows depend on: a viewer with other rights never gets these rows.
    key = (
        str(instance), bool(internal), viewer.username, viewer.acting_team, viewer.signed_in,
        viewer.is_admin, viewer.no_auth, frozenset(viewer.permissions),
        frozenset(viewer.teams.items()), repr(viewer.grants),
    )
    with pipes_cache._listings_lock:
        entry = pipes_cache._listings.setdefault(key, {'lock': threading.Lock(), 'at': None, 'rows': []})
        pipes_cache._listings.move_to_end(key)
        while len(pipes_cache._listings) > MAX_LISTINGS:
            pipes_cache._listings.popitem(last=False)
    ### The callbacks of one page load share one read.
    with entry['lock']:
        if entry['at'] is None or time.monotonic() - entry['at'] > max_age:
            entry['rows'] = _read_listing(instance, viewer, internal)
            entry['at'] = time.monotonic()
        return entry['rows']


def list_rows(
    instance: Any,
    connector_keys: Optional[List[str]] = None,
    metric_keys: Optional[List[str]] = None,
    location_keys: Optional[List[str]] = None,
    tags: Optional[List[str]] = None,
    viewer: Any = None,
    max_age: float = 0.0,
) -> List[Dict[str, Any]]:
    """
    The rows of `listing()` matching the keys and tags. The internal `mrsm` pipes are left out
    unless `mrsm` is asked for.
    """
    from meerschaum.api.dash.pipe_jobs import _tags_match, _values_match
    connector_keys = [str(ck) for ck in (connector_keys or [])]
    rows: List[Dict[str, Any]] = []
    if connector_keys != ['mrsm']:
        rows = listing(instance, viewer=viewer, max_age=max_age)
    if 'mrsm' in connector_keys:
        rows = rows + listing(instance, viewer=viewer, max_age=max_age, internal=True)
    if not (connector_keys or metric_keys or location_keys or tags):
        return list(rows)
    return [
        row for row in rows
        if _values_match(row['ck'], connector_keys)
        and _values_match(row['mk'], metric_keys)
        and _values_match(row['lk'], location_keys)
        and _tags_match(row['tags'], tags)
    ]


def store_rows(rows_store: Any, viewer: Any = None) -> Tuple[Any, List[Dict[str, Any]]]:
    """
    `(instance, rows)` of the table a page shows: `pipes-rows-store` names the instance and the
    key filters, and the rows are the ones `viewer` may see (never the browser's word).
    """
    from meerschaum.api.dash.instances import get_instance
    if not isinstance(rows_store, dict) or not rows_store.get('rows_key'):
        return None, []
    instance = get_instance(rows_store.get('instance'), strict=True)
    filters = rows_store.get('filters') or {}
    return instance, list_rows(
        instance, viewer=viewer, max_age=LISTING_TTL_SECONDS,
        **{key: [str(value) for value in (filters.get(key) or [])] for key in KEY_FILTERS},
    )


def filter_options(instance: Any, viewer: Any = None, max_age: float = 0.0) -> Dict[str, List[str]]:
    """
    The options of the key and tag filters: the keys and tags of every registered pipe `viewer`
    may see (another team's pipe never names its keys here).
    """
    rows = listing(instance, viewer=viewer, max_age=max_age)
    options = (
        {row['ck'] for row in rows},
        {row['mk'] for row in rows},
        {str(row['lk']) for row in rows},
        {tag for row in rows for tag in row['tags']},
    )
    return {key: sorted(values, key=str.lower) for key, values in zip(KEY_FILTERS, options)}


# ------------------------------------------------------------------------------------------------
# Search, filter, sort and page
# ------------------------------------------------------------------------------------------------

def status_kind(stats: Optional[Dict[str, Any]]) -> Optional[str]:
    """
    `failing`, `ok`, `never` (no sync recorded and no data) or `unknown` (data but no recorded
    sync); `None` until the statistics that tell the last two apart load.
    """
    if not stats:
        return None
    status = stats.get('status', None)
    if status:
        if status.get('success') is False or int(status.get('consecutive_failures') or 0) > 0:
            return 'failing'
        return 'ok'
    if 'rows' not in stats:
        return None
    if not stats.get('rows') and stats.get('sync_time') is None and not stats.get('error'):
        return 'never'
    return 'unknown'


#: Pipes without a recorded sync rank the same, so sorting by status reads no pipe.
_STATUS_RANK = {'failing': 0, 'ok': 2}


def search_rows(rows: List[Dict[str, Any]], search: Optional[str]) -> List[Dict[str, Any]]:
    """The rows whose keys, target or tags contain every word of `search` (case-insensitive)."""
    words = [word for word in str(search or '').lower().split() if word]
    if not words:
        return list(rows)
    return [row for row in rows if all(word in row['search'] for word in words)]


def filter_status(
    rows: List[Dict[str, Any]],
    stats: Dict[str, Dict[str, Any]],
    status: Optional[str],
) -> List[Dict[str, Any]]:
    """The rows whose status is `status` (all rows without a status filter or with `any`)."""
    if not status or status == 'any':
        return list(rows)
    return [row for row in rows if status_kind(stats.get(row['ref'])) == status]


def viewer_summary(viewer: Any) -> Dict[str, Any]:
    """What the owner filter needs to know about the viewer: `{username, teams}`."""
    return {
        'username': getattr(viewer, 'username', None),
        'teams': list(getattr(viewer, 'own_teams', []) or []),
    }


def filter_scope(
    rows: List[Dict[str, Any]],
    scope: Optional[str],
    me: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """
    The owner filter: `mine` (the viewer owns the pipe), `teams` (the pipe is one of the viewer's
    teams, including Everyone on their reserved instances), else every row.
    """
    if not scope or scope == 'all':
        return list(rows)
    me = me or {}
    if scope == 'mine':
        username = me.get('username', None)
        return [row for row in rows if username and row.get('owner') == username]
    if scope == 'teams':
        teams = set(me.get('teams', None) or [])
        if not teams:
            return [row for row in rows if not row.get('team')]
        return [row for row in rows if row.get('team') in teams or row.get('my_reserved_team')]
    return list(rows)


def sort_rows(
    rows: List[Dict[str, Any]],
    stats: Dict[str, Dict[str, Any]],
    column: str = 'pipe',
    ascending: bool = True,
) -> List[Dict[str, Any]]:
    """
    Sort by a column. Rows whose statistics have not loaded (or have no value) go last in either
    direction; ties keep the keys' order.
    """
    ordered = sorted(rows, key=lambda row: row['order'])
    if column == 'pipe':
        return ordered if ascending else list(reversed(ordered))
    if column == 'team':
        ### Everyone's pipes (no team) sort first going up, last going down.
        return sorted(ordered, key=lambda row: str(row.get('team') or '').lower(), reverse=not ascending)

    def value(row):
        entry = stats.get(row['ref'])
        if not entry:
            return None
        if column == 'rows':
            return entry.get('rows')
        if column == 'sync_time':
            return entry.get('sync_time_sort')
        if column == 'status':
            return _STATUS_RANK.get(status_kind(entry), 1)
        return None

    known = [row for row in ordered if value(row) is not None]
    unknown = [row for row in ordered if value(row) is None]
    known.sort(key=value, reverse=not ascending)
    return known + unknown


def visible_rows(
    rows: List[Dict[str, Any]],
    stats: Dict[str, Dict[str, Any]],
    search: Optional[str] = None,
    status: Optional[str] = None,
    column: str = 'pipe',
    ascending: bool = True,
    page: int = 1,
    page_size: int = PAGE_SIZE,
    scope: Optional[str] = None,
    me: Optional[Dict[str, Any]] = None,
) -> Tuple[List[Dict[str, Any]], int, int, int]:
    """
    Search, filter, sort and page the rows: `(page_rows, page, num_pages, num_matching)`.
    """
    matching = filter_status(filter_scope(search_rows(rows, search), scope, me), stats, status)
    ordered = sort_rows(matching, stats, column, ascending)
    num_pages = max(1, -(-len(ordered) // page_size))
    page = min(max(1, int(page or 1)), num_pages)
    start = (page - 1) * page_size
    return ordered[start:start + page_size], page, num_pages, len(ordered)


def rows_needing_stats(
    rows: List[Dict[str, Any]],
    stats: Dict[str, Dict[str, Any]],
    search: Optional[str] = None,
    status: Optional[str] = None,
    column: str = 'pipe',
    ascending: bool = True,
    page: int = 1,
    scope: Optional[str] = None,
    me: Optional[Dict[str, Any]] = None,
) -> Tuple[List[Dict[str, Any]], int]:
    """
    `(rows, candidates)`: the rows whose statistics are needed now, out of how many the order or
    the filter depends on. Those are every searched row when sorting by a slow column, the ones
    without a recorded sync for Never synced (at most `MAX_STATS_ROWS`), and `0` otherwise: then
    the page on screen is read, again if its statistics are old.
    """
    def unread(row):
        return 'rows' not in (stats.get(row['ref']) or {})

    if column in SLOW_COLUMNS or status == 'never':
        candidates = filter_scope(search_rows(rows, search), scope, me)
        if status == 'never':
            candidates = [row for row in candidates if not (stats.get(row['ref']) or {}).get('status')]
        candidates = candidates[:MAX_STATS_ROWS]
        needed = [row for row in candidates if unread(row)]
        if needed:
            return needed, len(candidates)
    page_rows, _, _, _ = visible_rows(
        rows, stats, search, status, column, ascending, page, scope=scope, me=me,
    )
    return [row for row in page_rows if unread(row) or stats[row['ref']].get('stale')], 0


# ------------------------------------------------------------------------------------------------
# Rendering
# ------------------------------------------------------------------------------------------------

def humanize_count(value: int) -> str:
    """`1234` -> `1.2K`, `3_400_000` -> `3.4M`."""
    value = int(value)
    for threshold, suffix in ((1_000_000_000_000, 'T'), (1_000_000_000, 'B'), (1_000_000, 'M'), (1_000, 'K')):
        if abs(value) >= threshold:
            scaled = value / threshold
            text = f"{scaled:.1f}" if abs(scaled) < 100 else f"{scaled:.0f}"
            if '.' in text:
                text = text.rstrip('0').rstrip('.')
            return text + suffix
    return str(value)


def rows_text(stats: Optional[Dict[str, Any]]) -> str:
    """The Rows cell: `12,345`, or `~1.2M` for an estimate."""
    if not stats or 'rows' not in stats:
        return '…'
    rows = stats.get('rows', None)
    if rows is None:
        return '—'
    if stats.get('estimated'):
        return '~' + humanize_count(rows)
    return f"{int(rows):,}"


def parse_timestamp(text: Optional[str]) -> Optional[datetime]:
    if not text:
        return None
    try:
        return datetime.fromisoformat(str(text).replace('Z', '+00:00'))
    except ValueError:
        return None


def sync_time_text(stats: Optional[Dict[str, Any]]) -> str:
    """The full sync time, in UTC for timestamp axes and raw for other integer axes."""
    if not stats or 'rows' not in stats and 'sync_time' not in stats:
        return '…'
    value = stats.get('sync_time', None)
    if value is None:
        return '—'
    parsed = parse_timestamp(value)
    if parsed is None:
        return str(value)
    return parsed.strftime('%Y-%m-%d %H:%M') + (' UTC' if parsed.tzinfo is not None else '')


def time_ago(text: Optional[str], now: Optional[datetime] = None) -> str:
    """`just now`, `5 min ago`, `3 h ago`, `2 days ago`, `4 months ago` or `in 2 days` (from ISO-8601)."""
    parsed = parse_timestamp(text)
    if parsed is None:
        return ''
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    now = now or datetime.now(timezone.utc)
    seconds = (now - parsed).total_seconds()
    elapsed = abs(seconds)
    if elapsed < 60:
        return 'just now'
    days = int(elapsed // 86400)
    if elapsed < 3600:
        amount = f"{int(elapsed // 60)} min"
    elif days < 1:
        amount = f"{int(elapsed // 3600)} h"
    else:
        count, unit = (days, 'day') if days < 61 else (days // 30, 'month') if days < 730 else (days // 365, 'year')
        amount = f"{count} {unit}{'s' if count != 1 else ''}"
    return f"{amount} ago" if seconds > 0 else f"in {amount}"


def sync_time_cell(stats: Optional[Dict[str, Any]]) -> Tuple[str, str]:
    """`(text, title)` of the Newest row cell: how long ago, and the full time."""
    full = sync_time_text(stats)
    ago = time_ago((stats or {}).get('sync_time'))
    if not ago:
        return full, ''
    raw = stats.get('sync_time_raw')
    return ui.sentence(ago), (f"{full} ({raw})" if raw else full)


def status_cell(stats: Optional[Dict[str, Any]]) -> Tuple[str, str, str]:
    """`(text, title, kind)` of the Status cell."""
    kind = status_kind(stats)
    if kind is None:
        return '…', '', 'loading'
    status = (stats or {}).get('status') or {}
    message = str(status.get('message') or '').strip()
    if kind == 'failing':
        failures = int(status.get('consecutive_failures') or 1)
        text = 'Failed' if failures <= 1 else f"Failed {failures} times"
        when = time_ago(status.get('last_failure') or status.get('last_attempt'))
        title = ' · '.join(part for part in (when, message) if part)
        return text, title, kind
    if kind == 'ok':
        when = time_ago(status.get('last_success') or status.get('last_attempt'))
        return (f"Synced {when}" if when else 'Synced'), message, kind
    if kind == 'never':
        return 'Never synced', '', kind
    error = str((stats or {}).get('error') or '')
    return '—', (error or 'No sync recorded yet.'), kind


def job_badges(jobs: List[Dict[str, Any]]) -> List[Any]:
    """A link per job that syncs the pipe, with its state (its schedule and command in the title)."""
    return [
        dcc.Link(
            job['name'], href=job_href(job), title=job_title(job),
            className=f"mrsm-status mrsm-status-{ui.state_kind(job.get('status'))} pipes-job",
        )
        for job in unique_jobs(jobs)
    ]


def job_href(job: Dict[str, Any]) -> str:
    return '/dash/jobs/' + quote(str(job['name']), safe='')


def job_title(job: Dict[str, Any]) -> str:
    return ' · '.join(part for part in (
        job.get('schedule', ''),
        (f"Pipeline('{job['via']}')" if job.get('via') else ''),
        job.get('command', ''),
        job.get('status', ''),
    ) if part)


def unique_jobs(jobs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    seen, out = set(), []
    for job in jobs or []:
        if job['name'] in seen:
            continue
        seen.add(job['name'])
        out.append(job)
    return out


def locks_title(locks: List[str]) -> str:
    """`Locked: sync, drop` (the lock column's and the pipe page's lock icon's title)."""
    return 'Locked: ' + ', '.join(locks) if locks else ''


def summary_text(num_matching: int, total: int, page: int, num_pages: int, page_size: int = PAGE_SIZE) -> str:
    """`12 pipes`, `12 of 40 pipes`, or `101–200 of 312 pipes`."""
    noun = 'pipe' if total == 1 else 'pipes'
    if num_pages > 1:
        start = (page - 1) * page_size + 1
        end = min(page * page_size, num_matching)
        return f"{start:,}–{end:,} of {num_matching:,} {noun}"
    if num_matching != total:
        return f"{num_matching:,} of {total:,} {noun}"
    return f"{total:,} {noun}"
