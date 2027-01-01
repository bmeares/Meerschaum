"""Permission-filtered sync measurements and the Performance page's presentation helpers."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode, parse_qs, urlparse, quote
import math

from meerschaum.utils.typing import Any, Dict, List, Optional

WINDOWS = (('1h', 'Last hour'), ('24h', 'Last 24 hours'), ('7d', 'Last 7 days'),
           ('30d', 'Last 30 days'), ('all', 'All history'))
WINDOW_HOURS = {'1h': 1, '24h': 24, '7d': 168, '30d': 720, 'all': None}
METRICS_LIMIT = 1000
METRICS_BUCKETS = 48
HISTORY_PAGE_SIZE = 10

#: The charts leave out the empty part of a window when its syncs take less than this share of it,
#: reading that shorter time again (its buckets are shorter too) at most `MAX_CHART_READS` times and
#: down to `MIN_CHART_SPAN`.
SPARSE_SHARE = 0.5
MAX_CHART_READS = 3
MIN_CHART_SPAN = timedelta(minutes=10)


def selection(href: Optional[str]) -> Dict[str, Any]:
    """The same selection for an initial page and a query-only drilldown / Back navigation."""
    query = parse_qs(urlparse(href or '').query)
    window = (query.get('window') or ['24h'])[0]
    return {
        'instance': (query.get('instance') or [None])[0],
        'window': window if window in WINDOW_HOURS else '24h',
        'pipe': (query.get('pipe') or [None])[0],
        'pipeline': (query.get('pipeline') or [None])[0],
    }


def filter_options(options=None, value=None, kind='Pipe'):
    """Keep a chosen value while loading or refusing it, without retaining fetched labels."""
    choices = list(options or [])
    if isinstance(value, str) and value and not any(item.get('value') == value for item in choices):
        choices.append({'label': f'Selected {kind}', 'value': value})
    return choices


def _utc(value: Any) -> datetime:
    moment = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


def chart_span(data: Dict[str, Any], window: Optional[tuple] = None) -> Optional[tuple]:
    """
    The `(begin, end)` that holds the syncs of `data`, when they leave most of its time empty.
    `window` is the one asked for, which the span stays inside (by default the time of `data`).
    """
    if not data.get('begin') or not data.get('end'):
        return None
    begin, end = _utc(data['begin']), _utc(data['end'])
    starts = [_utc(item['ts']) for item in data.get('series') or [] if item.get('syncs') and item.get('ts')]
    if not starts or end - begin <= MIN_CHART_SPAN:
        return None
    width = (end - begin) / (data.get('buckets') or METRICS_BUCKETS)
    first, last = max(begin, min(starts)), min(end, max(starts) + width)
    if last - first >= (end - begin) * SPARSE_SHARE:
        return None
    ### A few syncs stay in the middle of the shortest span, not at its edge.
    begin, end = window or (begin, end)
    spare = max(MIN_CHART_SPAN - (last - first), timedelta(0))
    first = max(begin, min(first, min(end, last + spare / 2) - MIN_CHART_SPAN))
    return first, min(end, max(last, first + MIN_CHART_SPAN))


def fit_charts(data: Dict[str, Any], read: Any) -> Dict[str, Any]:
    """`data` with the series (and its `begin` and `end`) of `chart_span()`, from `read(begin, end)`."""
    window = (_utc(data['begin']), _utc(data['end'])) if data.get('begin') and data.get('end') else None
    for _ in range(MAX_CHART_READS):
        span = chart_span(data, window)
        if span is None:
            break
        fitted = read(*span)
        if not any(item.get('syncs') for item in fitted.get('series') or []):
            break
        data = {**data, **{key: fitted.get(key) for key in ('series', 'begin', 'end', 'buckets')}}
    return data


def metrics(instance_keys: Optional[str], session: Any, window='24h', pipe=None, pipeline=None,
            with_options=True, buckets=1):
    """
    Build trusted visibility ceilings on the host, before native aggregation. Without the options
    (the Overview) only the totals and `buckets` of them are read.
    """
    import meerschaum as mrsm
    from meerschaum.api.dash import access, instances, pipe_refs
    from meerschaum.api.dash.connector_listing import (
        connector_source_allows,
        connector_team_allows,
    )
    who = access.resolve_viewer(session, fresh=True)
    if not who.can_read_pipes:
        raise PermissionError('Performance is not available to your account.')
    instance = instances.get_instance(instance_keys, strict=True)
    if not connector_team_allows(str(instance), who):
        raise PermissionError('This instance is not available to your account.')
    if window not in WINDOW_HOURS:
        raise ValueError('Choose a valid time window.')
    allowed_sources = {}
    def source_allowed(keys):
        if keys not in allowed_sources:
            allowed_sources[keys] = connector_source_allows(keys, who)
        return allowed_sources[keys]
    if with_options or not (who.no_auth or who.is_admin):
        available_refs = {pipe_refs.pipe_ref(str(instance), ck, mk, lk)
                          for ck, mk, lk, _ in access.visible_registrations(who, instance)
                          if ck != 'mrsm' and source_allowed(ck)}
        available_names = set(access.visible_pipelines(instance, viewer=who, include_members=False))
    else:
        available_refs, available_names = set(), set()
    if who.no_auth or who.is_admin:
        refs, names = None, None
    else:
        # Read metadata now: a permission or visibility change must affect the next refresh.
        refs, names = available_refs, available_names
    if ((pipe and refs is not None and pipe not in refs)
        or (pipeline and names is not None and pipeline not in names)):
        raise PermissionError('This selection is not available to your account.')
    end = datetime.now(timezone.utc)
    hours = WINDOW_HOURS[window] or (24 * mrsm._core.metrics_max_query_days())
    def read(begin, end, summary_only=True):
        return mrsm.get_engine_metrics(
            instance=instance, begin=begin, end=end,
            pipe_ref=pipe or None, pipeline=pipeline or None, limit=METRICS_LIMIT,
            buckets=METRICS_BUCKETS if with_options else buckets,
            summary_only=summary_only,
            visible_refs=(sorted(refs) if refs is not None else None),
            visible_pipelines=(sorted(names) if names is not None else None),
        )
    result = read(end - timedelta(hours=hours), end, summary_only=not with_options)
    if with_options:
        result = fit_charts(result, read)
    return {**result, '_instance': str(instance), '_pipe_filter': pipe, '_pipeline_filter': pipeline,
            # Host-only: the same fresh ceiling for the Engine section (`engine_health()`).
            '_visible_refs': (sorted(refs) if refs is not None else None), '_viewer': who,
            '_pipeline_names': sorted(available_names),
            '_pipe_options': ([{'label': pipe_refs.ref_label(ref), 'value': ref}
                               for ref in sorted(available_refs)] if with_options else []),
            '_pipeline_options': ([{'label': name, 'value': name}
                                   for name in sorted(available_names)] if with_options else [])}


def number(value: Any, digits=0) -> str:
    try:
        if isinstance(value, int) and not digits:
            return f'{value:,}'
        numeric = float(value)
        return f'{numeric:,.{digits}f}' if math.isfinite(numeric) else 'n/a'
    except (TypeError, ValueError, OverflowError):
        return 'n/a'


def duration(value: Any) -> str:
    try:
        seconds = float(value)
    except (TypeError, ValueError, OverflowError):
        return 'n/a'
    if not math.isfinite(seconds) or seconds < 0:
        return 'n/a'
    if seconds < 1:
        return f'{seconds * 1000:,.0f} ms'
    if seconds < 60:
        return f'{seconds:,.2f} s'
    return f'{seconds / 60:,.1f} min'


def timestamp(value: Any) -> str:
    if not value:
        return 'n/a'
    try:
        value = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
    except ValueError:
        return 'n/a'


def pipe_keys(reference) -> Optional[tuple]:
    """`(connector_keys, metric_key, location_key)` of a `pipe_ref`, or `None` (hidden or no Pipe)."""
    from meerschaum.api.dash.pipe_refs import is_hidden_ref, split_ref
    reference = str(reference or '')
    if is_hidden_ref(reference) or reference.count('|') < 3:
        return None
    return split_ref(reference)[1:]


def pipe_label(reference) -> str:
    """
    A Pipe as Python writes it, `Pipe('plugin:noaa', 'weather')` (the page is one instance's, so
    no `instance=`): the text the breakdown searches and sorts.
    """
    keys = pipe_keys(reference)
    if keys is None:
        from meerschaum.api.dash.pipe_refs import ref_label
        return ref_label(str(reference)) if reference else 'Unknown Pipe'
    return 'Pipe(' + ', '.join(repr(str(key)) for key in keys if key is not None) + ')'


def pipe_repr_parts(reference) -> Optional[List[List[str]]]:
    """
    `pipe_label()` as `[text, kind]` pieces for `assets/performance.js`, which colors them with the
    Pipes page's `mrsm-repr-*` classes (`pipes_table.pipe_title`).
    """
    keys = pipe_keys(reference)
    if keys is None:
        return None
    connector, metric, location = keys
    parts = [['Pipe(', 'type'], [repr(str(connector)), 'connector'],
             [', ', 'punctuation'], [repr(str(metric)), 'metric']]
    if location is not None:
        parts += [[', ', 'punctuation'], [repr(str(location)), 'location']]
    return parts + [[')', 'type']]


def pipe_title(reference) -> Any:
    """`pipe_label()` colored like the Pipes page (`pipes_table.pipe_title`)."""
    from dash import html
    keys = pipe_keys(reference)
    if keys is None:
        return html.Span(pipe_label(reference))
    from meerschaum.api.dash.pipes_table import pipe_title as colored
    return colored(*keys)


def _stats(stats: List[tuple], **kwargs) -> Any:
    """`[(label, value)]` side by side in one panel."""
    from dash import html
    return html.Dl([
        html.Div([html.Dt(label), html.Dd(value)], className='performance-stat') for label, value in stats
    ], className='mrsm-panel performance-stats', **kwargs)


def build_summary(summary: Dict[str, Any], complete=True):
    success = summary.get('success_rate')
    return _stats([
        ('Syncs' if complete else 'Sampled syncs', number(summary.get('syncs', 0))),
        ('Succeeded', (number(float(success) * 100, 1) + '%') if success is not None else 'n/a'),
        ('Failed', number(summary.get('failed', 0))),
        ('Average duration', duration(summary.get('avg_duration_seconds'))),
        ('Rows affected', number(summary.get('rows', 0))),
        ('Rows per second of sync', number(summary.get('rows_per_second'), 1)),
    ])


#: The charts: `(key, title)`. Each graph's id is `{'type': 'performance-graph', 'chart': key}`,
#: inside a section `performance-<key>`.
CHARTS = (('avg_duration_seconds', 'Average sync duration (seconds)'),
          ('rows_per_second', 'Rows affected per second of sync'), ('results', 'Syncs'))
#: A graph before its figure: `mrsmPerformance.live` draws it in the theme's colors.
_BLANK = {'data': [], 'layout': {'paper_bgcolor': 'transparent', 'plot_bgcolor': 'transparent',
                                 'xaxis': {'visible': False}, 'yaxis': {'visible': False}}}


def _layout(span: Optional[List[Any]], revision: Any, counts: Optional[int] = None) -> Dict[str, Any]:
    """The layout of every chart; its colors come from `mrsmTheme.figure()`. `counts`: whole numbers."""
    yaxis: Dict[str, Any] = {'rangemode': 'tozero', 'nticks': 6, 'hoverformat': ',.3~f'}
    if counts is not None:
        yaxis.update({'tickformat': ',d', 'nticks': 5, **({'dtick': 1} if counts <= 8 else {})})
    return {
        'height': 250, 'margin': {'l': 44, 'r': 12, 't': 26, 'b': 44}, 'barmode': 'stack',
        'xaxis': {'type': 'date', 'title': {'text': 'UTC'}, 'hoverformat': '%b %-d, %H:%M UTC',
                  **({'range': span} if span else {})},
        'yaxis': yaxis,
        'legend': {'orientation': 'h', 'y': 1.16, 'traceorder': 'normal'}, 'hovermode': 'x unified',
        'uirevision': revision,
    }


def _bars(x: List[Any], items: List[Dict[str, Any]], width: Optional[float], traces: tuple) -> List[Dict[str, Any]]:
    """`[(key, name, color token)]` as stacked bars `width` seconds wide: one point is still a bar."""
    return [{
        'type': 'bar', 'x': x, 'y': [item.get(key) for item in items], 'name': name,
        'marker': {'color': 'token:' + color},
        **({'width': width * 1000 * 0.85} if width else {}),
    } for key, name, color in traces]


def _middle(start: Any, width: float) -> str:
    """The middle of the bucket that begins at `start`."""
    return (datetime.fromisoformat(str(start).replace('Z', '+00:00')) + timedelta(seconds=width / 2)).isoformat()


def chart_figures(data: Dict[str, Any], revision=None) -> Dict[str, Any]:
    """
    The charts' figures by key, as plain values (building a `plotly` object validates each one,
    which took longer than the reads). A refresh sets them on the mounted graphs.
    """
    series = data.get('series') or []
    x, width, span = [item.get('ts') for item in series], None, None
    if data.get('begin') and data.get('end'):
        start, end = (datetime.fromisoformat(str(data[key]).replace('Z', '+00:00')) for key in ('begin', 'end'))
        width = (end - start).total_seconds() / (data.get('buckets') or METRICS_BUCKETS)
        x, span = [_middle(value, width) for value in x], [data['begin'], data['end']]
    counts = max((item.get('syncs', 0) for item in series), default=0)
    return {
        'avg_duration_seconds': {
            'data': _bars(x, series, width, (('avg_duration_seconds', 'Seconds', 'chart-1'),)),
            'layout': _layout(span, revision),
        },
        'rows_per_second': {
            'data': _bars(x, series, width, (('rows_per_second', 'Rows per second', 'chart-6'),)),
            'layout': _layout(span, revision),
        },
        'results': {
            'data': _bars(x, series, width, (('succeeded', 'Succeeded', 'ok'), ('failed', 'Failed', 'bad'))),
            'layout': _layout(span, revision, counts),
        },
    }


def build_charts(charts: tuple):
    """The mounted graphs of `CHARTS` or `ENGINE_CHARTS`; their figures come in `performance-live-data`."""
    from dash import html, dcc
    return html.Div([
        html.Section([html.H3(title), html.Div(dcc.Graph(
            id={'type': 'performance-graph', 'chart': key}, figure=_BLANK, responsive=True,
            style={'height': '100%'}, config={'displayModeBar': False, 'scrollZoom': False}),
            className='performance-chart-plot')],
            id='performance-' + key, className='mrsm-panel performance-chart')
        for key, title in charts
    ], className='performance-charts')


def live(part: str, children: Any = None):
    """
    A part of the page a refresh replaces in place (`callbacks/performance.py`): the stats, the
    recent syncs and the Engine's tables. Everything around it stays mounted, so the page
    keeps its height, its scroll position, the open tab and the breakdowns' search, rank and page.
    """
    from dash import html
    return html.Div(children, id={'type': 'performance-live', 'part': part}, className='performance-live')


#: The columns that hold numbers, aligned right.
_NUMBERS = frozenset({
    'Duration', 'Rows affected', 'Failures in a row', 'Pending ranges', 'Attempts', 'Pipes', 'Waited',
    'Behind parents',
})


def _cell(label: str, children: Any, **kwargs: Any) -> Any:
    """A cell under the header `label` (which it shows itself on a phone)."""
    from dash import html
    names = [kwargs.pop('className', None), 'mrsm-num' if label in _NUMBERS else None]
    return html.Td(children, className=' '.join(name for name in names if name) or None,
                   **{'data-label': label}, **kwargs)


def _table(headers, rows):
    from dash import html
    from meerschaum.api.dash import ui
    return ui.table([
        html.Th(header, scope='col', className='mrsm-num' if header in _NUMBERS else None) for header in headers
    ], rows, className='performance-table')


def _scope(data: Dict[str, Any], instance: str, window: str) -> str:
    return f"{instance}|{window}|{data.get('_pipe_filter')}|{data.get('_pipeline_filter')}"


#: The breakdowns: `(field, plural, filter key, kind)`.
GROUPS = (('pipes', 'Pipes', 'pipe', 'Pipe'), ('pipelines', 'Pipelines', 'pipeline', 'Pipeline'))


def group_stores(data: Dict[str, Any], instance: str, window: str) -> Dict[str, Dict[str, Any]]:
    """
    The breakdowns' rows by field (`pipes`, `pipelines`), for the `performance-group-data` stores
    that `assets/performance.js` searches, ranks and pages in the browser.
    """
    stores = {}
    scope = _scope(data, instance, window)
    filters = {key: chosen for key, chosen in (
        ('pipe', data.get('_pipe_filter')), ('pipeline', data.get('_pipeline_filter'))
    ) if chosen}
    for field, title, filter_key, kind in GROUPS:
        groups = data.get(field) or []
        if not groups:
            continue
        rows = []
        for group in groups:
            value = group.get('pipe_ref') if field == 'pipes' else group.get('name')
            if not isinstance(value, str) or not value:
                continue
            label = pipe_label(value) if field == 'pipes' else value
            summary = group.get('summary') or {}
            link = '/dash/performance?' + urlencode({'instance': instance, 'window': window, **filters, filter_key: value})
            rows.append({'label': label, 'key': value, 'href': link,
                         'repr': pipe_repr_parts(value) if field == 'pipes' else None,
                         'running': group.get('running', 0),
                         'sort': summary,
                         'cells': [number(summary.get('syncs', 0)), number(summary.get('failed', 0)),
                                   duration(summary.get('avg_duration_seconds')),
                                   duration(summary.get('duration_seconds')),
                                   number(summary.get('rows', 0)), number(summary.get('rows_per_second'), 1)]})
        runs = 'Recent runs' if data.get('pipelines_truncated') else 'Runs'
        headers = [kind, 'Syncs' if field == 'pipes' else runs, 'Failed', 'Average duration',
                   'Total time', 'Rows affected', 'Rows per second']
        stores[field] = {'rows': rows, 'headers': headers, 'kind': kind, 'plural': title, 'scope': scope}
    return stores


def build_groups(data: Dict[str, Any], instance: str, window: str):
    from dash import html, dcc
    import dash_bootstrap_components as dbc
    from meerschaum.api.dash import ui
    sections = []
    stores = group_stores(data, instance, window)
    for field, title, _, kind in GROUPS:
        if field not in stores:
            continue
        def identity(part):
            return {'type': 'performance-group-' + part, 'group': field}
        scope = stores[field]['scope']
        sections.append(html.Div([
            dcc.Store(id=identity('data'), data=stores[field]),
            ui.filters(
                html.Label([html.Span('Find a ' + kind, className='visually-hidden'),
                    dbc.Input(id=identity('search'), type='search', placeholder='Find a ' + kind,
                              persistence=scope, persistence_type='memory')], className='mrsm-search'),
                html.Label([html.Span('Rank ' + title, className='visually-hidden'),
                    dbc.Select(id=identity('sort'), value='duration_seconds', persistence=scope, persistence_type='memory', options=[
                    {'label': label, 'value': key} for key, label in (
                        ('duration_seconds', 'Most total time'), ('failed', 'Most failures'),
                        ('avg_duration_seconds', 'Slowest syncs'), ('syncs', 'Most syncs' if field == 'pipes' else 'Most runs'),
                        ('rows', 'Most rows affected'), ('name', 'Name'))])]),
                className='performance-group-tools'),
            html.P(id=identity('range'), className='performance-range', **{'aria-live': 'polite'}),
            html.Div(id=identity('body'), className='mrsm-table-frame performance-group-table-wrap'),
            dbc.Pagination(id=identity('page'), active_page=1, max_value=1,
                           first_last=True, previous_next=True, fully_expanded=False, size='sm'),
        ], id='performance-' + field))
    return sections


def history_window(data: Dict[str, Any], page=1, page_size=HISTORY_PAGE_SIZE):
    """A bounded page of the freshly authorized sample; never an offset into unfiltered data."""
    history = (data.get('history') or [])[:METRICS_LIMIT]
    try:
        page_size = int(page_size)
    except (TypeError, ValueError, OverflowError):
        page_size = HISTORY_PAGE_SIZE
    page_size = page_size if page_size in (10, 25, 50) else HISTORY_PAGE_SIZE
    pages = max(1, (len(history) + page_size - 1) // page_size)
    try:
        page = max(1, min(pages, int(page or 1)))
    except (TypeError, ValueError, OverflowError):
        page = 1
    start = (page - 1) * page_size
    return history[start:start + page_size], page, pages, len(history)


def build_history(data: Dict[str, Any], page=1, page_size=HISTORY_PAGE_SIZE):
    from dash import html, dcc
    from meerschaum.api.dash import ui
    history, page, pages, total = history_window(data, page, page_size)
    if not history:
        return None
    rows = []
    headers = ['Started', 'Pipe', 'Result', 'Duration', 'Rows affected']
    for item in history:
        reference = item.get('pipe_ref') or ''
        keys = pipe_keys(reference)
        href = ('/dash/pipes/' + '/'.join(quote(str(key), safe='') for key in keys if key is not None)
                + '?' + urlencode({'instance': reference.split('|', 1)[0]})) if keys else None
        title = pipe_title(reference)
        name = dcc.Link(title, href=href, className='console-name-link') if href else title
        started = item.get('started') or item.get('ts')
        rows.append(html.Tr([
            _cell('Started', _ago(started), title=timestamp(started)),
            _cell('Pipe', name, className='performance-row-name'),
            _cell('Result', ui.status('succeeded' if item.get('success') else 'failed')),
            _cell('Duration', duration(item.get('duration_seconds'))),
            _cell('Rows affected', number(item.get('rows', 0))),
        ]))
    start = (page - 1) * (int(page_size) if str(page_size) in ('10', '25', '50') else HISTORY_PAGE_SIZE) + 1
    of = (f'the latest {number(total)} syncs' if data.get('history_truncated', data.get('truncated'))
          else f'{number(total)} recent syncs')
    return html.Div([
        html.P(f'{start}–{start + len(history) - 1} of {of}',
               className='performance-range', id='performance-history-range'),
        _table(headers, rows),
    ], id='performance-history')


def _complete(data: Dict[str, Any]) -> bool:
    return bool(data.get('summary_complete', not data.get('truncated')))


def _empty(data: Dict[str, Any]) -> bool:
    return not (data.get('summary') or {}).get('syncs') and not data.get('pipelines')


def body_shape(data: Dict[str, Any], instance: str, window: str) -> List[Any]:
    """
    What `build_body()` lays out for this data: the selection, and the empty state or the
    breakdowns it has. A refresh with the same shape updates the mounted page in place
    (`live_parts()`, `chart_figures()`, `group_stores()`); any other change rebuilds it.
    """
    scope = _scope(data, instance, window)
    if _empty(data):
        return [scope, 'empty', _complete(data)]
    return [scope, 'body', [field for field, *_ in GROUPS if data.get(field)]]


def live_parts(data: Dict[str, Any], history_page=1, history_page_size=HISTORY_PAGE_SIZE) -> Dict[str, Any]:
    """The children of each `live()` part of `build_body()`."""
    return {
        'stats': build_summary(data.get('summary') or {}, _complete(data)),
        'history': build_history(data, history_page, history_page_size),
    }


def build_body(data: Dict[str, Any], instance: str, window: str, history_page=1, history_page_size=HISTORY_PAGE_SIZE):
    from dash import html
    import dash_bootstrap_components as dbc
    from meerschaum.api.dash import ui
    if _empty(data):
        return ui.empty_state('No syncs in this window' if _complete(data) else 'No syncs in this sample',
                              id='performance-empty')
    parts = live_parts(data, history_page, history_page_size)
    groups = {group.id: group for group in build_groups(data, instance, window)}
    none = html.P('No Pipeline runs in this window', className='performance-none')
    return [live('stats', parts['stats']),
            build_charts(CHARTS),
            dbc.Tabs([
                dbc.Tab(groups.get('performance-pipes', html.P('No Pipe syncs in this window',
                                                               className='performance-none')),
                        label='Pipes', tab_id='performance-pipes-tab'),
                dbc.Tab(groups.get('performance-pipelines', none),
                        label='Pipelines', tab_id='performance-pipelines-tab'),
                dbc.Tab(live('history', parts['history']),
                        label='Recent syncs', tab_id='performance-history-tab'),
            ], id='performance-detail-tabs', active_tab='performance-pipes-tab',
                persistence=True, persistence_type='memory')]


#: The Engine section's window: the same as the sync measurements'.
ENGINE_BUCKETS = 48
#: The most runs, nodes and ledger entries the Engine section reads, each.
ENGINE_LIMIT = 20_000
#: The most rows each Engine table shows (the Pipe filter narrows to one pipe).
ENGINE_ROWS = 10
#: Node statuses in the Nodes table, in plain words.
NODE_STATUS_LABELS = {
    'failed': 'Failed', 'upstream_failed': 'Parent failed',
    'flush_pending': 'Flush needs approval', 'rebuild_pending': 'Flush needs approval',
    'pending': 'Not run', 'succeeded': 'Succeeded', 'skipped': 'Skipped', 'locked': 'Locked',
    'observed': 'Observed',
}


def engine_health(data: Dict[str, Any], window='24h') -> Dict[str, Any]:
    """
    The Engine section's data for the selection `metrics()` just authorized: the same instance,
    window, Pipe and Pipeline filters and the same fresh visibility ceiling, read natively
    (`EngineReader::health`). Planner reasons naming a Pipe the viewer may not see are
    anonymized here.
    """
    from meerschaum.api.dash import engine, instances
    instance = instances.get_instance(data.get('_instance'), strict=True)
    end = datetime.now(timezone.utc)
    health = engine.get_engine_health(
        instance, since=end - timedelta(hours=WINDOW_HOURS[window]), until=end,
        buckets=ENGINE_BUCKETS, pipe_ref=data.get('_pipe_filter'),
        pipeline=data.get('_pipeline_filter'), visible_refs=data.get('_visible_refs'),
        limit=ENGINE_LIMIT,
    )
    viewer = data.get('_viewer')
    if data.get('_visible_refs') is not None and health.get('nodes'):
        anonymizer = engine.Anonymizer(viewer, instance, refs=[])
        for node in health['nodes']:
            node['reason'] = anonymizer.text(node.get('reason'))
    return {**health, '_instance': str(instance), '_window': window,
            '_pipe_filter': data.get('_pipe_filter'), '_pipeline_filter': data.get('_pipeline_filter'),
            '_pipelines': set(data.get('_pipeline_names') or ())}


def elapsed(value: Any) -> str:
    """Seconds as the largest whole unit that reads naturally: `45 s`, `12 min`, `3.2 h`, `4.1 d`."""
    try:
        seconds = float(value)
    except (TypeError, ValueError, OverflowError):
        return 'n/a'
    if not math.isfinite(seconds) or seconds < 0:
        return 'n/a'
    if seconds < 60:
        return f'{seconds:,.0f} s'
    if seconds < 3600:
        return f'{seconds / 60:,.0f} min'
    if seconds < 86400:
        return f'{seconds / 3600:,.1f} h'
    return f'{seconds / 86400:,.1f} d'


def _ago(value: Any, now: Optional[datetime] = None) -> str:
    if not value:
        return 'Never'
    try:
        when = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except ValueError:
        return 'n/a'
    when = when if when.tzinfo else when.replace(tzinfo=timezone.utc)
    return elapsed(((now or datetime.now(timezone.utc)) - when).total_seconds()) + ' ago'


def _engine_empty(health: Dict[str, Any]) -> bool:
    return not ((health.get('runs') or {}).get('runs') or (health.get('freshness') or {}).get('pipes')
                or (health.get('backlog') or {}).get('children') or health.get('nodes'))


def engine_shape(health: Optional[Dict[str, Any]]) -> Optional[List[Any]]:
    """What `build_engine()` lays out for this data (`body_shape()`'s counterpart)."""
    if health is None:
        return None
    scope = '|'.join(str(health.get(key)) for key in ('_instance', '_window', '_pipe_filter', '_pipeline_filter'))
    return [scope, 'empty' if _engine_empty(health) else 'body']


def _pipe_cell(reference: Any, label='Pipe') -> Any:
    from dash import dcc
    title = pipe_title(reference)
    if pipe_keys(reference) is not None:
        from meerschaum.api.dash.pipe_refs import pipe_href
        title = dcc.Link(title, href=pipe_href(str(reference)), className='console-name-link')
    return _cell(label, title, className='performance-row-name')


def _run_link(run_id: str, started: Any, name: Optional[str], health: Dict[str, Any]) -> Any:
    """A run's start, linked to the run on its saved Pipeline's page when the viewer may see it."""
    from dash import dcc
    text = _ago(started)
    if not name or name not in health.get('_pipelines', ()):
        return text
    return dcc.Link(text, href='/dash/pipelines/' + quote(str(name), safe='') + '?' + urlencode(
        {'run_id': run_id, 'instance': health.get('_instance')}), className='console-name-link')


def _engine_table(headers, rows, total, nouns, section):
    """A table of at most `ENGINE_ROWS` rows under its count; `nouns`: `(singular, plural)`."""
    from dash import html
    noun = nouns[0] if total == 1 else nouns[1]
    if not rows:
        return html.P('No ' + nouns[1], className='performance-none')
    return [
        html.P(f'{len(rows)} of {number(total)} {noun}' if total > len(rows) else f'{number(total)} {noun}',
               className='performance-range', id=f'performance-engine-{section}-range'),
        _table(headers, rows),
    ]


def build_engine_stats(health: Dict[str, Any]):
    runs = health.get('runs') or {}
    fresh = health.get('freshness') or {}
    newest = 'Newest runs' if health.get('truncated') else 'Runs'
    return _stats([
        (newest, number(runs.get('runs', 0))),
        ('Failed runs', number(runs.get('failed', 0))),
        ('Unfinished runs', number(runs.get('unfinished', 0))),
        ('P95 run duration', duration(runs.get('p95_seconds'))),
        ('Pipes failing', number(fresh.get('failing', 0))),
        ('Never synced', number(fresh.get('never_succeeded', 0))),
        ('Longest since success', elapsed(fresh.get('longest_since_success_seconds'))),
        ('Children behind', number(fresh.get('behind', 0))),
    ], id='performance-engine-stats')


def build_freshness(health: Dict[str, Any]):
    from dash import html
    from meerschaum.api.dash import ui
    pipes = (health.get('freshness') or {}).get('pipes') or []
    now = datetime.now(timezone.utc)
    rows = []
    for item in pipes[:ENGINE_ROWS]:
        lag, pending = item.get('lag_seconds'), item.get('pending') or 0
        rows.append(html.Tr([
            _pipe_cell(item.get('pipe_ref')),
            _cell('Latest sync', ui.status('succeeded' if item.get('success') else 'failed')),
            _cell('Last success', _ago(item.get('last_success'), now), title=timestamp(item.get('last_success'))),
            _cell('Failures in a row', number(item.get('consecutive_failures') or 0)),
            _cell('Behind parents',
                  'Caught up' if lag == 0 and not pending else elapsed(lag) if lag is not None else '—'),
            _cell('Pending ranges', number(pending)),
        ]))
    return _engine_table(['Pipe', 'Latest sync', 'Last success', 'Failures in a row', 'Behind parents',
                          'Pending ranges'], rows, len(pipes), ('Pipe', 'Pipes'), 'freshness')


def build_backlog(health: Dict[str, Any]):
    from dash import html
    from meerschaum.api.dash.engine import bound_label
    children = (health.get('backlog') or {}).get('children') or []
    rows = []
    for item in children[:ENGINE_ROWS]:
        child = item.get('child_ref')
        begin, end = item.get('dirty_begin'), item.get('dirty_end')
        rows.append(html.Tr([
            _pipe_cell(child, 'Child') if child else _cell(
                'Child', 'No child yet', className='performance-row-name'),
            _cell('Parents', [html.Div(pipe_title(parent)) for parent in item.get('parents') or []],
                  className='performance-wide'),
            _cell('Pending ranges', number(item.get('pending') or 0)),
            _cell('Waited', elapsed(item.get('waited_seconds')), title=timestamp(item.get('oldest_pending'))),
            _cell('Dirty range', (bound_label(begin) if begin is not None else '…') + ' → '
                  + (bound_label(end) if end is not None else '…')),
        ]))
    return _engine_table(['Child', 'Parents', 'Pending ranges', 'Waited', 'Dirty range'],
                         rows, len(children), ('child with a backlog', 'children with a backlog'), 'backlog')


def build_nodes(health: Dict[str, Any]):
    from dash import html
    from meerschaum.api.dash import ui
    from meerschaum.api.dash.engine import action_label
    nodes = health.get('nodes') or []
    rows = []
    for item in nodes[:ENGINE_ROWS]:
        status = str(item.get('status') or '')
        rows.append(html.Tr([
            _pipe_cell(item.get('pipe_ref')),
            _cell('Run started', _run_link(item.get('run_id'), item.get('run_started'),
                                           _run_name(item.get('run_id')), health),
                  title=timestamp(item.get('run_started'))),
            _cell('Action', action_label(str(item.get('action') or ''))),
            _cell('Status', ui.status(status, NODE_STATUS_LABELS.get(status))),
            _cell('Attempts', number(item.get('attempts') or 0)),
            _cell('Duration', duration(item.get('duration_seconds'))),
            _cell('Planner reason', item.get('reason') or '—', className='performance-wide'),
        ]))
    return _engine_table(['Pipe', 'Run started', 'Action', 'Status', 'Attempts', 'Duration', 'Planner reason'],
                         rows, len(nodes), ('failed or retried node', 'failed or retried nodes'), 'nodes')


def _run_name(run_id: Any) -> Optional[str]:
    """The run name of an engine run ID (`name-YYYY-MM-DDTHH-MM-SS.ffffffZ-xxxxxxxx`)."""
    import re
    match = re.fullmatch(r'(.+)-\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}\.\d{6}Z-[0-9a-fA-F]{8}', str(run_id or ''))
    return match.group(1) if match else None


def build_recent_runs(health: Dict[str, Any]):
    from dash import html
    from meerschaum.api.dash import ui
    runs = (health.get('runs') or {}).get('recent') or []
    rows = []
    for item in runs:
        status = item.get('status')
        name = item.get('name')
        rows.append(html.Tr([
            _cell('Started', _run_link(item.get('run_id'), item.get('started'), name, health),
                  className='performance-row-name', title=timestamp(item.get('started'))),
            _cell('Pipeline', name if name in health.get('_pipelines', ()) else '—'),
            _cell('Result', ui.status(status if status in ('succeeded', 'failed') else 'running')),
            _cell('Duration', duration(item.get('duration_seconds'))),
            _cell('Pipes', number(item.get('num_nodes') or 0)),
        ]))
    return _engine_table(['Started', 'Pipeline', 'Result', 'Duration', 'Pipes'], rows,
                         (health.get('runs') or {}).get('runs', 0), ('run', 'runs'), 'runs')


def engine_figures(health: Dict[str, Any], revision=None) -> Dict[str, Any]:
    """The Engine charts' figures by key (`engine-runs`, `engine-duration`), as `chart_figures()`."""
    runs = health.get('runs') or {}
    buckets = runs.get('buckets') or []
    width = float(runs.get('bucket_seconds') or 1)
    x = [_middle(item['start'], width) for item in buckets]
    span = [buckets[0]['start'], _middle(buckets[-1]['start'], 2 * width)] if buckets else None
    most = max((item.get('succeeded', 0) + item.get('failed', 0) + item.get('unfinished', 0)
                for item in buckets), default=0)
    return {
        'engine-runs': {
            'data': _bars(x, buckets, width, (('succeeded', 'Succeeded', 'ok'), ('failed', 'Failed', 'bad'),
                                              ('unfinished', 'Unfinished', 'warn'))),
            'layout': _layout(span, revision, most),
        },
        ### The average as bars, with a mark where the slowest runs reach: one bucket reads as well.
        'engine-duration': {
            'data': _bars(x, buckets, width, (('average_seconds', 'Average', 'chart-1'),)) + [
                {'type': 'scatter', 'mode': 'markers', 'x': x, 'y': [item.get(key) for item in buckets],
                 'name': name, 'marker': {'color': 'token:' + color, 'size': 11, 'symbol': 'line-ew',
                                          'line': {'color': 'token:' + color, 'width': 3}}}
                for key, name, color in (('p95_seconds', 'P95', 'chart-2'), ('max_seconds', 'Longest', 'chart-4'))
            ],
            'layout': _layout(span, revision),
        },
    }


#: The Engine charts: `(key, title)`, as `CHARTS`.
ENGINE_CHARTS = (('engine-runs', 'Runs'), ('engine-duration', 'Run duration (seconds)'))


def engine_live_parts(health: Dict[str, Any]) -> Dict[str, Any]:
    """The children of each `live()` part of `build_engine()`."""
    return {
        'engine-stats': build_engine_stats(health),
        'engine-freshness': build_freshness(health),
        'engine-backlog': build_backlog(health),
        'engine-nodes': build_nodes(health),
        'engine-recent': build_recent_runs(health),
    }


def build_engine(health: Optional[Dict[str, Any]], problem: Optional[str] = None):
    """The Engine section: the Syncing Engine's runs, freshness, backlog and failed nodes."""
    from dash import html
    import dash_bootstrap_components as dbc
    from meerschaum.api.dash import ui
    heading = html.H2('Engine', id='performance-engine-heading', className='mrsm-section-title')
    if problem or health is None:
        return [heading, dbc.Alert(problem or 'Engine health could not be loaded. Try Refresh.', color='warning')]
    if _engine_empty(health):
        return [heading, ui.empty_state('No engine history', id='performance-engine-empty')]
    parts = engine_live_parts(health)
    return [
        heading,
        live('engine-stats', parts['engine-stats']),
        build_charts(ENGINE_CHARTS),
        dbc.Tabs([
            dbc.Tab(live('engine-freshness', parts['engine-freshness']), label='Freshness',
                    tab_id='performance-engine-freshness-tab'),
            dbc.Tab(live('engine-backlog', parts['engine-backlog']), label='Backlog',
                    tab_id='performance-engine-backlog-tab'),
            dbc.Tab(live('engine-nodes', parts['engine-nodes']), label='Nodes',
                    tab_id='performance-engine-nodes-tab'),
            dbc.Tab(live('engine-recent', parts['engine-recent']), label='Runs',
                    tab_id='performance-engine-runs-tab'),
        ], id='performance-engine-tabs', active_tab='performance-engine-freshness-tab',
            persistence=True, persistence_type='memory'),
    ]
