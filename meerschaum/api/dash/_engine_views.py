"""Lay out pipeline graphs and format run events, labels and Gantt figures."""

from __future__ import annotations

from datetime import datetime, timezone

from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple
from meerschaum.api.dash import timestamps
from meerschaum.api.dash.pipe_refs import ref_label

#: Planned actions that mean the pipe is behind its parents (or needs a flush).
PENDING_ACTIONS = frozenset({'incremental', 'backfill'})
FLUSH_ACTIONS = frozenset({'flush', 'flush_pending', 'rebuild', 'rebuild_pending'})


def action_label(action: str) -> str:
    """Describe the next sync without exposing engine bookkeeping."""
    return {
        'root': 'Fetch source data', 'incremental': 'New data to sync',
        'backfill': 'Reprocess changed data', 'skip': 'Up to date',
        'flush': 'Flush required', 'flush_pending': 'Flush needs approval',
        'rebuild': 'Flush required', 'rebuild_pending': 'Flush needs approval',
        'observe': 'Listens for new data', 'upstream_failed': 'Blocked: a parent failed',
    }.get(action, action.replace('_', ' ').capitalize())


#: A run's node counts in plain words (`2 synced, 1 up to date`), by node status.
STATUS_WORDS: Dict[str, str] = {
    'succeeded': 'synced',
    'skipped': 'up to date',
    'observed': 'listening for new data',
    'failed': 'failed',
    'upstream_failed': 'blocked by a failed parent',
    'flush_pending': 'waiting for flush approval', 'rebuild_pending': 'waiting for flush approval',
    'running': 'running',
    'pending': 'not started',
}


def counts_label(counts: Optional[Dict[str, int]]) -> str:
    """A run's node counts in plain words, without the zeros (`2 synced, 1 up to date`)."""
    parts = [
        f"{value} {STATUS_WORDS.get(key, key.replace('_', ' '))}"
        for key, value in (counts or {}).items() if value
    ]
    return ', '.join(parts) or 'Nothing ran'


def bounds_label(bounds: Optional[Dict[str, Any]], backtrack: Optional[str] = None) -> str:
    """
    A sync window in words (`last sync − 1 day → latest data`, `2026-10-12 09:00 → latest
    data`), from a planned node's `bounds` (`begin` is `''` for "from the last sync, minus the
    backtrack window" and `None` for no lower bound; `end` is `None` for no upper bound).
    """
    if not bounds:
        return '—'
    begin, end = bounds.get('begin', None), bounds.get('end', None)
    if begin is None and end is None:
        return 'all data'
    if begin == '':
        begin_text = f"last sync − {backtrack}" if backtrack else 'last sync'
    elif begin is None:
        begin_text = 'the beginning'
    else:
        begin_text = bound_label(begin)
    end_text = 'latest data' if end is None else bound_label(end)
    return f"{begin_text} → {end_text}"


def bound_label(bound: Any) -> str:
    """One bound for people: `2026-10-12 09:00` (seconds only when set), or an integer."""
    if isinstance(bound, dict):
        values = list(bound.values())
        bound = values[0] if len(values) == 1 else bound
    if isinstance(bound, (int, float)) and not isinstance(bound, bool):
        return str(bound)
    parsed = timestamps.parse_timestamp(str(bound))
    if parsed is None:
        return str(bound)
    text = parsed.strftime('%Y-%m-%d %H:%M:%S' if parsed.second or parsed.microsecond else '%Y-%m-%d %H:%M')
    return text


def node_status(action: str) -> str:
    """
    The status class of a planned node (`caught_up`, `pending`, `flush`, `root`, `observe`).
    """
    if action in FLUSH_ACTIONS:
        return 'flush'
    if action in PENDING_ACTIONS:
        return 'pending'
    if action == 'root':
        return 'root'
    if action == 'observe':
        return 'observe'
    return 'caught_up'


def layered_positions(
    refs: List[str],
    edges: List[Tuple[str, str]],
) -> Dict[str, Tuple[float, float]]:
    """
    Place nodes in columns by dependency depth (a parent is left of its children), spread
    evenly in each column. Cycles (which the engine rejects) are broken arbitrarily.
    """
    parents_of: Dict[str, List[str]] = {ref: [] for ref in refs}
    for parent, child in edges:
        if parent in parents_of and child in parents_of and parent != child:
            parents_of[child].append(parent)

    depth: Dict[str, int] = {}

    def _depth(ref: str, trail: Tuple[str, ...] = ()) -> int:
        if ref in depth:
            return depth[ref]
        if ref in trail:
            return 0
        value = 1 + max((_depth(p, trail + (ref,)) for p in parents_of[ref]), default=-1)
        depth[ref] = value
        return value

    for ref in refs:
        _depth(ref)

    columns: Dict[int, List[str]] = {}
    for ref in refs:
        columns.setdefault(depth[ref], []).append(ref)

    positions: Dict[str, Tuple[float, float]] = {}
    for column, members in columns.items():
        count = len(members)
        for i, ref in enumerate(sorted(members, key=ref_label)):
            positions[ref] = (float(column), (count - 1) / 2.0 - i)
    return positions


def canvas_positions(graph: Dict[str, Any]) -> Dict[str, Tuple[float, float]]:
    """Lay out each connected pipeline separately, with sources on the left."""
    refs = {node['pipe_ref'] for node in graph['nodes']}
    neighbours = {ref: set() for ref in refs}
    edges = [(edge['parent'], edge['child']) for edge in graph['edges']]
    for parent, child in edges:
        if parent in refs and child in refs:
            neighbours[parent].add(child)
            neighbours[child].add(parent)
    positions = {}
    offset = 0.0
    while refs:
        first = min(refs, key=lambda ref: (not neighbours[ref], ref_label(ref)))
        component, pending = set(), {first}
        while pending:
            ref = pending.pop()
            component.add(ref)
            pending.update(neighbours[ref] - component)
        refs.difference_update(component)
        local = layered_positions(sorted(component), edges)
        top = max(y for _, y in local.values())
        bottom = min(y for _, y in local.values())
        positions.update({ref: (x, offset + top - y) for ref, (x, y) in local.items()})
        offset += top - bottom + 1.5
    return positions


def focus_graph(graph: Dict[str, Any], selected: str) -> Dict[str, Any]:
    """Show the selected pipe's ancestors and descendants."""
    visible = {selected}
    for forward in (True, False):
        found = {selected}
        while True:
            added = {
                edge['child' if forward else 'parent'] for edge in graph['edges']
                if edge['parent' if forward else 'child'] in found
            } - found
            if not added:
                break
            found.update(added)
        visible.update(found)
    return {
        **graph,
        'nodes': [node for node in graph['nodes'] if node['pipe_ref'] in visible],
        'edges': [edge for edge in graph['edges'] if edge['parent'] in visible and edge['child'] in visible],
    }


def state_color(state: Any) -> str:
    """The color of a state in a figure, as a token (`mrsmTheme.figure` in `assets/00_theme.js`)."""
    from meerschaum.api.dash import ui
    kind = ui.state_kind(state)
    return 'token:' + ('idle' if kind == 'none' else kind)


def gantt_figure(detail: Dict[str, Any]) -> Dict[str, Any]:
    """
    A Plotly figure of observed execution intervals, including live running nodes.
    """
    names, bases, durations, states = [], [], [], []
    for bar in detail.get('bars', []):
        start, end = (
            timestamps.parse_timestamp(bar.get('actual_start')),
            timestamps.parse_timestamp(bar.get('actual_end')),
        )
        if start is None:
            continue
        states.append(bar.get('status', '') if end is not None else 'running')
        end = end or (datetime.now(timezone.utc) if start.tzinfo else datetime.now())
        names.append(ref_label(bar['pipe_ref']))
        bases.append(start.isoformat())
        durations.append(max(int((end - start).total_seconds() * 1000), 1))
    return {
        'data': [{
            'type': 'bar', 'orientation': 'h', 'name': 'Actual',
            'y': names, 'base': bases, 'x': durations,
            'marker': {'color': [state_color(state) for state in states]},
            'customdata': states,
            'hovertemplate': '%{y}<br>%{customdata}<br>%{x:,.0f} ms<extra></extra>',
        }],
        'layout': {
            'dragmode': False,
            'xaxis': {'type': 'date', 'fixedrange': True},
            'yaxis': {'fixedrange': True, 'autorange': 'reversed', 'automargin': True,
                      'categoryorder': 'array',
                      'categoryarray': [ref_label(bar['pipe_ref']) for bar in detail.get('bars', [])]},
            'margin': {'l': 16, 'r': 16, 't': 8, 'b': 32},
            'barmode': 'group',
            'bargap': .45,
            'uirevision': (detail.get('summary', {}).get('run') or {}).get('run_id', ''),
            'height': max(120, 48 + 40 * len(detail.get('bars', []))),
        },
    }


def describe_event(row: Dict[str, Any]) -> str:
    """
    One line of a run's output, in plain words: `<time> <what happened>`
    (`12:00:01.250 Synced Pipe('sql:main', 'daily'): 3 inserted`).
    """
    payload = row.get('payload') or {}
    event = row.get('event', '')
    ts = str(row.get('ts', ''))[11:23]
    pipe_ref = row.get('pipe_ref')
    pipe = ref_label(pipe_ref) if pipe_ref else ''

    def rows_text(source: Dict[str, Any]) -> str:
        parts = [f"{source[key]:,} {key}" for key in ('inserted', 'updated', 'upserted')
                 if source.get(key)]
        return ', '.join(parts) or 'no new rows'

    def chunk_text() -> str:
        text = f"chunk {payload.get('chunk', 0) + 1 if isinstance(payload.get('chunk'), int) else ''}"
        if payload.get('total') is not None:
            text += f" of {payload['total']}"
        return text

    if event == 'run_started':
        nodes = payload.get('nodes', 0)
        text = f"Run started: {nodes} pipe{'s' if nodes != 1 else ''}"
    elif event == 'run_finished':
        text = ('Run finished: ' if payload.get('success', True) else 'Run failed: ') + str(
            payload.get('message', '')).split('\n', 1)[0]
    elif event == 'node_planned':
        text = f"{pipe}: {action_label(payload.get('action', '')).lower()}"
    elif event == 'node_started':
        attempt = payload.get('attempt', 1) or 1
        text = f"Syncing {pipe}" + (f" (attempt {attempt})" if attempt > 1 else '')
    elif event == 'chunk_started':
        text = f"{pipe}: {chunk_text()} started"
        if payload.get('rows') is not None:
            text += f" ({payload['rows']:,} rows)"
    elif event == 'chunk_finished':
        done = 'failed' if payload.get('success') is False else 'done'
        text = f"{pipe}: {chunk_text()} {done}"
        if payload.get('success') is not False:
            text += f" ({rows_text(payload)})"
    elif event == 'node_finished':
        result = payload.get('result') or {}
        if result.get('success', True):
            text = f"Synced {pipe}: {rows_text(result)}"
        else:
            text = f"{pipe} failed: {str(result.get('message', '')).split(chr(10), 1)[0]}"
    elif event == 'node_failed':
        error = str(payload.get('error', '')).split('\n', 1)[0]
        text = f"{pipe} failed: {error}" + ('; trying again' if payload.get('will_retry') else '')
    elif event == 'node_skipped':
        text = f"{pipe}: {payload.get('reason', '')}"
    elif event in ('node_flush_pending', 'node_rebuild_pending'):
        text = f"{pipe} waits for flush approval: {payload.get('reason', '')}"
    elif event == 'watermark_advanced':
        to = payload.get('to')
        text = f"{pipe}: latest data now {bound_label(to)}" if to is not None else f"{pipe}: new data"
    elif event == 'stream_flushed':
        rows = payload.get('rows', 0) or 0
        text = f"{pipe}: wrote {rows:,} new row{'s' if rows != 1 else ''}"
        if payload.get('success') is False:
            text = f"{pipe}: could not write {rows:,} new row{'s' if rows != 1 else ''}"
    elif event == 'stream_restarted':
        text = f"{pipe}: listening again after an error: {payload.get('error', '')}"
    elif event == 'children_triggered':
        nodes = payload.get('nodes') or []
        count = len(nodes) if isinstance(nodes, list) else nodes
        text = f"New data: syncing {count} downstream pipe{'s' if count != 1 else ''}"
    else:
        text = ' '.join(part for part in (event.replace('_', ' ').capitalize(), pipe) if part)
    return f"{ts} {text}".strip()
