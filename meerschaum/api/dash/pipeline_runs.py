"""
What the Pipelines pages show of a run: its state with the time, its duration, what it changed,
why it failed, and its figures; and the state a Pipeline's page opens with.
"""
from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from urllib.parse import quote, urlencode

from meerschaum.utils.typing import Any, Dict, Iterable, List, Optional
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import engine as _engine, ui
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)

#: The changes of a pipe's sync, in the order they read.
CHANGES = ('inserted', 'updated', 'upserted', 'deleted')

#: Pipes whose runs `unsynced_stages` asks for, one by one.
MAX_SELECTED_LOOKS: int = 10


#: A run's ID: its name, when it started and what makes it unique (the engine's `new_named_run_id()`).
_RUN_ID = re.compile(r'(.+)-\d{4}-\d\d-\d\dT\d\d-\d\d-\d\d\.\d+Z-([0-9a-f]{8})')


def run_label(run_id: str) -> Any:
    """A run's ID as a table shows it, beside when it started: its name and its unique end."""
    parts = _RUN_ID.fullmatch(run_id)
    if parts is None:
        return html.Span(run_id, className='pipeline-run-name')
    return [html.Span(parts[1], className='pipeline-run-name'), html.Span(f'…{parts[2]}')]


def time_ago(text: Any, cell: bool = False) -> Any:
    """A time relative to now, with the full time in its `title`; `cell`: as a sentence of its own."""
    from meerschaum.api.dash import overview
    if not text:
        return ''
    raw = str(text)
    full = raw[:19].replace('T', ' ') + (' UTC' if raw.endswith(('Z', '+00:00')) else '')
    ago = overview.time_ago(raw) or full
    return html.Time(ui.sentence(ago) if cell else ago, dateTime=raw, title=full)


def duration_text(seconds: Any) -> str:
    """`0.4 s`, `12 s`, `3 min`; a dash when the duration is not known."""
    from meerschaum.api.dash.overview import format_duration
    return (format_duration(seconds) if seconds is not None else '') or '—'


def run_state(run: Optional[Dict[str, Any]], missing: str = 'Never run') -> Any:
    """The state of a Pipeline's last run with when it started, or `missing`."""
    if not run:
        return ui.status(None, missing)
    state = run.get('status') or ''
    return ui.status(state, html.Span([ui.state_label(state), ' ', time_ago(run['run'].get('started'))]))


def changes_text(node: Optional[Dict[str, Any]]) -> str:
    """What a pipe's sync changed: `1,024 inserted, 3 updated`."""
    parts = [f"{int(node[key]):,} {key}" for key in CHANGES if (node or {}).get(key)]
    return ', '.join(parts) or '—'


def message_text(message: Any) -> str:
    """A run's or a pipe's message, without colors and with credentials masked."""
    from meerschaum.utils.misc import remove_ansi
    from meerschaum.api.dash.connector_listing import mask_text
    return mask_text(remove_ansi(str(message or ''))).strip()


def first_failure(detail: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The pipe that failed first in a run: the ones after it may only be its consequences."""
    failed = [node for node in (detail or {}).get('nodes') or [] if node.get('status') == 'failed']
    return min(failed, key=lambda node: str(node.get('finished') or '~')) if failed else None


def unsynced_stages(instance: Any, refs: Iterable[str], since: float, viewer: Any = None) -> Dict[str, str]:
    """
    How the latest run since `since` (in seconds) left the pipes of `refs` which it did not sync:
    `skipped` (nothing to sync) or `upstream_failed`. The others are left out.
    """
    from meerschaum.api.dash.overview import parse_timestamp
    left, seen, found = set(refs), set(), {}
    try:
        ### The pipes of one job share its run: the first look finds nearly all of them.
        for ref in sorted(left)[:MAX_SELECTED_LOOKS]:
            if ref not in left:
                continue
            for summary in _engine.get_runs(instance, pipe=ref, limit=3, viewer=viewer):
                run = summary.get('run') or {}
                started = parse_timestamp(run.get('started'))
                if started is None or started.timestamp() < since or run['run_id'] in seen:
                    continue
                seen.add(run['run_id'])
                for node in (_engine.get_run_detail(instance, run['run_id'], viewer=viewer) or {}).get('nodes') or []:
                    if node['pipe_ref'] in left and node.get('status') in ('skipped', 'upstream_failed'):
                        found[node['pipe_ref']] = node['status']
                        left.discard(node['pipe_ref'])
    except Exception:
        pass
    return found


def node_reasons(detail: Optional[Dict[str, Any]]) -> Dict[str, str]:
    """Why each pipe of a run did not sync, in one line, by `pipe_ref`."""
    reasons = {}
    for node in (detail or {}).get('nodes') or []:
        status = node.get('status')
        if status == 'failed':
            text = message_text(node.get('message')).split('\n', 1)[0]
        elif status in ('upstream_failed', 'flush_pending', 'rebuild_pending'):
            text = message_text(node.get('reason'))
        else:
            continue
        if text:
            reasons[node['pipe_ref']] = text[:1].upper() + text[1:]
    return reasons


def pipe_link(ref: str, **kwargs: Any) -> Any:
    """A pipe as shown on these pages, linked to its page unless the viewer may not see it."""
    label = html.Code(_engine.ref_label(ref))
    if _engine.is_hidden_ref(ref):
        return label
    return html.A(label, href=_engine.pipe_href(ref), className='pipe-link', **kwargs)


def failure_notice(detail: Optional[Dict[str, Any]], registry: Optional[str] = None) -> List[Any]:
    """Which pipe made the last run fail, and why; nothing for a run which did not fail."""
    summary = (detail or {}).get('summary') or {}
    if summary.get('status') != 'failed':
        return []
    run = summary.get('run') or {}
    node = first_failure(detail)
    others = sum((summary.get('counts') or {}).get(key) or 0 for key in ('failed', 'upstream_failed')) > 1
    title = ([pipe_link(node['pipe_ref']), html.Span('failed first' if others else 'failed')]
             if node else [html.Span('The last run failed')])
    message = message_text(node.get('message') if node else run.get('message'))
    query = {'run_id': run.get('run_id'), **({'instance': registry} if registry else {})}
    return [html.Section([
        html.Div([
            ui.status('failed', title, className='pipeline-failure-title'),
            html.A('Open run', href='?' + urlencode(query), className='btn btn-secondary btn-sm',
                   **{'data-run-id': run.get('run_id')}),
        ], className='pipeline-failure-header'),
        html.Pre(message, className='pipeline-failure-message', tabIndex=0) if message else None,
    ], **{'aria-label': 'Last run failed'})]


def last_run(instance: Any, name: str, definition: Any, viewer: Any = None) -> Optional[Dict[str, Any]]:
    """The Pipeline's newest run the viewer may see."""
    runs = _engine.get_runs(instance, run_name=name, limit=20, viewer=viewer)
    return next((run for run in runs if _engine.run_belongs_to_pipeline(run, name, definition)), None)


def run_props(
    detail: Optional[Dict[str, Any]], run_id: Optional[str], instance: Any, name: Optional[str],
    job: Optional[str] = None, targets: Optional[List[str]] = None, stopped: bool = False,
) -> Dict[str, Dict[str, Any]]:
    """
    What the canvas and the outputs know of the selected run, as the props of their components by id.
    `targets` are the pipes of a run too new to have members, and `stopped` one whose worker is gone.
    """
    states = {}
    for bar in (detail or {}).get('bars') or []:
        status = bar.get('status', '')
        if status == 'pending' and bar.get('actual_start'):
            status = 'running'
        states[bar['pipe_ref']] = 'stopped' if stopped and status in ('pending', 'running') else status
    labels = {ref: _engine.ref_label(ref) for ref in sorted({*states, *(targets or [])})}
    return {
        'pipeline-current-run': {'data': {
            'run_id': run_id, 'instance': str(instance), 'pipeline': name, 'job': job, 'labels': labels,
        } if name and run_id and labels else None},
        'pipeline-log-stage': {'options': [{'label': labels[ref], 'value': ref} for ref in states]},
        'pipeline-stage-reasons': {'data': node_reasons(detail)},
        'pipeline-stage-statuses': {'data': states},
    }


def opening_state(name: str, registry: str, view: str = 'workspace') -> Dict[str, Any]:
    """
    What a Pipeline's page opens with: its definition as the viewer may see it, and its last run.
    Sent with the page, so nothing moves when they arrive. `opened` is the revision the page need
    not read the runs of again; a running one is read again, to be followed. Runs reads its own.
    """
    from meerschaum.api.dash import access
    state: Dict[str, Any] = {'definition': None, 'run': None, 'detail': None, 'props': {}, 'opened': None}
    try:
        viewer = access.current_viewer()
        if not viewer.can_read_pipes:
            return state
        instance = _engine.get_instance(registry, strict=True)
        state['definition'] = access.visible_pipelines(instance, viewer=viewer).get(name)
        if not state['definition'] or view == 'runs':
            return state
        state['run'] = last_run(instance, name, state['definition'], viewer=viewer)
        if state['run']:
            run_id = state['run']['run']['run_id']
            state['detail'] = _engine.get_run_detail(instance, run_id, viewer=viewer)
            state['props'] = run_props(state['detail'], run_id, instance, name)
        if (state['run'] or {}).get('status') != 'running':
            state['opened'] = state['definition'].get('revision', 0)
    except Exception:
        ### The page's callbacks read the same things again, and name what is wrong.
        pass
    return state


def figure_slot(graph_id: str, figure: Dict[str, Any], **kwargs: Any) -> Any:
    """
    A Plotly figure in tokens. `assets/pipelines.js` draws it in the slot in the theme's colors, and
    again when the theme changes; the slot has the figure's height before it is drawn.
    """
    class_name = kwargs.pop('className', '')
    return html.Div([
        dcc.Store(id=f'{graph_id}-figure', data=figure),
        html.Div(id=f'{graph_id}-slot', className='pipeline-figure',
                 style={'height': f"{figure['layout']['height']}px"}),
    ], className=class_name, **kwargs)


def scroll_table(header, rows, label: str, class_name: str = '', **kwargs) -> Any:
    """A `ui.table()` whose frame scrolls, reachable and named for the keyboard."""
    frame = ui.table(header, rows, **kwargs)
    frame.className += f' pipeline-table-scroll {class_name}'.rstrip()
    frame.tabIndex, frame.role = 0, 'region'
    setattr(frame, 'aria-label', label)
    return frame


def pipeline_of(run: Dict[str, Any]) -> Optional[str]:
    """The name of the Pipeline a run synced, or `None` for a sync of pipes."""
    selection = (run.get('run') or {}).get('selection')
    if isinstance(selection, str):
        try:
            selection = json.loads(selection)
        except ValueError:
            selection = None
    if isinstance(selection, dict):
        for snapshot in selection.get('pipeline_definitions') or []:
            if isinstance(snapshot, dict) and snapshot.get('name'):
                return str(snapshot['name'])
    return None


def build_runs_table(runs: List[Dict[str, Any]], table_id='pipelines-runs-table', registry=None, pipeline=None,
                     selected=None, show_pipelines=False) -> Any:
    """
    The runs table: each run's ID opens it under the table (`data-run-id`) or, from a card, on its
    Pipeline's page. `selected` marks the run shown; `show_pipelines` names the Pipeline of each.
    """
    if not runs:
        return html.P('No runs match', className='pipeline-note')
    link_to_pipeline = table_id.startswith(('pipeline-card-history-', 'pipeline-row-history-'))
    rows = []
    for run in runs:
        record = run['run']
        run_id = record['run_id']
        instance = {'instance': registry} if registry else {}
        page = lambda name: '/dash/pipelines/' + quote(name or '', safe='') + '?' + urlencode({'run_id': run_id, **instance})
        href = page(pipeline) if link_to_pipeline else '?' + urlencode({'tab': 'runs', 'run_id': run_id, **instance})
        name = pipeline_of(run) if show_pipelines else None
        rows.append(html.Tr([
            html.Td(html.A(run_label(run_id), href=href, className='pipeline-run-link', title=run_id,
                           **({} if link_to_pipeline else {'data-run-id': run_id}))),
            ui.cell('Status', ui.status(run.get('status'))),
            ui.cell('Started', time_ago(record.get('started'), cell=True)),
            ui.cell('Duration', duration_text(run.get('duration_seconds')), className='mrsm-num'),
            ui.cell('Pipes', _engine.counts_label(run.get('counts'))),
            *([ui.cell('Pipeline', dcc.Link(name, href=page(name))) if name else html.Td()] if show_pipelines else []),
        ], **({'aria-current': 'true'} if run_id == selected else {})))
    return scroll_table(
        ['Run', 'Status', 'Started', html.Th('Duration', className='mrsm-num'), 'Pipes',
         *(['Pipeline'] if show_pipelines else [])],
        rows, 'Runs', 'pipeline-runs-scroll', id=table_id, className='mrsm-table-list',
    )


def build_nodes_table(detail: Dict[str, Any]) -> Any:
    """The pipes of a run: state, duration, what changed, and why one did not sync."""
    nodes = {node.get('pipe_ref'): node for node in detail.get('nodes') or []}
    reasons = node_reasons(detail)
    rows = []
    for bar in detail.get('bars') or []:
        ref, node = bar['pipe_ref'], nodes.get(bar['pipe_ref'], {})
        start, end = _engine._parse_ts(bar.get('actual_start')), _engine._parse_ts(bar.get('actual_end'))
        rows.append(html.Tr([
            html.Td(pipe_link(ref, target='_blank', rel='noopener noreferrer')),
            ui.cell('Status', ui.status('running' if start and not end else bar.get('status'))),
            ui.cell('Started', time_ago(bar.get('actual_start'), cell=True) or '—'),
            ui.cell('Duration', duration_text((end - start).total_seconds() if start and end else None),
                    className='mrsm-num'),
            ui.cell('Changes', changes_text(node)),
            ui.cell('Message', reasons.get(ref, ''), className='pipeline-stage-message') if reasons.get(ref) else html.Td(),
        ]))
    return scroll_table(
        ['Pipe', 'Status', 'Started', html.Th('Duration', className='mrsm-num'), 'Changes', 'Message'],
        rows, 'Execution stages table', 'pipeline-stages-scroll', id='pipelines-nodes-table', className='mrsm-table-list')


def build_gantt_children(detail: Optional[Dict[str, Any]]) -> List[Any]:
    """The chosen run: its state, its timeline and the table of its pipes."""
    if not detail:
        return [html.P('No run selected', className='pipeline-note')]
    run = (detail.get('summary') or {}).get('run') or {}
    tab = lambda label, view, selected: html.Li(html.Button(
        label, role='tab', className='nav-link' + (' active' if selected else ''),
        **{'data-run-view': view, 'aria-selected': str(selected).lower()}), className='nav-item', role='presentation')
    return [ui.section(
        html.Span(['Run ', html.Code(run.get('run_id', ''))], id='pipeline-run-title'),
        [html.P('This run synced nothing', className='pipeline-note')] if not detail.get('bars') else [html.Div([
            html.Ul([tab('Timeline', 'timeline', True), tab('Table', 'table', False)], className='nav nav-tabs',
                    role='tablist', **{'aria-label': 'Execution view'}),
            figure_slot('pipelines-gantt', _engine.gantt_figure(detail), className='pipeline-timeline-scroll',
                        tabIndex=0, role='tabpanel', **{'aria-label': 'Execution timeline'}),
            build_nodes_table(detail),
        ], className='pipeline-run-detail', **{'data-run-view': 'timeline'})],
        actions=[html.Span(run_progress(detail), id='pipeline-run-status', role='status')],
    )]


def run_progress(detail: Dict[str, Any]) -> Any:
    """The state of a run with how many of its pipes are done, or how long it took."""
    summary = detail.get('summary') or {}
    state, bars = summary.get('status', ''), detail.get('bars') or []
    if state == 'running':
        done = sum(value for key, value in (summary.get('counts') or {}).items() if key not in ('pending', 'running'))
        return ui.status(state, f'Running · {done} of {len(bars)} pipes done')
    took = duration_text(summary.get('duration_seconds'))
    return ui.status(state, ui.state_label(state) + (f' in {took}' if took != '—' else ''))


def build_runs_overview(runs):
    """The runs over time; selecting a bar shows that run."""
    return figure_slot('pipeline-runs-overview', runs_overview_figure(runs), className='pipeline-runs-overview')


def runs_overview_figure(runs):
    """A figure of the observed intervals of `runs`, in tokens."""
    bars = []
    for summary in runs:
        record = summary['run']
        start = _engine._parse_ts(record.get('started'))
        if start is None:
            continue
        end = _engine._parse_ts(record.get('finished')) or (datetime.now(timezone.utc) if start.tzinfo else datetime.now())
        bars.append((record['run_id'], start.isoformat(), max(1, (end-start).total_seconds()*1000), summary.get('status', '')))
    return {
        'data': [{
            'type': 'bar', 'orientation': 'h', 'y': ['Runs'] * len(bars),
            'base': [bar[1] for bar in bars], 'x': [bar[2] for bar in bars],
            'customdata': [bar[0] for bar in bars],
            'marker': {'color': [_engine.state_color(bar[3]) for bar in bars]},
            'text': [ui.state_label(bar[3]) for bar in bars], 'textposition': 'none',
            'hovertemplate': '%{customdata}<br>%{text}<br>Started %{base}<br>%{x:.0f} ms<extra></extra>',
        }],
        'layout': {
            'dragmode': False, 'height': 110, 'barmode': 'overlay', 'bargap': .3,
            'margin': {'l': 0, 'r': 0, 't': 8, 'b': 28},
            'xaxis': {'type': 'date', 'fixedrange': True},
            'yaxis': {'fixedrange': True, 'visible': False},
        },
    }
