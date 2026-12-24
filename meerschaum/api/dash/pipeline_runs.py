"""
What the Pipelines pages show of a run: its state with the time, its duration, what it changed,
why it failed, and its figures; and the state a Pipeline's page opens with.
"""
from __future__ import annotations

from urllib.parse import urlencode

from meerschaum.utils.typing import Any, Dict, List, Optional
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import engine as _engine, ui
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)

#: The changes of a pipe's sync, in the order they read.
CHANGES = ('inserted', 'updated', 'upserted', 'deleted')


def time_ago(text: Any) -> Any:
    """A time relative to now, with the full time in its `title`."""
    from meerschaum.api.dash import overview
    if not text:
        return ''
    raw = str(text)
    full = raw[:19].replace('T', ' ') + (' UTC' if raw.endswith(('Z', '+00:00')) else '')
    return html.Time(overview.time_ago(raw) or full, dateTime=raw, title=full)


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
