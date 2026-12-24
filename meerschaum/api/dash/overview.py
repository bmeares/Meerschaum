#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
What the console's Overview (`/dash`) shows about an instance:

- **Needs attention** (`attention.py`): what fails or stalls, why, and Retry;
- **Pipes**, **Pipelines** and **Jobs**: how many there are, by state;
- **Recent runs**: the latest run of each Pipeline or set of pipes, newest first;
- **Last 24 hours**: the syncs, hour by hour, and **Next runs** of the jobs that wait for one.

Each `*_summary` function reads with one bulk call (no per-pipe query) and returns plain values; the
`build_*` functions turn them into components. `callbacks/overview.py` reads them all at once.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from urllib.parse import quote, urlencode

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Callable, Dict, List, Optional
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.api import CHECK_UPDATE

html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc

from meerschaum.api.dash import ui

#: How often (ms) the Overview refreshes its tiles.
OVERVIEW_REFRESH_MS: int = 30 * 1000

#: How many runs Recent runs lists, and how many jobs Next runs lists.
MAX_RUNS: int = 8
MAX_NEXT_RUNS: int = 5

#: The pipe states the Pipes panel counts, in order: `(state, label)`. `ok` and `failing` are the
#: Pipes page's `?status=` values; `unrecorded` is a pipe without a recorded sync.
PIPE_STATES = (
    ('failing', 'Failing'),
    ('ok', 'Synced'),
    ('unrecorded', 'Never synced'),
)

#: The states the Pipelines panel counts (each Pipeline's last run), in order: `(state, label)`.
PIPELINE_STATES = (
    ('failed', 'Failed'),
    ('running', 'Running'),
    ('succeeded', 'Succeeded'),
    ('stopped', 'Stopped'),
    ('none', 'No recent run'),
)

#: The job states the Jobs panel counts, in order: `(state, label)`.
JOB_STATES = (
    ('failing', 'Failing'),
    ('stalled', 'Stalled'),
    ('running', 'Running'),
    ('paused', 'Paused'),
    ('stopped', 'Stopped'),
)

#: How far back the Overview looks, and how many runs it counts at most (run IDs and statuses
#: only: a Pipeline running every second fits).
HISTORY_HOURS: int = 24
ACTIVITY_LIMIT: int = 100_000

#: How many of the newest runs (with their nodes) Recent runs reads.
MAX_RECENT_READ: int = 100

#: How many reads run at once.
READ_WORKERS: int = 6

#: Run statuses that count as failed.
FAILED_STATUSES = frozenset({'failed', 'error', 'upstream_failed'})


def pipe_ref(instance_keys: str, connector_keys: str, metric_key: str, location_key: Optional[str]) -> str:
    """The engine's key of a pipe: `instance|connector_keys|metric_key|location_key`."""
    return '|'.join((str(instance_keys), str(connector_keys), str(metric_key), str(location_key)))


def get_sync_statuses(instance: Any, strict: bool = False) -> Dict[str, Dict[str, Any]]:
    """
    The last sync of every pipe on `instance` by `pipe_ref` (`mrsm.get_sync_statuses()`), or
    an empty dict when they cannot be read (`strict` raises instead).
    """
    try:
        result = mrsm.get_sync_statuses(instance=instance) or {}
    except Exception:
        if strict:
            raise
        return {}
    if isinstance(result, dict):
        return {str(ref): dict(status) for ref, status in result.items() if isinstance(status, dict)}
    return {
        str(status.get('pipe_ref')): dict(status)
        for status in result
        if isinstance(status, dict) and status.get('pipe_ref')
    }


def is_failing(status: Optional[Dict[str, Any]]) -> bool:
    """Whether a pipe's last sync failed."""
    if not status:
        return False
    try:
        failures = int(status.get('consecutive_failures') or 0)
    except (TypeError, ValueError):
        failures = 0
    return failures > 0 or status.get('success', None) is False


def pipes_summary(
    instance: Any,
    viewer: Any = None,
    registrations: Optional[List[Any]] = None,
    statuses: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """
    The registered pipes `viewer` (by default the request's) may see, without the internal `mrsm`
    ones, from one listing and one read of the sync statuses: `total`, and how many synced (`ok`),
    are `failing` or have no recorded sync (`unrecorded`).
    """
    from meerschaum.api.dash import access
    if registrations is None:
        viewer = viewer if viewer is not None else access.current_viewer()
        registrations = access.visible_registrations(viewer, instance)
    refs = [pipe_ref(str(instance), ck, mk, lk) for ck, mk, lk, _ in registrations if str(ck) != 'mrsm']
    if statuses is None:
        statuses = get_sync_statuses(instance) if refs else {}
    summary = {'total': len(refs), **{state: 0 for state, _ in PIPE_STATES}}
    for ref in refs:
        status = statuses.get(ref, None)
        summary['unrecorded' if not status else 'failing' if is_failing(status) else 'ok'] += 1
    return summary


def run_pipeline_name(run: Dict[str, Any], definitions: Dict[str, Dict[str, Any]]) -> Optional[str]:
    """The saved Pipeline a run synced, if any."""
    import json
    record = run.get('run', {}) or {}
    selection = record.get('selection', None)
    try:
        selection = json.loads(selection) if isinstance(selection, str) else (selection or {})
        for snapshot in selection.get('pipeline_definitions', None) or []:
            if isinstance(snapshot, dict) and str(snapshot.get('name')) in definitions:
                name = str(snapshot['name'])
                from meerschaum.api.dash.engine import run_belongs_to_pipeline
                if run_belongs_to_pipeline(run, name, definitions[name]):
                    return name
    except (ValueError, TypeError, AttributeError):
        pass
    from meerschaum.api.dash.engine import run_belongs_to_pipeline
    for name, definition in definitions.items():
        if run_belongs_to_pipeline(run, name, definition):
            return name
    return None


def _list_pipelines(instance: Any, viewer: Any = None) -> Dict[str, Dict[str, Any]]:
    """The saved Pipelines `viewer` (by default the request's) may see."""
    from meerschaum.api.dash.access import visible_pipelines
    return visible_pipelines(instance, viewer=viewer, include_members=False) or {}


def _get_runs(instance: Any, limit: int, viewer: Any = None) -> List[Dict[str, Any]]:
    """The runs with a pipe `viewer` may see (the others anonymized: `engine.get_runs`)."""
    from meerschaum.api.dash.engine import get_runs
    return get_runs(instance, limit=limit, viewer=viewer) or []


def run_state(status: Optional[str]) -> str:
    """A run's status as the Pipelines tile counts it (`PIPELINE_STATES`)."""
    if status in FAILED_STATUSES:
        return 'failed'
    if status in ('succeeded', 'running'):
        return status
    return 'stopped' if status else 'none'


def run_slug(name: Any) -> str:
    """
    The name a Pipeline's run IDs begin with (the engine's `new_named_run_id()`): characters other
    than ASCII letters, digits, `-`, `_` and `.` become `-`, at most 128 of them.
    """
    slug = ''.join(
        char if (char.isascii() and char.isalnum()) or char in '-_.' else '-'
        for char in str(name)[:128]
    )
    return slug if slug.strip('-') else 'pipeline'


def _get_run_activity(instance: Any, since: datetime) -> Dict[str, Any]:
    """Each run name's latest run and last success since `since` (`engine.get_run_activity`)."""
    from meerschaum.api.dash.engine import get_run_activity
    return get_run_activity(
        instance, since=since, bucket_seconds=HISTORY_HOURS * 3600, limit=ACTIVITY_LIMIT,
    )


def pipelines_summary(
    instance: Any,
    viewer: Any = None,
    definitions=None,
    runs=None,
    now: Optional[datetime] = None,
    activity=None,
) -> Dict[str, Any]:
    """
    The saved Pipelines `viewer` (by default the request's) may see, from the registry, the last
    `HISTORY_HOURS` hours of runs (`_get_run_activity`: run IDs and statuses only) and the recent
    runs read for Recent runs:

    - `count`: how many;
    - `states`: how many by their last run (`PIPELINE_STATES`; `none`: no run in the last
      `HISTORY_HOURS` hours nor among the recent runs);
    - `latest`: each one's last run by name (`{status, started, run_id, last_success, failures}`;
      `failures`: how many of the recent runs failed in a row).

    Runs are matched to a Pipeline by the name their run IDs begin with (`run_slug`). When the
    instance cannot count runs, only the recent runs count.
    """
    definitions = _list_pipelines(instance, viewer=viewer) if definitions is None else definitions
    try:
        runs = (_get_runs(instance, MAX_RECENT_READ, viewer=viewer) if definitions else []) if runs is None else runs
    except Exception:
        runs = []
    if activity is None and definitions:
        now = now or datetime.now(timezone.utc)
        try:
            activity = _get_run_activity(instance, now - timedelta(hours=HISTORY_HOURS))
        except Exception:
            activity = None

    ### The recent runs (newest first): their statuses account for stopped workers.
    known_statuses = {}
    recent: Dict[str, Dict[str, Any]] = {}
    streaks: Dict[str, int] = {}
    for run in runs:
        record = run.get('run', {}) or {}
        status = run.get('status', None)
        known_statuses[record.get('run_id', None)] = status
        name = run_pipeline_name(run, definitions)
        if not name:
            continue
        item = recent.setdefault(name, {
            'status': status, 'started': record.get('started', None),
            'run_id': record.get('run_id', None), 'last_success': None,
        })
        state = run_state(status)
        if state == 'succeeded' and item['last_success'] is None:
            item['last_success'] = record.get('started', None)
        if state == 'failed' and item['last_success'] is None:
            streaks[name] = streaks.get(name, 0) + 1

    latest: Dict[str, Dict[str, Any]] = {}
    names = {}
    for name in definitions:
        names.setdefault(run_slug(name), name)
    for entry in (activity or {}).get('names', None) or []:
        name = names.get(entry.get('name', None), None)
        run = entry.get('latest', None) or {}
        if not name or name in latest:
            continue
        latest[name] = {
            'status': known_statuses.get(run.get('run_id', None), None) or run.get('status', None),
            'started': run.get('started', None),
            'run_id': run.get('run_id', None),
            'last_success': (entry.get('last_success', None) or {}).get('started', None),
        }
    ### Pipelines not run within the window keep their latest recent run.
    for name, item in recent.items():
        latest.setdefault(name, item)
    for name, item in latest.items():
        item['failures'] = streaks.get(name, None)

    states = {state: 0 for state, _ in PIPELINE_STATES}
    for name in definitions:
        states[run_state((latest.get(name, None) or {}).get('status', None))] += 1
    return {'count': len(definitions), 'states': states, 'latest': latest}


def job_state(job: Any) -> str:
    """
    A job's state for the Jobs tile, as the Jobs page's `?status=` filter sees it
    (`meerschaum.api.dash.jobs.job_filter_state`), so a count opens exactly those jobs; else
    `basic_job_state()`.
    """
    states = {state for state, _ in JOB_STATES}
    try:
        from meerschaum.api.dash.jobs import job_filter_state
    except ImportError:
        job_filter_state = None
    if job_filter_state is not None:
        try:
            state = job_filter_state(job)
        except Exception:
            state = None
        if state in states:
            return state
    return basic_job_state(job)


def basic_job_state(job: Any) -> str:
    """
    A job's state from its health (`job.health['state']`) when stalled or failing, else
    `running`, `paused`, `failing` (it stopped with a failure) or `stopped`.
    """
    health = None
    try:
        health = getattr(job, 'health', None)
    except Exception:
        health = None
    state = health.get('state', None) if isinstance(health, dict) else None
    if state in ('stalled', 'failing'):
        return state
    status = str(getattr(job, 'status', '') or '')
    if status == 'running':
        return 'running'
    if status == 'paused':
        return 'paused'
    try:
        result = job.result
    except Exception:
        result = None
    if isinstance(result, (tuple, list)) and result and result[0] is False:
        return 'failing'
    return 'stopped'


def _is_automatic_job(job: Any) -> bool:
    try:
        from meerschaum.api.dash.jobs import is_automatic_job
        return bool(is_automatic_job(job))
    except Exception:
        return str(getattr(job, 'name', '')).startswith('execute-')


def _executor_keys() -> Optional[str]:
    try:
        from meerschaum.jobs import get_executor_keys_from_context
        return get_executor_keys_from_context()
    except Exception:
        return None


def next_run(job: Any) -> Optional[str]:
    """When a running job's next lap is due (ISO-8601 UTC, `job.health['next_run']`), else `None`."""
    if str(getattr(job, 'status', '') or '') != 'running':
        return None
    try:
        health = getattr(job, 'health', None)
    except Exception:
        return None
    when = health.get('next_run', None) if isinstance(health, dict) else None
    return str(when) if when and parse_timestamp(when) is not None else None


def list_jobs(viewer: Any) -> Dict[str, Any]:
    """The jobs the viewer may see, console runs (`execute-...`) included."""
    from meerschaum.api.dash import access
    executor_keys = _executor_keys()
    if executor_keys in (None, 'local', 'systemd'):
        ### The Jobs page's own listing: one batched `systemctl show` instead of a few per job.
        from meerschaum.api.dash.jobs import get_job_snapshots
        listed = get_job_snapshots()
    else:
        from meerschaum.jobs import get_jobs
        listed = get_jobs(executor_keys=executor_keys, include_hidden=False)
    return access.filter_jobs(viewer, listed or {})


def jobs_summary(viewer: Any = None, jobs: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    The jobs the Jobs page lists for the viewer: `total`, `counts` by state, `next_runs` (the
    `MAX_NEXT_RUNS` soonest laps of the jobs waiting for one, `{name, when}`) and the `jobs`
    themselves by name.
    """
    from meerschaum.api.dash import access
    if jobs is None:
        jobs = list_jobs(viewer if viewer is not None else access.current_viewer())
    jobs = {str(name): job for name, job in jobs.items() if not _is_automatic_job(job)}
    counts = {state: 0 for state, _ in JOB_STATES}
    upcoming = []
    for name, job in jobs.items():
        state = job_state(job)
        counts[state] = counts.get(state, 0) + 1
        when = next_run(job)
        if when:
            upcoming.append({'name': name, 'when': when})
    upcoming.sort(key=lambda item: (parse_timestamp(item['when']), item['name']))
    return {
        'total': len(jobs),
        'counts': counts,
        'next_runs': upcoming[:MAX_NEXT_RUNS],
        'jobs': jobs,
    }


def recent_runs(instance: Any, limit: int = MAX_RUNS, viewer: Any = None, definitions=None, runs=None) -> List[Dict[str, Any]]:
    """
    The latest run of each Pipeline (or set of pipes) the instance ran recently, newest first, so
    a job syncing every minute takes one row: each `{run_id, status, started, duration_seconds,
    counts, targets, pipeline}`. Only runs with a pipe `viewer` (by default the request's) may
    see, the other pipes anonymized.
    """
    runs = _get_runs(instance, MAX_RECENT_READ, viewer=viewer) if runs is None else runs
    try:
        definitions = _list_pipelines(instance, viewer=viewer) if definitions is None else definitions
    except Exception:
        definitions = {}
    latest: Dict[Any, Dict[str, Any]] = {}
    for run in sorted(runs, key=lambda run: str((run.get('run') or {}).get('started') or ''), reverse=True):
        record = run.get('run', {}) or {}
        pipeline = run_pipeline_name(run, definitions)
        targets = list(record.get('targets', None) or [])
        latest.setdefault(('pipeline', pipeline) if pipeline else ('pipes', tuple(sorted(targets))), {
            'run_id': record.get('run_id', None),
            'status': run.get('status', None),
            'started': record.get('started', None),
            'duration_seconds': run.get('duration_seconds', None),
            'counts': run.get('counts', None) or {},
            'targets': targets,
            'pipeline': pipeline,
        })
    return list(latest.values())[:limit]


# ------------------------------------------------------------------------------------------------
# One read of everything
# ------------------------------------------------------------------------------------------------

def read_all(instance: Any, reads: Dict[str, Callable[[], Any]]) -> Dict[str, Any]:
    """
    The result of every read by its name, or the exception it raised. They run at once (an engine
    read opens its own session, which takes longer than its query), unless the instance's
    connector allows one at a time.
    """
    def _read(name: str) -> Any:
        try:
            return reads[name]()
        except Exception as e:
            return e

    if len(reads) < 2 or not getattr(instance, 'IS_THREAD_SAFE', False):
        return {name: _read(name) for name in reads}
    from concurrent.futures import ThreadPoolExecutor
    from contextvars import copy_context
    with ThreadPoolExecutor(max_workers=min(READ_WORKERS, len(reads)), thread_name_prefix='overview') as pool:
        ### Each read sees the callback's request (its session), as it would in this thread.
        futures = {name: pool.submit(copy_context().run, _read, name) for name in reads}
        return {name: future.result() for name, future in futures.items()}


def parse_timestamp(text: Any) -> Optional[datetime]:
    """An ISO-8601 timestamp as an aware UTC `datetime` (`None` if it cannot be parsed)."""
    if not text:
        return None
    if isinstance(text, datetime):
        moment = text
    else:
        try:
            moment = datetime.fromisoformat(str(text).replace('Z', '+00:00'))
        except ValueError:
            return None
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


def time_ago(text: Any, now: Optional[datetime] = None) -> str:
    """`just now`, `5 min ago`, `3 h ago`, `2 d ago`, else the date."""
    moment = parse_timestamp(text)
    if moment is None:
        return ''
    now = now or datetime.now(timezone.utc)
    seconds = (now - moment).total_seconds()
    if seconds < 60:
        return 'just now'
    if seconds < 3600:
        return f"{int(seconds // 60)} min ago"
    if seconds < 86400:
        return f"{int(seconds // 3600)} h ago"
    if seconds < 30 * 86400:
        return f"{int(seconds // 86400)} d ago"
    return moment.strftime('%Y-%m-%d')


def time_until(text: Any, now: Optional[datetime] = None) -> str:
    """`in 30 s`, `in 5 min`, `in 3 h`, `in 2 d`, else the date; `due` once the time has passed."""
    moment = parse_timestamp(text)
    if moment is None:
        return ''
    now = now or datetime.now(timezone.utc)
    seconds = (moment - now).total_seconds()
    if seconds <= 0:
        return 'due'
    if seconds < 60:
        return f"in {int(seconds)} s"
    if seconds < 3600:
        return f"in {int(seconds // 60)} min"
    if seconds < 86400:
        return f"in {int(seconds // 3600)} h"
    if seconds < 30 * 86400:
        return f"in {int(seconds // 86400)} d"
    return moment.strftime('%Y-%m-%d')


def format_duration(seconds: Any) -> str:
    """`0.4 s`, `12 s`, `3 min`, `2 h 5 min`."""
    try:
        seconds = float(seconds)
    except (TypeError, ValueError):
        return ''
    if seconds < 10:
        return f"{seconds:.1f} s"
    if seconds < 60:
        return f"{int(seconds)} s"
    if seconds < 3600:
        return f"{int(seconds // 60)} min"
    return f"{int(seconds // 3600)} h {int(seconds % 3600 // 60)} min"


def counts_text(counts: Dict[str, Any]) -> str:
    """`2 succeeded · 1 failed`: the non-zero counts in plain words."""
    parts = []
    for key, value in (counts or {}).items():
        try:
            number = int(value)
        except (TypeError, ValueError):
            continue
        if number:
            parts.append(f"{number} {str(key).replace('_', ' ')}")
    return ' · '.join(parts)


def with_query(path: str, **query: Any) -> str:
    """`path` with the given (non-empty) query parameters."""
    query = {key: value for key, value in query.items() if value}
    return path + (('?' + urlencode(query)) if query else '')


def sentence(text: str) -> str:
    """A text with its first letter in upper case: a table's cell reads `Just now`."""
    return text[:1].upper() + text[1:]


def exact_time(value: Any) -> Optional[str]:
    """The full time behind a relative one (its `title`)."""
    moment = parse_timestamp(value)
    return moment.astimezone(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC') if moment is not None else None


# ------------------------------------------------------------------------------------------------
# Components
# ------------------------------------------------------------------------------------------------

def pipe_link(ref: str) -> Any:
    """`Pipe('ck', 'mk', 'lk')`, colored, linked to the pipe's page (a hidden pipe: no link)."""
    from meerschaum.api.dash.engine import pipe_href, is_hidden_ref
    from meerschaum.api.dash.performance import pipe_title
    if is_hidden_ref(ref) or str(ref).count('|') < 3:
        return pipe_title(ref)
    return dcc.Link(pipe_title(ref), href=pipe_href(ref), className='console-name-link')


def pipeline_link(name: str, run_id: Optional[str] = None, instance_query: Optional[str] = None) -> Any:
    """`Pipeline('name')`, colored, linked to its page (on one of its runs)."""
    from meerschaum.api.dash.pipeline_management import pipeline_title
    return dcc.Link(
        pipeline_title(name),
        href=with_query('/dash/pipelines/' + quote(str(name), safe=''), run_id=run_id, instance=instance_query),
        className='console-name-link',
    )


def job_link(name: str) -> Any:
    """A job's name, linked to its page."""
    return html.Span(
        ['Job ', dcc.Link(str(name), href='/dash/jobs/' + quote(str(name), safe=''))],
        className='overview-job',
    )


def _panel(key: str, title: str, total: Any, href: str, states: List[Any], action: Any = None) -> Any:
    """
    A panel: how many there are, and how many in each state (`[(state, label, count, href)]`),
    each linked to the page that lists them. A state without any is left out.
    """
    return html.Section([
        html.H2(dcc.Link([
            html.Span(f'{total:,}', className='overview-total', id=f'overview-{key}-total'), title,
        ], href=href)),
        html.Ul([
            html.Li(
                dcc.Link(ui.status(state, f'{count:,} {label.lower()}'), href=link)
                if link else ui.status(state, f'{count:,} {label.lower()}'),
                id=f'overview-{key}-{state}',
            )
            for state, label, count, link in states if count
        ], className='overview-states'),
        action,
    ], className='mrsm-panel overview-panel', id=f'overview-{key}')


def build_pipes_panel(summary: Dict[str, Any], instance_query: Optional[str] = None) -> Any:
    """Pipes by sync status, each linked to the Pipes page filtered by it."""
    return _panel('pipes', 'Pipes', summary['total'], with_query('/dash/pipes', instance=instance_query), [
        (state, label, summary[state],
         with_query('/dash/pipes', status=state, instance=instance_query) if state != 'unrecorded' else None)
        for state, label in PIPE_STATES
    ])


def build_pipelines_panel(summary: Dict[str, Any], instance_query: Optional[str] = None) -> Any:
    """Pipelines by their last run's status."""
    href = with_query('/dash/pipelines', instance=instance_query)
    return _panel('pipelines', 'Pipelines', summary['count'], href, [
        (state, label, summary['states'].get(state, 0), None) for state, label in PIPELINE_STATES
    ], None if summary['count'] else dcc.Link(
        'New pipeline', href='/dash/pipelines/new', id='overview-new-pipeline',
    ))


def build_jobs_panel(summary: Dict[str, Any]) -> Any:
    """Jobs by state, each linked to the Jobs page filtered by it."""
    return _panel('jobs', 'Jobs', summary['total'], '/dash/jobs', [
        (state, label, summary['counts'].get(state, 0), with_query('/dash/jobs', status=state))
        for state, label in JOB_STATES
    ])


def build_runs(runs: List[Dict[str, Any]], instance_query: Optional[str] = None) -> Any:
    """Recent runs: how each ended, what ran (a Pipeline or its pipes), when and how long."""
    rows = []
    for run in runs:
        targets = run['targets']
        if run['pipeline']:
            what = pipeline_link(run['pipeline'], run['run_id'], instance_query)
        elif len(targets) == 1:
            what = pipe_link(targets[0])
        else:
            what = html.Details([
                html.Summary(f'{len(targets):,} pipes'),
                html.Ul([html.Li(pipe_link(ref)) for ref in targets]),
            ], className='overview-details', **{'data-open-key': 'run:' + '|'.join(sorted(targets))[:200]})
        rows.append(html.Tr([
            html.Td(ui.status(run['status']), className='overview-state'),
            html.Td(what, className='overview-what'),
            html.Td(counts_text(run['counts']), **{'data-label': 'Pipes'}),
            html.Td(sentence(time_ago(run['started'])), title=exact_time(run['started']), **{'data-label': 'Started'}),
            html.Td(format_duration(run['duration_seconds']) or '—', className='mrsm-num',
                    **{'data-label': 'Duration'}),
        ], key=str(run['run_id'])))
    return ui.section('Recent runs', ui.table(
        ['Result', 'Name', 'Pipes', 'Started', html.Th('Duration', className='mrsm-num')],
        rows, id='overview-runs-list', className='overview-runs',
    ) if rows else html.P('No runs yet', className='mrsm-panel overview-none'), id='overview-runs')


def build_activity(data: Dict[str, Any], instance_query: Optional[str] = None) -> Any:
    """
    The last day's syncs: how many, how many failed and the rows they changed, over a bar per
    hour (drawn in CSS: they follow the theme, and the page loads no chart library).
    """
    summary, series = data.get('summary') or {}, data.get('series') or []
    peak = max([int(item.get('syncs') or 0) for item in series] + [1])
    bars = []
    for item in series:
        failed, syncs = int(item.get('failed') or 0), int(item.get('syncs') or 0)
        moment = parse_timestamp(item.get('ts'))
        bars.append(html.Span([
            html.Span(className=f'overview-hour-{state}', style={'height': f'{100 * count / peak:.1f}%'})
            for state, count in (('failed', failed), ('ok', syncs - failed)) if count
        ], className='overview-hour', title=(
            (moment.strftime('%H:%M UTC') + ': ' if moment is not None else '')
            + f"{syncs:,} sync{'' if syncs == 1 else 's'}" + (f', {failed:,} failed' if failed else '')
        )))
    syncs, failed, changed = (int(summary.get(key) or 0) for key in ('syncs', 'failed', 'rows'))
    return ui.section(
        f'Last {HISTORY_HOURS} hours',
        html.Div([
            html.Dl([
                html.Div([html.Dt(label), html.Dd(f'{value:,}')], id=f'overview-activity-{key}')
                for key, label, value in (
                    ('syncs', 'Syncs', syncs), ('failed', 'Failed', failed), ('rows', 'Rows affected', changed),
                )
            ]),
            html.Div(bars, className='overview-hours', role='img', id='overview-hours', **{
                'aria-label': f'Syncs per hour over the last {HISTORY_HOURS} hours, at most {peak:,}',
            }),
            html.Div([html.Span(f'{HISTORY_HOURS} h ago'), html.Span('Now')],
                     className='overview-axis', **{'aria-hidden': 'true'}),
        ], className='mrsm-panel overview-activity'),
        actions=dcc.Link('Performance', href=with_query('/dash/performance', instance=instance_query)),
        id='overview-activity',
    )


def build_next_runs(next_runs: List[Dict[str, Any]], now: Optional[datetime] = None) -> Any:
    """Next runs: the jobs waiting for their next lap, soonest first."""
    return ui.section('Next runs', html.Ul([
        html.Li([
            dcc.Link(item['name'], href='/dash/jobs/' + quote(str(item['name']), safe='')),
            html.Span(time_until(item['when'], now), title=exact_time(item['when'])),
        ])
        for item in next_runs
    ], className='mrsm-panel overview-next', id='overview-next-runs'))


def build_error(message: str) -> Any:
    """A part that could not be read (credentials in the message masked)."""
    from meerschaum.utils.misc import remove_ansi
    from meerschaum.api.dash.connector_listing import mask_text
    return dbc.Alert(mask_text(remove_ansi(str(message))), color='danger', class_name='overview-error-alert')
