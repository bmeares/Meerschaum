#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The console's Jobs page: the table of the jobs and of the runs (a group per state, failed jobs
first, each with its status, its last and next run, its command and, when it fails, why), one
job's page and the job cards (the Terminal page's Jobs button). The New job form is in
`job_form.py`, the logs in `job_logs.py`.

The page reads every job from one listing (`get_job_snapshots()`: `meerschaum._core`'s
`jobs_get_summaries`, one batched `systemctl show` for the `systemd` jobs) instead of asking
each job for its status, health and times, which cost a few `systemctl` calls per job and value.
"""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone

from meerschaum.utils.typing import List, Dict, Any, Optional, Tuple, WebState
from meerschaum.utils.packages import attempt_import, import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.jobs import (
    get_jobs,
    get_executor_keys_from_context,
    Job,
)
from meerschaum.api.dash import ui
from meerschaum.api.dash.components import build_icon
from meerschaum.api.dash.job_logs import JOB_LOGS_REFRESH_MS, build_log_viewer, job_error
dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(), import_dcc()

EXECUTOR_KEYS: str = get_executor_keys_from_context()

#: The executor of the jobs the console creates (New job): the context's executor when it is one
#: the Jobs page lists and manages (`local` or `systemd`), else `local`.
CONSOLE_EXECUTOR_KEYS: str = EXECUTOR_KEYS if EXECUTOR_KEYS in ('local', 'systemd') else 'local'

#: Past this many jobs the Jobs tab has a filter box.
JOBS_FILTER_THRESHOLD: int = 8

#: How often (ms) the Jobs page refreshes its jobs' statuses and Last Run times.
JOBS_REFRESH_MS: int = 15000

def is_automatic_job(job):
    """Explicit worker metadata takes precedence; support pre-rc6 execution workers."""
    try:
        properties = (job.daemon.properties if hasattr(job, 'daemon')
                      else job.get_daemon_properties())
        metadata = properties.get('mrsm_execution', {})
    except Exception:
        metadata = {}
    metadata = metadata if isinstance(metadata, dict) else {}
    kind = metadata.get('kind')
    return kind == 'temporary_execution' if kind else getattr(job, 'name', '').startswith('execute-')


def job_visible_to_session(job, session_id):
    """
    Whether the session's viewer may see a job (`meerschaum.jobs.can_see_job`): a job
    started through the API or the console is its team's (a console run is private to its owner,
    the team's managers and administrators); a local job is Everyone's.
    """
    from meerschaum.api import no_auth
    from meerschaum.api.dash.access import resolve_viewer
    if no_auth:
        return True
    viewer = resolve_viewer(session_id=(str(session_id) if session_id else None))
    if not viewer.signed_in:
        return False
    if viewer.is_admin:
        return True
    if not viewer.can('jobs:read'):
        return False
    from meerschaum.jobs import can_see_job
    try:
        return bool(can_see_job(viewer, job))
    except Exception:
        return False


def jobs_route_group_allowed() -> bool:
    """Whether `api:permissions:routes` serves the `jobs` route group (job changes need it)."""
    from meerschaum.api import route_group_is_allowed
    return route_group_is_allowed('jobs')


#: The permission each job control needs.
JOB_ACTION_PERMISSIONS: Dict[str, Tuple[str, ...]] = {
    'start': ('jobs:execute',),
    'pause': ('jobs:pause',),
    'stop': ('jobs:stop',),
    'restart': ('jobs:stop', 'jobs:execute'),
    'delete': ('jobs:delete',),
    'retain': ('jobs:write',),
    'logs': ('logs:read',),
    'create': ('jobs:write', 'actions:execute'),
}


def job_rights(viewer: Any = None) -> Dict[str, bool]:
    """
    What the viewer may do with the jobs they see: `start`, `pause`, `stop`, `restart`,
    `delete`, `retain` (Keep as job), `logs` and `create` (New job), from their permissions,
    on a server that serves the `jobs` routes.
    """
    from meerschaum.api.dash.access import current_viewer
    viewer = viewer if viewer is not None else current_viewer()
    allowed = jobs_route_group_allowed()
    return {
        action: bool(
            (viewer.no_auth or viewer.signed_in)
            and all(viewer.can(permission) for permission in permissions)
            and (allowed or action == 'logs')
        )
        for action, permissions in JOB_ACTION_PERMISSIONS.items()
    }


def may_manage_jobs(session_id: Optional[str]) -> bool:
    """
    Whether a session may control jobs from the console at all (start, stop, pause, delete or
    create one: the job permissions) on a server that serves the `jobs` routes.
    """
    from meerschaum.api.dash.access import resolve_viewer
    rights = job_rights(resolve_viewer(session_id=(str(session_id) if session_id else None)))
    return any(value for key, value in rights.items() if key != 'logs')


def get_jobs_cards(state: WebState):
    """
    Build cards and alerts lists for jobs (the web terminal page's Jobs button): the jobs the
    session's viewer may see.
    """
    jobs = (
        get_job_snapshots()
        if EXECUTOR_KEYS in ('local', 'systemd')
        else get_jobs(executor_keys=EXECUTOR_KEYS, include_hidden=False)
    )
    session_id = state['session-store.data'].get('session-id', None)
    is_authenticated = may_manage_jobs(session_id) or job_rights().get('logs', False)

    cards = []

    for name, job in jobs.items():
        if is_automatic_job(job) or not job_visible_to_session(job, session_id):
            continue
        cards.append(build_job_card(job, authenticated=is_authenticated))

    return cards, []


########################################################################################
# One listing of every job (with its state) for the page's callbacks.
########################################################################################

def _parse_dt(value: Any) -> Optional[datetime]:
    """`Job.began` and friends: `datetime.fromisoformat()` of the native text (or `None`)."""
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value))
    except ValueError:
        return None


class JobSnapshot:
    """
    A job as one listing saw it (`meerschaum._core.jobs_get_summaries`): its name, executor,
    command, status, PID, result, health, times and properties, read in one pass. It answers
    what the page's helpers ask a `Job` (`status`, `sysargs`, `label`, `health`, `result`,
    `began`, `get_daemon_properties()`, ...) without another read; to act on the job (start,
    stop, logs), open it with `meerschaum.api.dash._support.get_job`.
    """

    __slots__ = (
        'name', 'executor_keys', 'sysargs', 'label', 'status', 'pid', 'result', 'restart',
        'health', 'began', 'ended', 'paused', 'stop_time', '_properties',
    )

    def __init__(self, row: Dict[str, Any]):
        self.name = str(row.get('name', ''))
        self.executor_keys = str(row.get('executor_keys') or 'local')
        self.sysargs = [str(arg) for arg in (row.get('sysargs') or [])]
        self.label = str(row.get('label') or ' '.join(self.sysargs))
        self.status = str(row.get('status') or 'stopped')
        self.pid = row.get('pid')
        result = row.get('result') or (False, 'No result available.')
        self.result = (bool(result[0]), str(result[1])) if len(result) == 2 else (False, '')
        self.restart = bool(row.get('restart'))
        self.health = row.get('health') if isinstance(row.get('health'), dict) else None
        self.began = _parse_dt(row.get('began'))
        self.ended = _parse_dt(row.get('ended'))
        self.paused = _parse_dt(row.get('paused'))
        self.stop_time = _parse_dt(row.get('stop_time'))
        properties = row.get('properties')
        self._properties = properties if isinstance(properties, dict) else {}

    def get_daemon_properties(self) -> Dict[str, Any]:
        """The daemon's properties as the listing read them."""
        return self._properties

    def exists(self) -> bool:
        """A listed job exists (as of the listing)."""
        return True

    def __repr__(self) -> str:
        return f"JobSnapshot({self.name!r}, {self.status!r})"


#: How long (seconds) one listing answers the page's callbacks: a page load and the refreshes
#: of every open tab within this window share it.
SNAPSHOT_MAX_AGE_SECONDS: float = 2.0

_snapshot_lock = threading.Lock()
_snapshot_cache: Dict[str, Any] = {}


def get_job_snapshots(max_age: Optional[float] = None) -> Dict[str, JobSnapshot]:
    """
    Every job the Jobs page lists (`local`, and the `systemd` jobs on a `systemd` host; hidden
    ones aside), by name, with its state: read at most `max_age` seconds ago
    (`SNAPSHOT_MAX_AGE_SECONDS` by default). Concurrent callers share one read.
    """
    max_age = SNAPSHOT_MAX_AGE_SECONDS if max_age is None else max_age
    with _snapshot_lock:
        cached = _snapshot_cache.get('jobs')
        if cached is not None and (time.monotonic() - cached[0]) <= max_age:
            return dict(cached[1])
        from meerschaum.jobs import _native
        rows = _native.core().jobs_get_summaries(False)
        snapshots = {}
        for row in rows:
            snapshot = JobSnapshot(row)
            snapshots[snapshot.name] = snapshot
        _snapshot_cache['jobs'] = (time.monotonic(), snapshots)
        return dict(snapshots)


def invalidate_job_snapshots() -> None:
    """Forget the last listing (a job was started, stopped, created or deleted)."""
    with _snapshot_lock:
        _snapshot_cache.pop('jobs', None)


def build_archived_run_row(record: Dict[str, Any], now: Optional[datetime] = None) -> Any:
    """
    A run whose output has expired, as a row of the Runs table: its result, when it ended and its
    command, with the identity the server retains (it has no logs and no actions).
    """
    from urllib.parse import urlencode
    metadata = record.get('metadata', {})
    execution = metadata.get('daemon', {}).get('properties', {}).get('mrsm_execution', {})
    execution = execution if isinstance(execution, dict) else {}
    pipeline = execution.get('pipeline') or {}
    result = metadata.get('result')
    succeeded = bool(result[0]) if isinstance(result, (list, tuple)) and result else None
    ended = record.get('ended', '')
    pipeline_link = (
        html.A(pipeline['name'], href='/dash/pipelines?' + urlencode({
            'pipeline': pipeline['name'], 'instance': pipeline.get('registry', ''),
        }))
        if isinstance(pipeline, dict) and pipeline.get('name') else None
    )
    details = {'run': execution.get('run_id', 'legacy'), 'result': result, 'pipeline': pipeline}
    return _table_row(
        [
            html.Span(record['name'], className='job-run-name'),
            ui.status(
                'none' if succeeded is None else ('succeeded' if succeeded else 'failed'),
                'Unknown' if succeeded is None else None,
            ),
            html.Span(ui.sentence(time_ago(ended, now=now)), title=_stamp(ended), className='job-last-run'),
            None,
            html.Div([
                html.Code(' '.join(str(arg) for arg in metadata.get('sysargs') or []), className='job-command'),
                html.Details([
                    html.Summary('Details'),
                    pipeline_link,
                    html.Pre(json.dumps(details, indent=2)),
                ]),
            ]),
            None,
            None,
        ],
        className='job-row job-group-archived',
    )


########################################################################################
# Status and Last Run.
########################################################################################

def job_health(job: Optional[Job]) -> Optional[Dict[str, Any]]:
    """
    The job's health (`job.health`: `state`, `last_success`, `last_lap`, `consecutive_failures`,
    `expected_interval_seconds`, `message`), or `None` when the job does not report one.
    """
    if job is None:
        return None
    try:
        health = getattr(job, 'health', None)
        if callable(health):
            health = health()
    except Exception:
        return None
    return health if isinstance(health, dict) else None


def _parse_ts(value: Any) -> Optional[datetime]:
    """An aware UTC datetime from an ISO-8601 string or a datetime (naive means UTC)."""
    if value is None or value == '':
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def time_ago(value: Any, now: Optional[datetime] = None) -> str:
    """`just now`, `2 min ago`, `3 h ago`, `1 day ago`, `12 days ago` (empty when unknown)."""
    ts = _parse_ts(value)
    if ts is None:
        return ''
    now = _parse_ts(now) or datetime.now(timezone.utc)
    seconds = max((now - ts).total_seconds(), 0)
    if seconds < 45:
        return 'just now'
    minutes = int(round(seconds / 60))
    if minutes < 60:
        return f"{max(minutes, 1)} min ago"
    hours = int(seconds // 3600)
    if hours < 24:
        return f"{hours} h ago"
    days = int(seconds // 86400)
    return f"{days} day{'s' if days != 1 else ''} ago"


def time_until(value: Any, now: Optional[datetime] = None) -> str:
    """`now`, `in 5 min`, `in 3 h`, `in 1 day` (empty when unknown): `time_ago` for a time to come."""
    ts = _parse_ts(value)
    if ts is None:
        return ''
    seconds = (ts - (_parse_ts(now) or datetime.now(timezone.utc))).total_seconds()
    if seconds < 5:
        return 'now'
    if seconds < 60:
        return f"in {int(seconds)} s"
    minutes = int(round(seconds / 60))
    if minutes < 60:
        return f"in {minutes} min"
    hours = int(seconds // 3600)
    if hours < 24:
        return f"in {max(hours, 1)} h"
    days = int(seconds // 86400)
    return f"in {days} day{'s' if days != 1 else ''}"


def _is_sync_job(job: Job) -> bool:
    try:
        sysargs = job.sysargs
    except Exception:
        return False
    return bool(sysargs) and sysargs[0] == 'sync'


#: The single word of each state a job's Status shows.
STATE_LABELS: Dict[str, str] = {
    'running': 'Running',
    'stalled': 'Stalled',
    'failing': 'Failing',
    'paused': 'Paused',
    'stopped': 'Stopped',
    'failed': 'Failed',
    'dne': 'Missing',
}


def job_state(job: Optional[Job], health: Optional[Dict[str, Any]] = None) -> str:
    """
    A job's state: `running`, `stalled` (running, no lap for too long), `failing` (running, its
    laps fail), `paused`, `stopped`, `failed` (stopped after a failure it was not stopped by
    hand) or `dne`. The health (`job.health`) is read when not given.
    """
    if job is None:
        return 'dne'
    status = job.status
    health = health if health is not None else job_health(job)
    health = health or {}
    state = str(health.get('state') or '')
    try:
        failures = int(health.get('consecutive_failures') or 0)
    except (TypeError, ValueError):
        failures = 0
    if status == 'running':
        if state == 'stalled':
            return 'stalled'
        if state == 'failing' or failures > 0:
            return 'failing'
        return 'running'
    if status == 'paused':
        return 'paused'

    ### A stopped job's health counts failed laps, not how its one run ended: a job that ended
    ### with a failure (and was not stopped by hand) failed too.
    failed = state == 'failing' or failures > 0
    if not failed:
        try:
            result = job.result
            failed = (
                isinstance(result, (tuple, list))
                and len(result) > 0
                and result[0] is False
                and job.stop_time is None
            )
        except Exception:
            failed = False
    return 'failed' if failed else 'stopped'


def job_status_summary(
    job: Optional[Job],
    health: Optional[Dict[str, Any]] = None,
) -> Tuple[str, str]:
    """
    Return `(state, word)` for a job's Status: the state (`job_state`) names its color, the word
    is what the page shows (`Running`, `Stalled`, `Failing`, `Paused`, `Stopped`, `Failed`).
    When it last ran is `job_last_run`.
    """
    state = job_state(job, health)
    return state, STATE_LABELS.get(state, state.capitalize())


def _stamp(value: Any) -> str:
    ts = _parse_ts(value)
    return ts.strftime('%Y-%m-%d %H:%M UTC') if ts is not None else ''


def job_last_run(
    job: Optional[Job],
    health: Optional[Dict[str, Any]] = None,
    now: Optional[datetime] = None,
) -> Tuple[str, str]:
    """
    Return `(text, title)` for a job's Last Run: when its last lap ended (a job that repeats:
    `--loop`, `-s`, `--listen`), else when its run ended, or began while it runs (`2 min ago`;
    `Never` for a job that never ran). The title has the exact times, the last good one when the
    last runs failed, and how many failed in a row.
    """
    if job is None:
        return '', ''
    health = health if health is not None else job_health(job)
    health = health or {}
    noun = 'sync' if _is_sync_job(job) else 'run'
    last_lap = health.get('last_lap')
    status = getattr(job, 'status', 'stopped')
    if last_lap:
        when, verb = last_lap, 'ended'
    elif status in ('running', 'paused') and getattr(job, 'began', None):
        when, verb = job.began, 'began'
    elif getattr(job, 'ended', None):
        when, verb = job.ended, 'ended'
    elif getattr(job, 'began', None):
        when, verb = job.began, 'began'
    else:
        return 'Never', ''
    text = ui.sentence(time_ago(when, now=now)) or 'Never'
    lines = [f"Last {noun} {verb} {_stamp(when)}"] if _stamp(when) else []
    last_success = health.get('last_success')
    try:
        failures = int(health.get('consecutive_failures') or 0)
    except (TypeError, ValueError):
        failures = 0
    if failures > 0:
        lines.append(f"{failures} failed {noun}{'s' if failures != 1 else ''} in a row")
        if last_success:
            lines.append(f"Last good {noun} {_stamp(last_success)}")
    return text, '\n'.join(lines)


def job_next_run(
    job: Optional[Job],
    health: Optional[Dict[str, Any]] = None,
    now: Optional[datetime] = None,
) -> Tuple[str, str]:
    """
    Return `(text, title)` for a job's next run: when a running job that repeats (`--loop`, `-s`)
    starts its next lap, empty while a lap runs and for a job that does not repeat.
    """
    if job is None or getattr(job, 'status', None) != 'running':
        return '', ''
    health = health if health is not None else job_health(job)
    next_run = (health or {}).get('next_run')
    return time_until(next_run, now=now), _stamp(next_run)


def job_last_result(
    job: Optional[Job],
    health: Optional[Dict[str, Any]] = None,
    state: Optional[str] = None,
) -> str:
    """
    How a job's last run ended: `succeeded`, `failed` or `''` (it never ran, its first run is
    still going, or it was stopped by hand before it finished).
    """
    if job is None:
        return ''
    health = health if health is not None else job_health(job)
    state = state if state is not None else job_state(job, health)
    if state in ('failing', 'failed'):
        return 'failed'
    if (health or {}).get('last_lap'):
        return 'succeeded'
    if job.status != 'stopped' or getattr(job, 'ended', None) is None:
        return ''
    try:
        return 'succeeded' if job.result[0] else ''
    except Exception:
        return ''


#: The states the Jobs page filters by (`/dash/jobs?status=stalled`, the Overview's Jobs tile).
JOB_FILTER_STATES: Dict[str, str] = {
    'running': 'Running',
    'stalled': 'Stalled',
    'failing': 'Failing',
    'paused': 'Paused',
    'stopped': 'Stopped',
}


def job_filter_state(job: Optional[Job]) -> str:
    """
    A job's state for `?status=`: `running`, `stalled`, `failing` (a running job whose laps fail,
    or a job that stopped with a failure), `paused` or `stopped`.
    """
    state = job_state(job)
    return 'failing' if state == 'failed' else state


#: The groups of the Jobs table, in their order (the Runs tab has Running first: `jobs.css`).
JOB_GROUPS: Tuple[Tuple[str, str], ...] = (
    ('failed', 'Failed'),
    ('running', 'Running'),
    ('paused', 'Paused'),
    ('stopped', 'Stopped'),
)


def job_group(job: Optional[Job]) -> str:
    """`failed`, `running` (also a stalled or failing job: its process runs), `paused` or `stopped`."""
    status = getattr(job, 'status', 'stopped') if job is not None else 'stopped'
    return status if status in ('running', 'paused') else 'failed' if job_state(job) == 'failed' else 'stopped'


def build_status_children(job: Optional[Job]) -> Any:
    """The state of a job card and of a job's page."""
    if job is None:
        return ui.status('none', STATE_LABELS['dne'])
    state, word = job_status_summary(job)
    return ui.status(state, word, className=f'job-state-{state}')


def build_row_status(job: Optional[Job], health: Optional[Dict[str, Any]] = None) -> Tuple[str, str]:
    """`(word, className)` of a table row's status (`ui.status`, which the refresh updates)."""
    state, word = job_status_summary(job, health)
    return word, f"mrsm-status mrsm-status-{ui.state_kind(state)} job-status job-state-{state}"


def build_row_result(result: str) -> Tuple[Any, str]:
    """`(children, className)` of the mark beside a row's last run (`job_last_result`)."""
    if not result:
        return [], 'job-result'
    return (
        [build_icon('check' if result == 'succeeded' else 'x'),
         html.Span(result.capitalize(), className='visually-hidden')],
        f'job-result job-result-{result}',
    )


########################################################################################
# Cards and the table.
########################################################################################

def actions_class_name(job: Optional[Job], variant: str = 'card') -> str:
    """
    The class of a job's actions container: the variant (`card` buttons, a table `row`'s button
    and menu, or a job's `page` header) and the status they were built for (the refresh rebuilds
    them only when it changed).
    """
    status = job.status if job is not None else 'dne'
    base = {'row': 'job-row-actions', 'page': 'job-page-actions'}.get(variant, 'job-card-actions')
    return f"{base} job-actions-{status}"


def build_job_card(
    job: Job,
    authenticated: bool = False,
    include_follow: bool = True,
    rights: Optional[Dict[str, bool]] = None,
):
    """
    Return a card for a given job: its logs menu and controls for an authenticated session,
    each one the viewer's permissions allow (`rights`, by default the request's: `job_rights`).
    """
    rights = (rights if rights is not None else job_rights()) if authenticated else {}
    footer_children = html.Dl(
        build_process_timestamps_children(job),
        id={'type': 'process-timestamps-div', 'index': job.name},
        className='job-facts',
    )
    follow_logs_button = dbc.DropdownMenuItem(
        "Follow logs",
        id={'type': 'follow-logs-button', 'index': job.name},
    )
    view_logs_button = dbc.DropdownMenuItem(
        "View",
        id={'type': 'job-view-logs-button', 'index': job.name},
    )
    download_logs_button = dbc.DropdownMenuItem(
        "Download",
        id={'type': 'job-download-logs-button', 'index': job.name},
    )
    logs_menu_children = (
        [view_logs_button] + ([follow_logs_button] if include_follow else []) + [download_logs_button]
        if rights.get('logs')
        else []
    )
    header_children = [
        html.Div(
            build_status_children(job),
            id={'type': 'manage-job-status-div', 'index': job.name},
            className='job-card-status',
        ),
    ] + ([
        html.Div(
            dbc.DropdownMenu(
                logs_menu_children,
                label="Logs",
                size="sm",
                align_end=True,
                color="secondary",
                class_name='job-logs-menu',
            ),
        ),
    ] if logs_menu_children else [])

    body_children = [
        html.H5(
            html.A(job.name, href=f"/dash/jobs/{job.name}", className='job-name-link console-name-link'),
            className='card-title job-title',
        ),
        html.Div(
            html.Code(
                job.label,
                className='job-command',
                id={'type': 'job-label-p', 'index': job.name},
            ),
            className='job-card-command',
        ),
        html.Div(
            (
                build_manage_job_buttons_div_children(job, rights=rights)
                if authenticated
                else []
            ),
            id={'type': 'manage-job-buttons-div', 'index': job.name},
            className=actions_class_name(job, 'card'),
        ),
        html.Div(id={'type': 'manage-job-alert-div', 'index': job.name}),
        build_delete_job_modal(job),
    ]

    return dbc.Card(
        [
            dbc.CardHeader(header_children, class_name='job-card-header'),
            dbc.CardBody(body_children),
            dbc.CardFooter(footer_children),
        ],
        class_name='job-card',
        id={'type': 'job-card', 'index': job.name},
    )


def row_class_name(job: Optional[Job], gone: bool = False) -> str:
    """A table row's class: its group (`job-group-running`, ... `jobs.css` orders the groups)."""
    return f"job-row job-group-{job_group(job)}" + (' job-row-gone' if gone else '')


def _table_row(cells: List[Any], **kwargs: Any) -> Any:
    """A row of the jobs table: a cell for each column, then the one for its error line."""
    names = ('name', 'status', 'last-run', 'next-run', 'command', 'menu-cell', 'error')
    return html.Tr(
        [html.Td(cell, className=f'job-row-{name}', role='cell') for name, cell in zip(names, cells)],
        role='row',
        **kwargs
    )


def build_job_row(
    job: Job,
    authenticated: bool = False,
    rights: Optional[Dict[str, bool]] = None,
    now: Optional[datetime] = None,
) -> Any:
    """
    Return a row of the jobs table: the job's name (its page, with its logs), its status, its
    last run and how it ended, its next run, its command, the button and menu of its actions and,
    when it fails, the error line of its logs (for a viewer who may read them). The refresh
    updates the row in place (`callbacks/jobs.py`).
    """
    rights = (rights if rights is not None else job_rights()) if authenticated else {}
    health = job_health(job)
    state = job_state(job, health)
    word, status_class = build_row_status(job, health)
    last_run, last_run_title = job_last_run(job, health, now=now)
    next_run, next_run_title = job_next_run(job, health, now=now)
    result, result_class = build_row_result(job_last_result(job, health, state))
    try:
        command = str(job.label).strip()
    except Exception:
        command = ''
    cell_id = lambda kind: {'type': f'job-row-{kind}', 'index': job.name}
    return _table_row(
        [
            html.A(job.name, href=f"/dash/jobs/{job.name}", className='job-name-link console-name-link'),
            html.Span(word, id=cell_id('status'), className=status_class),
            [
                html.Span(last_run, id=cell_id('last-run'), title=last_run_title, className='job-last-run'),
                html.Span(result, id=cell_id('result'), className=result_class),
            ],
            html.Span(next_run, id=cell_id('next-run'), title=next_run_title, className='job-next-run'),
            html.Code(command, className='job-command'),
            html.Div(
                build_job_row_actions(job, rights=rights) if authenticated else [],
                id=cell_id('actions'),
                className=actions_class_name(job, 'row'),
            ),
            html.Span(
                job_error(job, state, health) if rights.get('logs') else '',
                id=cell_id('error'),
                className='job-error',
            ),
        ],
        id={'type': 'job-row', 'index': job.name},
        className=row_class_name(job),
    )


def build_jobs_table(
    jobs: List[Job],
    authenticated: bool = False,
    now: Optional[datetime] = None,
    archived: Optional[List[Any]] = None,
    recent_first: bool = False,
) -> Any:
    """
    The table of the Jobs and Runs tabs: a header row per group (`JOB_GROUPS`, each with its
    count; an empty group is hidden) and a row per job, by name (`recent_first`: the last begun
    first). The rows stay in that order in the document and
    `jobs.css` orders them by their group's class, so the refresh moves a job to another group by
    changing its class. `archived` are the expired runs' rows (`build_archived_run_row`), a group.
    """
    rights = job_rights() if authenticated else {}
    jobs = sorted(jobs, key=lambda job: job.name.lower())
    if recent_first:
        oldest = datetime.min.replace(tzinfo=timezone.utc)
        jobs.sort(key=lambda job: _parse_ts(job.began) or oldest, reverse=True)
    counts = {group: 0 for group, _ in JOB_GROUPS}
    for job in jobs:
        counts[job_group(job)] += 1

    def group_row(group: str, label: str, count: int, **kwargs: Any) -> Any:
        count_id = {'id': {'type': 'jobs-group-count', 'index': group}} if kwargs else {}
        return html.Tr(
            html.Th(
                [
                    html.Span(label, className='jobs-group-label'),
                    html.Span(str(count), className='jobs-group-count', **count_id),
                ],
                colSpan=6,
                role='rowheader',
            ),
            className=group_class_name(group, count),
            role='row',
            **kwargs
        )

    group_rows = [
        group_row(group, label, counts[group], id={'type': 'jobs-group', 'index': group})
        for group, label in JOB_GROUPS
    ]
    if archived:
        group_rows.append(group_row('archived', 'Output expired', len(archived)))
    header = [
        html.Th(label, role='columnheader')
        for label in (
            'Run' if recent_first else 'Job', 'Status', 'Last run', 'Next run', 'Command',
            html.Span('Actions', className='visually-hidden'),
        )
    ]
    return html.Div(
        html.Table(
            [
                html.Thead(html.Tr(header, className='jobs-columns-row', role='row'), role='rowgroup'),
                html.Tbody(
                    group_rows
                    + [
                        build_job_row(job, authenticated=authenticated, rights=rights, now=now)
                        for job in jobs
                    ]
                    + list(archived or []),
                    role='rowgroup',
                ),
            ],
            className='mrsm-table jobs-grid' + (' jobs-grid-runs' if recent_first else ''),
            id='jobs-table',
            role='table',
        ),
        className='mrsm-table-frame jobs-table-frame',
    )


def group_class_name(group: str, count: int) -> str:
    """A group header row's class (`jobs-group-empty` hides it)."""
    return f"jobs-group-row jobs-group-{group}" + ('' if count else ' jobs-group-empty')


def _job_action_specs(job: Job, rights: Optional[Dict[str, bool]] = None) -> List[Tuple[str, str, str]]:
    """
    The `(action, label, color)` of the actions a job's current status allows (not Delete) and
    the viewer may run (`rights`; every one without).
    """
    specs = _status_action_specs(job)
    if rights is None:
        return specs
    return [spec for spec in specs if rights.get(spec[0])]


def _status_action_specs(job: Job) -> List[Tuple[str, str, str]]:
    status = job.status
    specs = []
    if is_automatic_job(job) and status == 'stopped':
        return specs
    if status == 'stopped':
        specs.append(('start', 'Start', 'success'))
    if status == 'paused':
        specs.append(('start', 'Resume', 'success'))
    if status == 'running':
        specs.append(('pause', 'Pause', 'warning'))
    if status in ('running', 'paused'):
        specs.append(('stop', 'Stop', 'danger'))
        specs.append(('restart', 'Restart', 'info'))
    return specs


def build_manage_job_buttons_div_children(job: Job, rights: Optional[Dict[str, bool]] = None):
    """
    Return the children for the manage job buttons div of a card (the controls the viewer may
    use: `rights`, by default the request's).
    """
    if job is None:
        return []
    rights = rights if rights is not None else job_rights()
    buttons = build_manage_job_buttons(job, rights=rights)
    if rights.get('delete'):
        buttons.append(
            dbc.Button(
                'Delete',
                size='sm',
                color='danger',
                outline=True,
                id={'type': 'job-delete-button', 'index': job.name},
                class_name='job-action-button',
            )
        )
    return html.Div(buttons, className='job-actions')


def build_manage_job_buttons(job: Job, rights: Optional[Dict[str, bool]] = None):
    """
    Return the currently available job management buttons for a given Job (besides Delete, see
    `build_manage_job_buttons_div_children`) that the viewer may use.
    """
    if job is None:
        return []
    rights = rights if rights is not None else job_rights()

    buttons = []
    if is_automatic_job(job) and job.status == 'stopped' and rights.get('retain'):
        buttons.append(dbc.Button('Keep as job', size='sm', color='info',
            id={'type': 'retain-run-button', 'index': job.name}, class_name='job-action-button'))
    for action, label, color in _job_action_specs(job, rights=rights):
        buttons.append(
            dbc.Button(
                label,
                size='sm',
                color=color,
                id={'type': 'manage-job-button', 'action': action, 'index': job.name},
                class_name='job-action-button',
            )
        )
    return buttons


def _primary_action(specs: List[Tuple[str, str, str]]) -> Optional[Tuple[str, str, str]]:
    """The one action a row or a page shows as a button: Start or Resume, else Stop."""
    by_action = {spec[0]: spec for spec in specs}
    return by_action.get('start') or by_action.get('stop')


def _menu_items(groups: List[List[Any]]) -> List[Any]:
    """The items of a `⋮` menu, with a line between its groups."""
    items: List[Any] = []
    for group in groups:
        if group and items:
            items.append(dbc.DropdownMenuItem(divider=True))
        items += group
    return items


def build_job_row_actions(job: Optional[Job], rights: Optional[Dict[str, bool]] = None) -> List[Any]:
    """
    The actions of a row of the jobs table the viewer may use: Start, Resume or Stop as a button,
    the rest in its `⋮` menu (the logs, and Delete, which asks first in the page's one dialog).
    One callback handles them for the whole table (`callbacks/jobs.py::jobs_table_action`).
    """
    if job is None:
        return []
    rights = rights if rights is not None else job_rights()
    specs = _job_action_specs(job, rights=rights)
    primary = _primary_action(specs)
    action_id = lambda action: {'type': 'job-row-action', 'action': action, 'index': job.name}
    actions = [
        dbc.DropdownMenuItem(label, id=action_id(action))
        for action, label, _ in specs
        if primary is None or action != primary[0]
    ]
    if is_automatic_job(job) and job.status == 'stopped' and rights.get('retain'):
        actions.append(dbc.DropdownMenuItem('Keep as job', id=action_id('retain')))
    logs = [
        dbc.DropdownMenuItem('View logs', id={'type': 'job-view-logs-button', 'index': job.name}),
        dbc.DropdownMenuItem('Download logs', id={'type': 'job-download-logs-button', 'index': job.name}),
    ] if rights.get('logs') else []
    delete = [
        dbc.DropdownMenuItem('Delete', id=action_id('delete'), class_name='text-danger'),
    ] if rights.get('delete') else []
    items = _menu_items([actions, logs, delete])
    return ([
        dbc.Button(primary[1], id=action_id(primary[0]), size='sm', color='secondary', class_name='job-row-button'),
    ] if primary else []) + ([ui.row_menu(items, 'More actions')] if items else [])


def build_job_page_actions(job: Optional[Job], rights: Optional[Dict[str, bool]] = None) -> List[Any]:
    """The actions in the header of a job's page: its `⋮` menu, then Start, Resume or Stop."""
    if job is None:
        return []
    rights = rights if rights is not None else job_rights()
    specs = _job_action_specs(job, rights=rights)
    primary = _primary_action(specs)
    action_id = lambda action: {'type': 'manage-job-button', 'action': action, 'index': job.name}
    actions = [
        dbc.DropdownMenuItem(label, id=action_id(action))
        for action, label, _ in specs
        if primary is None or action != primary[0]
    ]
    if is_automatic_job(job) and job.status == 'stopped' and rights.get('retain'):
        actions.append(dbc.DropdownMenuItem(
            'Keep as job', id={'type': 'retain-run-button', 'index': job.name},
        ))
    delete = [dbc.DropdownMenuItem(
        'Delete', id={'type': 'job-delete-button', 'index': job.name}, class_name='text-danger',
    )] if rights.get('delete') else []
    items = _menu_items([actions, delete])
    return ([ui.row_menu(items, 'More actions')] if items else []) + ([
        dbc.Button(primary[1], id=action_id(primary[0]), color='primary'),
    ] if primary else [])


def build_job_page(job: Job, rights: Dict[str, bool], logs: Optional[Dict[str, Any]] = None) -> Any:
    """
    One job's page (`/dash/jobs/{name}`): its state and actions, its runs, its command and its
    logs (`logs`: what `callbacks/jobs.py` read for a viewer who may).
    """
    part_id = lambda kind: {'type': kind, 'index': job.name}
    children = [
        html.Div(id=part_id('manage-job-alert-div')),
        html.Div(
            [
                html.Dl(
                    build_process_timestamps_children(job),
                    id=part_id('process-timestamps-div'),
                    className='job-facts',
                ),
                html.Code(job.label, id=part_id('job-label-p'), className='job-command'),
            ],
            className='mrsm-panel job-summary',
        ),
        build_delete_job_modal(job),
        dcc.Interval(id='refresh-jobs-interval', interval=JOBS_REFRESH_MS, n_intervals=0),
    ]
    if logs is not None:
        children += [
            ui.section('Logs', build_log_viewer('job-page-logs-view')),
            dcc.Store(id='job-page-logs-meta', data={key: logs[key] for key in ('job', 'status', 'digest')}),
            dcc.Store(id='job-page-logs-text', data={
                'job': logs['job'], 'text': logs['text'], 'opened': time.time(),
            }),
            dcc.Interval(id='job-page-logs-interval', interval=JOB_LOGS_REFRESH_MS),
            html.Div(id='job-page-logs-dummy', hidden=True),
        ]
    return ui.page(
        job.name,
        children,
        back=(('Runs', '/dash/runs') if is_automatic_job(job) else ('Jobs', '/dash/jobs')),
        meta=html.Div(build_status_children(job), id=part_id('manage-job-status-div')),
        actions=html.Div(
            build_job_page_actions(job, rights=rights),
            id=part_id('manage-job-buttons-div'),
            className=actions_class_name(job, 'page'),
        ),
        class_name='jobs-page',
    )


def build_delete_job_modal(job: Job) -> dbc.Modal:
    """
    Return the confirmation modal for deleting a job: typing the job's name enables Delete.
    """
    return dbc.Modal(
        [
            dbc.ModalHeader(dbc.ModalTitle(["Delete job ", html.B(job.name), "?"])),
            dbc.ModalBody([
                html.Div(id={'type': 'job-delete-alert-div', 'index': job.name}),
                dbc.Label(['Type ', html.Code(job.name), ' to confirm']),
                dbc.Input(
                    id={'type': 'job-delete-name-input', 'index': job.name},
                    placeholder=job.name,
                    autoComplete='off',
                    debounce=False,
                ),
            ]),
            dbc.ModalFooter([
                dbc.Button(
                    "Cancel",
                    color='secondary',
                    id={'type': 'job-delete-cancel-button', 'index': job.name},
                ),
                dbc.Button(
                    "Delete",
                    color='danger',
                    disabled=True,
                    id={'type': 'job-delete-confirm-button', 'index': job.name},
                ),
            ]),
        ],
        is_open=False,
        id={'type': 'job-delete-modal', 'index': job.name},
    )


def build_jobs_delete_modal() -> Any:
    """
    The Jobs table's one delete dialog (a row's menu > Delete opens it for that job): typing the
    job's name enables Delete.
    """
    return html.Div([
        dbc.Modal(
            [
                dbc.ModalHeader(dbc.ModalTitle(id='jobs-delete-title')),
                dbc.ModalBody([
                    html.Div(id='jobs-delete-alert-div'),
                    dbc.Label(id='jobs-delete-label', html_for='jobs-delete-name-input'),
                    dbc.Input(id='jobs-delete-name-input', autoComplete='off', debounce=False),
                ]),
                dbc.ModalFooter([
                    dbc.Button('Cancel', color='secondary', id='jobs-delete-cancel-button'),
                    dbc.Button('Delete', color='danger', disabled=True, id='jobs-delete-confirm-button'),
                ]),
            ],
            id='jobs-delete-modal',
            is_open=False,
        ),
        dcc.Store(id='jobs-delete-target', data=None),
    ])


def build_process_timestamps_children(job: Optional[Job]) -> List[Any]:
    """
    The times of a job's card and page (a `dl`'s terms): when it last ran and runs next, then
    when it began, paused and ended.
    """
    if job is None:
        return []
    facts = [
        ('Last run', *job_last_run(job)),
        ('Next run', *job_next_run(job)),
    ] + [
        (label, _stamp(value), '')
        for label, value in (('Began', job.began), ('Paused', job.paused), ('Ended', job.ended))
    ]
    return [
        html.Div([html.Dt(label), html.Dd(value, title=title or None)])
        for label, value, title in facts
        if value
    ]
