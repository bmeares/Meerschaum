"""Job permissions, one cached listing of job snapshots, and the states and times shown by the console."""

from __future__ import annotations

import threading
import time
from datetime import datetime, timezone

from meerschaum.utils.typing import Dict, Any, Optional, Tuple
from meerschaum.jobs import get_executor_keys_from_context, Job
from meerschaum.api.dash import ui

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


def _viewer_of(session_id: Optional[str]):
    from meerschaum.api.dash import access
    return access.resolve_viewer(session_id=(str(session_id) if session_id else None))


def _signed_in(session_id: Optional[str]) -> bool:
    """Whether the session is a signed-in viewer (or `--no-auth`)."""
    viewer = _viewer_of(session_id)
    return bool(viewer.no_auth or viewer.signed_in)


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
