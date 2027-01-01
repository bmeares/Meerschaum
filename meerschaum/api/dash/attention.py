#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Overview's Needs attention list: every failing pipe, Pipeline and job and every stalled job
the viewer may see, newest failure first, each with its error and one Retry.

One root cause is one row. What failed only because of a failing pipe is listed under that pipe
(`affected`): the pipes the engine did not sync because their parent failed, the Pipelines whose
last run failed on it, and the jobs whose syncs of it fail.

`callbacks/overview.py` starts the retries. The page's `overview-retries` store only says which rows
were retried: every name shown is read, and checked, again here.
"""

from __future__ import annotations

import re
import time
from datetime import datetime, timezone

from meerschaum.utils.typing import Any, Callable, Dict, List, Optional, Tuple
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.api import CHECK_UPDATE

html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc

from meerschaum.api.dash import overview, pipe_refs, ui

#: How many rows the list shows, and how many affected names a row lists.
MAX_ITEMS: int = 8
MAX_AFFECTED: int = 50

#: How long (seconds) a row that was retried stays to show its result.
RESULT_SECONDS: float = 60.0

#: How often (ms) a running retry is checked.
RETRY_REFRESH_MS: int = 2000

#: How long (seconds) a started run may be missing from the jobs before it counts as gone.
RETRY_GRACE_SECONDS: float = 15.0

#: The kind, in a Retry button's id, of the one for every pipe listed.
RETRY_ALL: str = 'all'

#: The most characters of an error a row holds.
MAX_ERROR: int = 4000

#: The kinds of rows: `(kind, singular, plural)`.
KINDS = (('pipe', 'pipe', 'pipes'), ('pipeline', 'Pipeline', 'Pipelines'), ('job', 'job', 'jobs'))

_PIPE_TEXT = re.compile(r"Pipe\(.*\)")
#: The flags that name a pipe, and the part of its `pipe_ref` each one names.
_KEY_FLAGS = {
    '-c': 1, '-C': 1, '--connector-keys': 1, '-m': 2, '-M': 2, '--metric-keys': 2,
    '-l': 3, '-L': 3, '--location-keys': 3,
}
### What an action prints besides its error.
_NOT_AN_ERROR = re.compile(r'^(it took |finished |completed |\W*$)', re.IGNORECASE)


# ------------------------------------------------------------------------------------------------
# What needs attention
# ------------------------------------------------------------------------------------------------

def clean_error(text: Any, anonymize: Optional[Callable[[Any], Any]] = None) -> str:
    """An error as the page may show it: no terminal codes, secrets or names of hidden pipes."""
    from meerschaum.utils.misc import remove_ansi
    from meerschaum.api.dash.connector_listing import mask_text
    text = remove_ansi(str(text or '')).strip()
    if anonymize is not None:
        text = str(anonymize(text))
    return mask_text(text)[:MAX_ERROR]


def first_line(text: str) -> str:
    """The first line of an error that says something: a sync's first failed pipe, if it lists them."""
    lines = [line.strip() for line in str(text or '').splitlines() if line.strip()]
    if 'Failed:' in lines[:-1]:
        return lines[lines.index('Failed:') + 1].removeprefix('- ')
    said = [line for line in lines if not _NOT_AN_ERROR.match(line)]
    if len(said) > 1 and said[0].startswith('No data were fetched for '):
        said = said[1:]
    if len(said) > 1 and said[0].endswith(':'):
        return f'{said[0]} {said[1]}'
    return said[0] if said else lines[0] if lines else ''


def shown_error(item: Dict[str, Any]) -> str:
    """The line of its error a row shows: a pipe's name, which is above it, is left out of it."""
    line = first_line(item['error'])
    if item['kind'] != 'pipe':
        return line
    from meerschaum.api.dash.performance import pipe_label
    label = pipe_label(item['name'])
    shown = line
    for name in (label, f"{label[:-1]}, instance={item['name'].split('|', 1)[0]!r})"):
        rest = shown.removeprefix(name)
        shown = (rest.lstrip(' :') if rest[:1] in (' ', ':') else shown).replace(name, 'this pipe')
    return ui.sentence(shown) if shown != line and shown else line


def held_back(
    nodes: List[Dict[str, Any]],
    statuses: Dict[str, Dict[str, Any]],
) -> Dict[str, Tuple[str, str]]:
    """
    `{pipe_ref: (root_ref, reason)}`: the pipes whose latest stage was not synced because a parent
    failed, with the failing pipe at the root of it. A pipe that synced since, or whose root
    recovered, is not held back any more.
    """
    from meerschaum.api.dash.pipe_refs import ref_label
    waiting: Dict[str, Dict[str, Any]] = {}
    seen = set()
    for node in nodes or []:  # Newest run first.
        ref = str(node.get('pipe_ref') or '')
        if not ref or ref in seen:
            continue
        seen.add(ref)
        status = statuses.get(ref, None) or {}
        if node.get('status') != 'upstream_failed' or overview.is_failing(status):
            continue
        started = overview.parse_timestamp(node.get('run_started'))
        synced = overview.parse_timestamp(status.get('last_success'))
        if synced is None or started is None or synced < started:
            waiting[ref] = node
    if not waiting:
        return {}
    failing = {ref for ref, status in statuses.items() if overview.is_failing(status)}
    ### The engine names the parent as `str(pipe)` does.
    labels = {ref_label(ref): ref for ref in (*waiting, *failing)}

    def _root(ref: str) -> Optional[str]:
        followed = set()
        while ref in waiting and ref not in followed:
            followed.add(ref)
            match = _PIPE_TEXT.search(str(waiting[ref].get('reason') or ''))
            ref = labels.get(match.group(0), '') if match else ''
        return ref if ref in failing else None

    out = {}
    for ref, node in waiting.items():
        root = _root(ref)
        if root:
            out[ref] = (root, str(node.get('reason') or ''))
    return out


def _item(kind: str, name: str, state: str, **fields: Any) -> Dict[str, Any]:
    return {
        'kind': kind, 'name': name, 'state': state, 'label': None, 'error': '', 'failures': None,
        'last_failure': None, 'last_success': None, 'run_id': None, 'retry': None,
        'affected': [], 'note': None, 'attempt': None, **fields,
    }


def _count(value: Any) -> int:
    try:
        return max(int(value or 0), 1)
    except (TypeError, ValueError):
        return 1


def _job_health(job: Any) -> Dict[str, Any]:
    from meerschaum.api.dash.jobs import job_health
    return job_health(job) or {}


def _job_message(job: Any) -> str:
    """Why a job fails: its health while it runs, else the result it ended with."""
    if str(getattr(job, 'status', '')) in ('running', 'paused'):
        return str(_job_health(job).get('message') or '')
    result = getattr(job, 'result', None)
    failed = isinstance(result, (tuple, list)) and len(result) > 1 and result[0] is False
    return str(result[1] or '') if failed else ''


def _synced_pipe(job: Any, message: str, failing: List[str]) -> List[str]:
    """
    The failing pipe a job of one pipe syncs: its result only counts it (`(0 succeeded, 1 failed)`),
    so it is the one its `-c`, `-m` and `-l` name.
    """
    if '(0 succeeded, 1 failed)' not in message:
        return []
    keys: Dict[int, List[str]] = {}
    current = None
    for argument in [str(arg) for arg in (getattr(job, 'sysargs', None) or [])]:
        if argument.startswith('-'):
            current = _KEY_FLAGS.get(argument)
        elif current is not None:
            keys.setdefault(current, []).append(argument)
    found = [
        ref for ref in failing
        if keys and all(ref.split('|')[part] in values for part, values in keys.items())
    ]
    return found if len(found) == 1 else []


def _job_item(name: str, job: Any, state: str, may_read_logs: bool) -> Dict[str, Any]:
    health = _job_health(job)
    ended = getattr(job, 'ended', None)
    when = health.get('last_lap') or (ended.isoformat() if isinstance(ended, datetime) else ended)
    return _item(
        'job', name, state,
        label=('Failed' if state == 'failing' and str(getattr(job, 'status', '')) == 'stopped' else None),
        ### A job's output needs `logs:read`, on the Jobs page too.
        error=(_job_message(job) if may_read_logs else ''),
        failures=(_count(health.get('consecutive_failures')) if state == 'failing' else None),
        last_failure=(when if state == 'failing' else None),
        last_success=health.get('last_success'),
        when=when,
    )


def collect(
    viewer: Any,
    instance: Any,
    registrations: List[Tuple[str, str, Optional[str], Dict[str, Any]]],
    statuses: Dict[str, Dict[str, Any]],
    pipelines: Dict[str, Dict[str, Any]],
    jobs: Dict[str, Any],
    nodes: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """
    Every row, newest failure first, from what the Overview already read: the viewer's
    `registrations`, all `statuses`, the last run of the viewer's Pipelines
    (`overview.pipelines_summary()['latest']`), the viewer's `jobs` and the engine's failed
    `nodes`. A pipe the viewer may not see is never named: what it held back is a row of its own.
    """
    from meerschaum.api.dash.pipe_refs import ref_label
    from meerschaum.api.dash.jobs import job_rights
    visible = {
        pipe_refs.pipe_ref(str(instance), ck, mk, lk)
        for ck, mk, lk, _ in registrations if str(ck) != 'mrsm'
    }
    pipes = {
        ref: _item(
            'pipe', ref, 'failing',
            error=str(status.get('message') or ''),
            failures=_count(status.get('consecutive_failures')),
            last_failure=status.get('last_failure') or status.get('last_attempt'),
            last_success=status.get('last_success'),
        )
        for ref, status in statuses.items()
        if ref in visible and overview.is_failing(status)
    }
    others: List[Dict[str, Any]] = []

    for ref, (root, reason) in held_back(nodes, statuses).items():
        if ref not in visible:
            continue
        if root in pipes:
            pipes[root]['affected'].append({'kind': 'pipe', 'name': ref})
        else:
            others.append(_item(
                'pipe', ref, 'upstream_failed', error=reason,
                last_failure=(statuses.get(root, None) or {}).get('last_failure'),
                last_success=(statuses.get(ref, None) or {}).get('last_success'),
            ))

    failed_in_run: Dict[str, List[str]] = {}
    for node in nodes or []:
        if node.get('status') == 'failed' and node.get('pipe_ref') in pipes:
            failed_in_run.setdefault(str(node.get('run_id')), []).append(str(node['pipe_ref']))

    def _newest(refs: List[str]) -> Dict[str, Any]:
        return max((pipes[ref] for ref in refs), key=lambda item: str(item['last_failure'] or ''))

    for name, run in pipelines.items():
        if overview.run_state(run.get('status')) != 'failed':
            continue
        causes = failed_in_run.get(str(run.get('run_id')), [])
        if causes:
            _newest(causes)['affected'].append(
                {'kind': 'pipeline', 'name': name, 'run_id': run.get('run_id')}
            )
            continue
        others.append(_item(
            'pipeline', name, 'failed', run_id=run.get('run_id'), failures=run.get('failures'),
            last_failure=run.get('started'), last_success=run.get('last_success'),
        ))

    may_read_logs = bool(job_rights(viewer).get('logs', False)) if jobs else False
    failing_by_job: Dict[str, List[str]] = {}
    for ref in pipes:
        name = statuses[ref].get('job')
        if name:
            failing_by_job.setdefault(str(name), []).append(ref)
    labels = {ref_label(ref): ref for ref in pipes} if jobs else {}
    for name, job in jobs.items():
        state = overview.job_state(job)
        if state not in ('failing', 'stalled'):
            continue
        causes: List[str] = []
        if state == 'failing':
            good = overview.parse_timestamp(_job_health(job).get('last_success'))
            message = _job_message(job)
            causes = [
                ref for ref in failing_by_job.get(name, [])
                if good is None or (overview.parse_timestamp(pipes[ref]['last_failure']) or good) >= good
            ] or [
                ### Another sync of the pipe may have failed since: the job's result still names it.
                ref for label, ref in labels.items() if f'- {label}:' in message
            ] or _synced_pipe(job, message, list(pipes))
        if causes:
            _newest(causes)['affected'].append({'kind': 'job', 'name': name})
            continue
        others.append(_job_item(name, job, state, may_read_logs))

    items = [*pipes.values(), *others]
    items.sort(key=_when, reverse=True)
    return items


def failed_pipes(
    viewer: Any,
    instance: Any,
    registrations: List[Tuple[str, str, Optional[str], Dict[str, Any]]],
    statuses: Dict[str, Dict[str, Any]],
    nodes: List[Dict[str, Any]],
    listed: List[str],
) -> Tuple[List[str], List[str]]:
    """
    `(failed, waiting)`: which of the `listed` pipes (`pipe_ref`s, as the browser names them) the
    viewer sees fail by themselves, and the pipes that were not synced because one of them failed.
    """
    listed = set(listed)
    rows = [
        item for item in collect(viewer, instance, registrations, statuses, {}, {}, nodes)
        if item['state'] == 'failing' and item['name'] in listed
    ]
    return (
        [item['name'] for item in rows],
        [entry['name'] for item in rows for entry in item['affected'] if entry['kind'] == 'pipe'],
    )


def read_syncs(instance: Any, since: datetime) -> Tuple[Dict[str, Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Every pipe's sync status and, when one fails, the engine's failed stages since `since`, which
    tell what it held back.
    """
    from meerschaum.api.dash.engine import get_engine_health
    statuses = overview.get_sync_statuses(instance, strict=True)
    if not any(overview.is_failing(status) for status in statuses.values()):
        return statuses, []
    try:
        return statuses, get_engine_health(instance, since=since, buckets=1).get('nodes') or []
    except Exception:
        ### Without them nothing is grouped; every failure is still listed.
        return statuses, []


def read_attention(
    viewer: Any,
    instance: Any,
    registrations: List[Any],
    statuses: Dict[str, Dict[str, Any]],
    nodes: List[Dict[str, Any]],
    pipelines: Dict[str, Any],
    jobs: Dict[str, Any],
    retries: Optional[Dict[str, Any]] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """The rows to show, and how many there are of each kind."""
    names = {pipe_refs.pipe_ref(str(instance), ck, mk, lk) for ck, mk, lk, _ in registrations}
    known = {'pipe': names, 'pipeline': pipelines['latest'], 'job': jobs['jobs']}
    items = collect(viewer, instance, registrations, statuses, pipelines['latest'], jobs['jobs'], nodes)
    total = {kind: sum(1 for item in items if item['kind'] == kind) for kind, *_ in KINDS}
    items = with_retries(items, retries, lambda kind, name: name in known.get(kind, ()))[:MAX_ITEMS]
    synced = {'pipe': statuses, 'pipeline': pipelines['latest']}
    for item in items:
        if item.get('recovered'):
            item['last_success'] = (synced.get(item['kind'], {}).get(item['name']) or {}).get('last_success')
    return complete(items, viewer, instance, registrations, jobs['jobs']), total


def _when(item: Dict[str, Any]) -> float:
    moment = overview.parse_timestamp(item['last_failure'] or item.get('when'))
    return moment.timestamp() if moment is not None else 0.0


def complete(
    items: List[Dict[str, Any]],
    viewer: Any,
    instance: Any,
    registrations: List[Tuple[str, str, Optional[str], Dict[str, Any]]],
    jobs: Dict[str, Any],
) -> List[Dict[str, Any]]:
    """
    Fill in the rows about to be shown: the errors of the Pipelines' runs, every error as this
    viewer may read it, and which rows they may retry. At most `MAX_ITEMS` rows get here, so the
    run reads are bounded.
    """
    from meerschaum.api.dash.engine import Anonymizer
    from meerschaum.api.dash.jobs import job_rights
    failed_runs = [item for item in items if item['kind'] == 'pipeline' and item['run_id'] and not item['error']]
    errors = overview.read_all(instance, {
        item['name']: (lambda item=item: run_error(instance, item['run_id'], viewer))
        for item in failed_runs
    })
    for item in failed_runs:
        error = errors[item['name']]
        item['error'] = '' if isinstance(error, Exception) else error

    restricted = not (viewer.no_auth or viewer.is_admin)
    anonymize = Anonymizer(viewer, instance, refs=[]).text if restricted and items else None
    parameters = {
        pipe_refs.pipe_ref(str(instance), ck, mk, lk): document
        for ck, mk, lk, document in registrations
    }
    runnable = (
        runnable_pipelines(viewer, instance, parameters)
        if any(item['kind'] == 'pipeline' for item in items) else (lambda name: False)
    )
    rights = job_rights(viewer) if any(item['kind'] == 'job' for item in items) else {}
    for item in items:
        item['error'] = clean_error(item['error'], anonymize)
        if item['kind'] == 'pipe':
            allowed = _may_sync(viewer, instance, parameters.get(item['name']))
        elif item['kind'] == 'pipeline':
            allowed = runnable(item['name'])
        else:
            allowed = rights.get(job_retry_action(jobs[item['name']]), False) if item['name'] in jobs else False
        item['retry'] = bool(allowed)
    return items


def run_error(instance: Any, run_id: str, viewer: Any) -> str:
    """Why a run failed: the errors of its failed stages, as `viewer` may read them."""
    from meerschaum.api.dash.engine import get_run_detail
    detail = get_run_detail(instance, run_id, viewer=viewer) or {}
    failed = [node for node in detail.get('nodes') or [] if node.get('status') == 'failed']
    messages = [str(node['message']).strip() for node in failed if node.get('message')]
    if messages:
        return '\n\n'.join(dict.fromkeys(messages))
    if any(node.get('hidden') for node in failed):
        return 'A hidden pipe failed.'
    return str(((detail.get('summary') or {}).get('run') or {}).get('message') or '')


# ------------------------------------------------------------------------------------------------
# Retry
# ------------------------------------------------------------------------------------------------

def _may_sync(viewer: Any, instance: Any, parameters: Optional[Dict[str, Any]]) -> bool:
    """`access.may_run_pipe_action(..., 'sync')` on registration documents already read."""
    from meerschaum.api.dash import access
    return (
        isinstance(parameters, dict)
        and access.can_edit_pipe(viewer, parameters, instance=instance)
        and not access.lock_refusal(parameters, 'sync')
    )


def runnable_pipelines(
    viewer: Any, instance: Any, parameters: Dict[str, Dict[str, Any]],
) -> Callable[[str], bool]:
    """
    Whether the viewer may sync a saved Pipeline (`access.may_sync_pipeline()`), from one read of
    the registry and the pipes' `parameters`: only a member on another instance is asked about
    by itself.
    """
    from meerschaum.api.dash import access
    if viewer.no_auth or viewer.is_admin:
        return lambda name: True
    if not viewer.can('pipes:write'):
        return lambda name: False
    try:
        registry = dict(access.pipeline_registry(instance))
    except Exception:
        registry = {}

    def _runnable(name: str) -> bool:
        document = registry.get(name)
        if document is None or not access.can_see_pipe(viewer, document, instance=instance):
            return False
        members = [str(ref) for ref in (document['pipeline'].get('targets') or [])]
        if any(not ref.startswith(str(instance) + '|') for ref in members):
            return bool(access.may_sync_pipeline(viewer, name, instance)[0])
        return all(
            ref in parameters and access.can_edit_pipe(viewer, parameters[ref], instance=instance)
            for ref in members
        )

    return _runnable


def job_retry_action(job: Any) -> str:
    """What Retry does to a job: a running one (its laps fail, or it stalled) is restarted."""
    return 'restart' if str(getattr(job, 'status', '')) in ('running', 'paused') else 'start'


def is_pending(entry: Any) -> bool:
    """Whether a retry of the `overview-retries` store still runs."""
    return isinstance(entry, dict) and bool(entry.get('job')) and not entry.get('done')


def follow(viewer: Any, retries: Dict[str, Any]) -> Dict[str, Any]:
    """The `overview-retries` store with the runs that ended marked done, and old results left out."""
    now = time.time()
    jobs = overview.list_jobs(viewer) if any(is_pending(entry) for entry in retries.values()) else {}
    out = {}
    for key, entry in retries.items():
        if not isinstance(entry, dict):
            continue
        if is_pending(entry):
            job = jobs.get(str(entry['job']))
            if job is None:
                ### Its record may take a moment to appear; one that never does is over.
                if now - _seconds(entry.get('started')) < RETRY_GRACE_SECONDS:
                    out[key] = entry
                continue
            if job.status != 'running':
                ### Its error is not kept: the row reads its own, as the viewer may see it.
                entry = {
                    'started': entry.get('started'), 'done': now, 'success': bool(job.result[0]),
                    'ran': True, 'message': '', 'together': bool(entry.get('together')),
                }
        elif now - _seconds(entry.get('done')) > RESULT_SECONDS:
            continue
        out[key] = entry
    return out


def _seconds(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def retry_key(kind: str, name: str) -> str:
    """A row's key in the `overview-retries` store."""
    return f'{kind}:{name}'


def with_retries(
    items: List[Dict[str, Any]],
    retries: Any,
    known: Callable[[str, str], bool],
) -> List[Dict[str, Any]]:
    """
    The rows with what became of their retries. A row that recovered stays for `RESULT_SECONDS`
    to say so. The store comes from the browser: a name in it is shown only when `known` (the
    viewer's own pipes, Pipelines and jobs) has it.
    """
    now = time.time()
    rows = {retry_key(item['kind'], item['name']): item for item in items}
    out = list(items)
    for key, entry in (retries.items() if isinstance(retries, dict) else ()):
        if not isinstance(entry, dict):
            continue
        kind, _, name = str(key).partition(':')
        pending = is_pending(entry)
        if not pending and now - _seconds(entry.get('done')) > RESULT_SECONDS:
            continue
        item = rows.get(str(key))
        if item is None:
            if not known(kind, name) or not (pending or entry.get('success')):
                continue
            item = _item(kind, name, 'none')
            item['when'] = datetime.fromtimestamp(_seconds(entry.get('started')), timezone.utc)
            out.insert(0, item)
        item['attempt'] = entry.get('started')
        if pending:
            item.update(state='running', label='Syncing')
        elif entry.get('together') and item['state'] != 'none':
            ### One job for several pipes says nothing of each: the pipe's own record does.
            if _when(item) >= _seconds(entry.get('started')):
                item['label'] = 'Failed again'
        elif not entry.get('success') and entry.get('ran'):
            ### The row already has the new error.
            item['label'] = 'Failed again'
        elif not entry.get('success'):
            item['note'] = str(entry.get('message') or 'Retry failed')
        elif item['state'] == 'none' or kind == 'job':
            item.update(state='succeeded', label='Started' if kind == 'job' else 'Synced', recovered=True)
    return out


# ------------------------------------------------------------------------------------------------
# The list
# ------------------------------------------------------------------------------------------------

def _name(entry: Dict[str, Any], instance_query: Optional[str]) -> Any:
    """What a row is about, linked to its page."""
    kind, name = entry['kind'], entry['name']
    if kind == 'pipe':
        return overview.pipe_link(name)
    if kind == 'pipeline':
        return overview.pipeline_link(name, entry.get('run_id'), instance_query)
    return overview.job_link(name)


def affected_text(affected: List[Dict[str, Any]]) -> str:
    """`Affects 3 pipes, 1 Pipeline`."""
    parts = []
    for kind, singular, plural in KINDS:
        count = sum(1 for entry in affected if entry['kind'] == kind)
        if count:
            parts.append(f"{count:,} {singular if count == 1 else plural}")
    return 'Affects ' + ', '.join(parts)


def _details(kind: str, item: Dict[str, Any], summary: Any, children: Any) -> Any:
    ### `assets/overview.js` keeps what is open by this name when the row is drawn again.
    return html.Details(
        [html.Summary(summary), children],
        className=f'overview-details overview-{kind}',
        **{'data-open-key': f"{kind}:{retry_key(item['kind'], item['name'])}"},
    )


def _retry_button(item: Dict[str, Any]) -> Any:
    if not item['retry'] or item['state'] == 'running' or item.get('recovered'):
        return None
    return dbc.Button(
        'Retry', size='sm', color='secondary', class_name='overview-retry',
        id={'type': 'overview-retry', 'kind': item['kind'], 'name': item['name']},
    )


def _retry_all_button(items: List[Dict[str, Any]]) -> Any:
    """Retry N pipes, when at least two of the listed pipes that failed by themselves can be retried."""
    count = sum(
        1 for item in items
        if item['kind'] == 'pipe' and item['state'] == 'failing' and item['retry']
    )
    return dbc.Button(
        f'Retry {count} pipes', size='sm', color='secondary', class_name='overview-retry-all',
        id={'type': 'overview-retry', 'kind': RETRY_ALL, 'name': 'pipes'},
    ) if count > 1 else None


def _moment(value: Any, missing: str) -> Any:
    return html.Span(ui.sentence(overview.time_ago(value)) or missing, title=overview.exact_time(value))


def build_row(item: Dict[str, Any], instance_query: Optional[str] = None) -> Any:
    """One row: its state, its name over its error and what it affects, when it failed, Retry."""
    what = [html.Div(_name(item, instance_query), className='overview-name')]
    if item['error'] and not item.get('recovered'):
        what.append(_details(
            'error', item, shown_error(item), html.Pre(item['error'], className='mrsm-output'),
        ))
    if item['note']:
        what.append(_details(
            'note', item, 'Retry failed: ' + first_line(item['note']),
            html.Pre(item['note'], className='mrsm-output'),
        ))
    if item['affected']:
        what.append(_details('affected', item, affected_text(item['affected']), html.Ul([
            html.Li(_name(entry, instance_query)) for entry in item['affected'][:MAX_AFFECTED]
        ])))
    ### Only a pipe's record, and a job's, reach back to its first sync.
    never = 'Never' if item['kind'] != 'pipeline' and not item.get('recovered') else '—'
    return html.Tr(
        [
            html.Td(ui.status(item['state'], item['label']), className='overview-state'),
            html.Td(what, className='overview-what'),
            html.Td(
                f"{item['failures']:,}" if item['failures'] else '—',
                className='mrsm-num', **{'data-label': 'Failures in a row'},
            ),
            html.Td(_moment(item['last_failure'], '—'), **{'data-label': 'Last failure'}),
            html.Td(_moment(item['last_success'], never), **{'data-label': 'Last success'}),
            html.Td(_retry_button(item), className='mrsm-cell-actions'),
        ],
        key=retry_key(item['kind'], item['name']),
        ### A second attempt that ends like the first still redraws the row, and its button.
        **({'data-attempt': str(item['attempt'])} if item['attempt'] else {}),
    )


def build_attention(
    items: List[Dict[str, Any]],
    total: Dict[str, int],
    instance_query: Optional[str] = None,
) -> Any:
    """
    The section: one line when nothing needs attention, else the rows and, when there are more
    (`total` by kind), the links to the pages that list them all.
    """
    if not items:
        return html.P(ui.status('ok', 'Everything is running'), className='overview-calm', id='overview-calm')
    hrefs = {
        'pipe': overview.with_query('/dash/pipes', status='failing', instance=instance_query),
        'pipeline': overview.with_query('/dash/pipelines', instance=instance_query),
        'job': '/dash/jobs?status=failing',
    }
    more = []
    for kind, singular, plural in KINDS:
        shown = sum(1 for item in items if item['kind'] == kind and not item.get('recovered'))
        if total.get(kind, 0) > shown:
            more.append(dcc.Link(
                f"All {total[kind]:,} failing {plural}", href=hrefs[kind], id=f'overview-more-{kind}',
            ))
    return ui.section('Needs attention', [
        ui.table(
            [
                'State', 'Name', html.Th('Failures in a row', className='mrsm-num'),
                'Last failure', 'Last success', html.Th(html.Span('Retry', className='visually-hidden')),
            ],
            [build_row(item, instance_query) for item in items],
            id='overview-attention-table', className='overview-attention',
        ),
        html.Div(more, className='overview-more') if more else None,
    ], actions=_retry_all_button(items))
