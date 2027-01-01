#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Pipes table's actions on the selected pipes: Sync and Verify (one job for the selection), Add
tag and Remove tag. The selection comes from the browser, so every pipe in it is read and checked
again here: one the viewer may not change is refused and named, and the others go ahead.
"""

from __future__ import annotations

from meerschaum.utils.typing import Any, Dict, Iterable, List, Optional, Tuple

import meerschaum as mrsm
from meerschaum.api.dash import access, pipe_refs, pipe_stats, pipes_cache, pipes_table, timestamps

#: The most pipes one job takes, the most one tag is changed on (each is read and saved while the
#: page waits), and the most named in one refusal.
MAX_SELECTED: int = 2000
MAX_TAGGED: int = 500
MAX_NAMED: int = 10

#: The most pipes an account without `POST /execute` syncs at once: the server's typed operation
#: takes one pipe and answers when it is done.
MAX_TYPED: int = 10

#: What `POST /execute` accepts of an action chain (`crates/meerschaum-server/src/execute_policy.rs`).
MAX_CHAIN_STEPS: int = 128
MAX_CHAIN_WORDS: int = 4096

#: What each action is called while it runs and once it is done.
ACTION_LABELS: Dict[str, Tuple[str, str]] = {
    'sync': ('Syncing', 'Synced'),
    'verify': ('Verifying', 'Verified'),
}

#: How often a job that ended (or is not listed) is asked about its result before the page says it
#: is not available.
RESULT_ATTEMPTS: int = 4
#: The message of a job without a result (`NO_RESULT_MESSAGE` of `meerschaum-jobs`).
NO_RESULT: str = 'No result available.'

Key = Tuple[str, str, str]
Refusals = List[Tuple[str, str]]


def count_text(count: int) -> str:
    """`1 pipe`, `1,204 pipes`."""
    return f"{count:,} pipe{'s' if count != 1 else ''}"


def selected_refs(selection: Any, instance_keys: str) -> List[str]:
    """The `pipe_ref`s of a page's selection on `instance_keys`, once each."""
    refs = selection.get('refs') if isinstance(selection, dict) else None
    prefix = str(instance_keys) + '|'
    return list(dict.fromkeys(
        ref for ref in (refs if isinstance(refs, list) else [])
        if isinstance(ref, str) and ref.startswith(prefix) and ref.count('|') >= 3
    ))


def check(
    viewer: Any,
    instance: Any,
    refs: Iterable[str],
    action: str,
) -> Tuple[List[Dict[str, Any]], Refusals]:
    """
    `(rows, [(label, reason)])`: the pipes `viewer` may run `action` on now (read again), and the
    others. A pipe the viewer may not see reads as one that is gone.
    """
    rows = {row['ref']: row for row in pipes_table.listing(instance, viewer=viewer)}
    may_run = access.pipe_action_rule(viewer, instance, action)
    allowed, refused = [], []
    for ref in refs:
        row = rows.get(ref)
        if row is None:
            label, reason = pipes_table.pipe_label(*pipe_refs.split_ref(ref)[1:]), "This pipe is not available."
        else:
            label, (success, reason) = row['label'], may_run(row['parameters'])
            if success:
                allowed.append(row)
                continue
        refused.append((label, reason))
    return allowed, refused


def refusal_lines(refused: Refusals) -> List[str]:
    """What an alert says of the refused pipes: each with its reason, the first `MAX_NAMED`."""
    lines = [f"{label}: {reason}" for label, reason in refused[:MAX_NAMED]]
    if len(refused) > MAX_NAMED:
        lines.append(f"{count_text(len(refused) - MAX_NAMED)} more refused.")
    return lines


# ------------------------------------------------------------------------------------------------
# Sync and Verify
# ------------------------------------------------------------------------------------------------

def _has_command_keys(row: Dict[str, Any]) -> bool:
    """Whether the row's keys mean themselves after `-c`, `-m` and `-l` (`_` negates, `-` is a flag)."""
    return all(
        value and (value[0].isalnum() or value[0] in '/.') and value.isprintable()
        for value in (str(row[key]) for key in ('ck', 'mk', 'lk'))
    )


def partition(selected: Iterable[Key], registered: Iterable[Key]) -> List[Tuple[List[str], List[str], List[str]]]:
    """
    The `(connectors, metrics, locations)` whose commands select exactly `selected`, largest
    first. A command takes every registered pipe its keys combine to, so keys are only put
    together when every registered pipe among their combinations is selected.
    """
    selected = set(selected)
    others = set(registered) - selected
    if not selected:
        return []

    def exact(keys):
        parts = [{key[i] for key in keys} for i in range(3)]
        if any(all(key[i] in parts[i] for i in range(3)) for key in others):
            return None
        return tuple(sorted(part) for part in parts)

    def grouped(keys, position):
        """The keys whose value at `position` has the same rest, together."""
        rests: Dict[str, set] = {}
        for key in keys:
            rests.setdefault(key[position], set()).add(key[:position] + key[position + 1:])
        groups: Dict[frozenset, set] = {}
        for value, rest in rests.items():
            groups.setdefault(frozenset(rest), set()).update(
                part[:position] + (value,) + part[position:] for part in rest
            )
        return list(groups.values())

    whole = exact(selected)
    if whole is not None:
        return [whole]
    parts = []
    for connectors in grouped(selected, 0):
        ### Connectors with the same metrics and locations, then metrics with the same locations:
        ### of those every combination is selected.
        for keys in ([connectors] if exact(connectors) else grouped(connectors, 1)):
            parts.append((len(keys), exact(keys)))
    parts.sort(key=lambda part: (-part[0], part[1]))
    return [part for _, part in parts]


def build_sysargs(
    action: str,
    instance_keys: str,
    selected: Iterable[Key],
    registered: Iterable[Key],
    graph: bool = False,
) -> Tuple[Optional[List[str]], str]:
    """
    `(sysargs, message)`: one command line that runs `action` on exactly the selected pipes, as
    an action chain (`+`) when their keys do not combine to one selection. With `graph` each pipe
    waits for its parents among them, and is not synced when one fails: only one command can say so.
    """
    parts = partition(selected, registered)
    if graph and len(parts) > 1:
        return None, "These pipes do not fit in one command."
    sysargs: List[str] = []
    for connectors, metrics, locations in parts:
        sysargs += (['+'] if sysargs else []) + [
            action, 'pipes', '-c', *connectors, '-m', *metrics, '-l', *locations, '-i', str(instance_keys),
        ]
    if not parts:
        return None, "No pipes are selected."
    if graph:
        ### A depth of 0 follows the graph between the selected pipes and adds none to them.
        sysargs += ['--parents', '0']
    if len(parts) > MAX_CHAIN_STEPS or len(sysargs) > MAX_CHAIN_WORDS:
        return None, f"These {count_text(len(set(selected)))} do not fit in one job. Select fewer pipes."
    return sysargs, ''


def _key(row: Dict[str, Any]) -> Key:
    return row['ck'], row['mk'], str(row['lk'])


def run(
    viewer: Any,
    session_id: Optional[str],
    instance: Any,
    refs: List[str],
    action: str,
    waiting: Iterable[str] = (),
) -> Dict[str, Any]:
    """
    Start `action` (`sync` or `verify`) on the selected pipes as one job of the server.

    `waiting` are pipes which were not synced because one of `refs` failed: they sync in the same
    job, each after its parents and only if these succeed. They are left out when one command
    cannot select exactly these pipes, or when the viewer may not sync all of them (what waits
    behind such a pipe would no longer wait for anything).

    Returns
    -------
    `{'success', 'message', 'count', 'refused', 'job', 'stream', 'refs', 'left'}`; without a
    `job`, a success is already finished. `refs` are the pipes which were started, and `left` is
    how many of `waiting` were not.
    """
    result = {
        'success': False, 'message': '', 'count': 0, 'refused': [], 'job': None, 'stream': None, 'refs': [],
        'left': 0,
    }
    if action not in ACTION_LABELS:
        return {**result, 'message': f"The action '{action}' cannot be run on several pipes."}
    if len(refs) > MAX_SELECTED:
        return {**result, 'message': f"Select at most {count_text(MAX_SELECTED)}."}
    waiting = [ref for ref in dict.fromkeys(waiting) if ref not in refs]
    result['left'] = len(waiting)
    if len(refs) + len(waiting) > MAX_SELECTED:
        waiting = []
    allowed, refused = check(viewer, instance, refs, action)
    refused += [
        (row['label'], "A command cannot select its keys.")
        for row in allowed if not _has_command_keys(row)
    ]
    allowed = [row for row in allowed if _has_command_keys(row)]
    result.update(count=len(allowed), refused=refused, refs=[row['ref'] for row in allowed])
    if not allowed:
        return {**result, 'message': "None of these pipes can be changed." if refused else "No pipes are selected."}

    from meerschaum.api.dash._native_execution import api_only, pipe_action
    if api_only(viewer):
        if len(allowed) > MAX_TYPED:
            return {**result, 'message': f"Select at most {count_text(MAX_TYPED)}."}
        failed = []
        for row in allowed:
            success, message = pipe_action(viewer, session_id, {
                'instance_keys': row['instance'], 'connector_keys': row['ck'],
                'metric_key': row['mk'], 'location_key': row['lk'],
            }, action)
            if not success:
                failed.append((row['label'], message))
        count = len(allowed) - len(failed)
        return {**result, 'success': count > 0, 'count': count, 'refused': refused + failed}

    ### Every registered pipe, also those the viewer may not see: no command may reach them.
    registered = [(ck, mk, str(lk)) for ck, mk, lk, _ in access.registered_pipes(instance)]
    sysargs = None
    if waiting and not refused:
        followers, blocked = check(viewer, instance, waiting, action)
        if not blocked and all(_has_command_keys(row) for row in followers):
            together = allowed + followers
            sysargs, message = build_sysargs(
                action, str(instance), map(_key, together), registered, graph=True,
            )
            if sysargs is not None:
                result.update(count=len(together), refs=[row['ref'] for row in together], left=0)
    if sysargs is None:
        sysargs, message = build_sysargs(action, str(instance), map(_key, allowed), registered)
    if sysargs is None:
        return {**result, 'message': message}
    from meerschaum.api.dash.execute import run_action
    try:
        started = run_action(sysargs, viewer.username)
    except Exception as e:
        started = {'success': False, 'msg': str(e)}
    return {
        **result,
        'success': bool(started.get('success')),
        'message': ('' if started.get('success') else str(started.get('msg') or f"Could not {action} these pipes.")),
        'job': started.get('job'),
        'stream': started.get('stream'),
    }


def job_success(job: Any) -> Optional[bool]:
    """Whether a listed job (`JobSnapshot`) succeeded; `None` while it runs or has no result."""
    if job is None or job.status != 'stopped' or job.result[1] == NO_RESULT:
        return None
    return bool(job.result[0])


def outcomes_since(viewer: Any, refs: Iterable[Any], since: Any = None) -> Tuple[int, int, int]:
    """
    `(failed, unknown, pipes)` of the pipes a job was started on, from their own records: a job
    which synced one of its pipes succeeds, whatever became of the others. `unknown` pipes have no
    record that can be read, or none since before the job began (`since`, in seconds); a later sync
    by another job counts, as it is the pipe's latest result. Only pipes the viewer may see are
    counted by what became of them.
    """
    from meerschaum.api.dash import overview, pipeline_runs, instances
    refs = {ref for ref in refs if isinstance(ref, str) and ref.count('|') >= 3}
    failed = unknown = 0
    for keys in {ref.split('|', 1)[0] for ref in refs}:
        try:
            instance = instances.get_instance(keys, strict=True)
            visible = {row['ref'] for row in pipes_table.listing(instance, viewer=viewer)} & refs
            statuses = overview.get_sync_statuses(instance, strict=True)
        except Exception:
            unknown += sum(1 for ref in refs if ref.split('|', 1)[0] == keys)
            continue
        unknown += sum(1 for ref in refs - visible if ref.split('|', 1)[0] == keys)
        unsynced = set()
        for ref in visible:
            status = statuses.get(ref) or {}
            at = timestamps.parse_timestamp(status.get('last_attempt') or status.get('last_failure'))
            if at is None or (since and at.timestamp() < float(since)):
                unsynced.add(ref)
            else:
                failed += pipes_table.status_kind({'status': status}) == 'failing'
        ### A pipe with nothing to sync, or held back by its parent, has only the run's word.
        stages = pipeline_runs.unsynced_stages(instance, unsynced, since, viewer) if since else {}
        failed += sum(1 for status in stages.values() if status == 'upstream_failed')
        unknown += len(unsynced) - len(stages)
    return failed, unknown, len(refs)


# ------------------------------------------------------------------------------------------------
# Tags
# ------------------------------------------------------------------------------------------------

def tag_problem(tag: str) -> Optional[str]:
    """Why `tag` cannot be a pipe's tag, or `None`."""
    if not tag:
        return "Enter a tag."
    if tag.startswith('_'):
        return "Tags cannot begin with '_'."
    if ',' in tag or not tag.isprintable() or tag.startswith('-'):
        return "Tags cannot begin with '-' or contain commas."
    if len(tag) > 128:
        return "This tag is too long."
    return None


def _managed_tags(row: Dict[str, Any]) -> List[str]:
    """The tags a saved Pipeline keeps on its pipes (saving the Pipeline would add them again)."""
    managed = (row.get('parameters') or {}).get('_pipeline_tags')
    return [str(tag) for tag in managed] if isinstance(managed, (dict, list)) else []


def removable_tags(viewer: Any, instance: Any, refs: Iterable[str]) -> List[Tuple[str, int]]:
    """`[(tag, pipes)]` of the tags on the selected pipes, the most common first."""
    refs = set(refs)
    counts: Dict[str, int] = {}
    for row in pipes_table.listing(instance, viewer=viewer, max_age=pipes_table.LISTING_TTL_SECONDS):
        if row['ref'] in refs:
            managed = _managed_tags(row)
            for tag in row['tags']:
                if tag not in managed:
                    counts[tag] = counts.get(tag, 0) + 1
    return sorted(counts.items(), key=lambda item: (-item[1], item[0].lower()))


def change_tag(viewer: Any, instance: Any, refs: List[str], tag: str, remove: bool = False) -> Dict[str, Any]:
    """
    Add `tag` to the selected pipes, or `remove` it, through the console's parameter writes
    (their edit rights, locks and team rules).

    Returns
    -------
    `{'success', 'message', 'count', 'refused'}`; `count` is how many pipes have changed.
    """
    from meerschaum.api.dash.pipe_writes import update_parameters
    tag = str(tag or '').strip()
    result = {'success': False, 'message': '', 'count': 0, 'refused': []}
    problem = ("Choose a tag." if remove and not tag else None) if remove else tag_problem(tag)
    if problem:
        return {**result, 'message': problem}
    if len(refs) > MAX_TAGGED:
        return {**result, 'message': f"Select at most {count_text(MAX_TAGGED)}."}
    allowed, refused = check(viewer, instance, refs, 'edit')

    def change(row) -> Tuple[Optional[bool], str]:
        """`(changed, reason)`; `None` for a pipe that needs no change."""
        def changed_tags(parameters: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            ### As written, so a tag that refers to the configuration stays a reference.
            tags = parameters.get('tags') or []
            if not isinstance(tags, list):
                raise ValueError("Its tags are written in the configuration.")
            if (tag in tags) != remove:
                return None
            return {'tags': [value for value in tags if value != tag] if remove else [*tags, tag]}

        try:
            if changed_tags(row['parameters']) is None:
                return None, ''
            ### Others may have changed the pipe since the batch began.
            return update_parameters(
                mrsm.Pipe(row['ck'], row['mk'], row['lk'], instance=instance), changed_tags, viewer=viewer,
            )
        except ValueError as e:
            return False, str(e)

    if pipe_stats.reads_concurrently(instance) and len(allowed) > 1:
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=min(8, len(allowed))) as pool:
            results = list(pool.map(change, allowed))
    else:
        results = [change(row) for row in allowed]
    changed = sum(success is True for success, _ in results)
    refused += [(row['label'], reason) for row, (success, reason) in zip(allowed, results) if success is False]
    if changed:
        pipes_cache.clear_cache()
    return {**result, 'success': changed > 0 or not refused, 'count': changed, 'refused': refused}
