#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Which jobs sync each pipe, directly or through a Pipeline, and which of them the viewer may see.
"""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.api.dash.pipes_cache import _cache_get, _cache_set
from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple

#: How long the table reuses a job selection (seconds).
JOBS_TTL_SECONDS: float = 30.0


def _parse_job_args(sysargs: List[str]) -> Optional[Dict[str, Any]]:
    from meerschaum._internal.arguments import parse_arguments
    try:
        return parse_arguments(list(sysargs))
    except Exception:
        return None
    except SystemExit:
        return None


def _values_match(value: Optional[str], selected: Optional[List[Any]]) -> bool:
    """Whether a key matches a job's `-c` / `-m` / `-l` values (`_` negates)."""
    if not selected:
        return True
    value = 'None' if value is None else str(value)
    selected = ['None' if item is None else str(item) for item in selected]
    includes = [item for item in selected if not item.startswith('_')]
    excludes = [item[1:] for item in selected if item.startswith('_')]
    if value in excludes:
        return False
    return not includes or value in includes


def _tags_match(pipe_tags: List[str], selected: Optional[List[str]]) -> bool:
    """Whether a pipe's tags match a job's `-t` values (any value; `a,b` needs both; `_` negates)."""
    if not selected:
        return True
    pipe_tags = set(pipe_tags or [])
    includes, excludes = [], []
    for item in selected:
        item = str(item)
        (excludes if item.startswith('_') else includes).append(item.lstrip('_'))
    if any(tag in pipe_tags for tag in excludes):
        return False
    if not includes:
        return True
    return any(all(part in pipe_tags for part in group.split(',') if part) for group in includes)


def _job_summary(
    job: Any,
    args: Dict[str, Any],
    via: Optional[str] = None,
    command: Optional[str] = None,
) -> Dict[str, Any]:
    schedule = args.get('schedule', None)
    if not schedule and args.get('loop'):
        min_seconds = args.get('min_seconds', None)
        try:
            seconds = float(min_seconds)
            min_seconds = int(seconds) if seconds.is_integer() else seconds
        except (TypeError, ValueError):
            pass
        schedule = f"every {min_seconds} s" if min_seconds else 'continuously'
    try:
        status = str(job.status)
    except Exception:
        status = ''
    if command is None:
        try:
            command = ' '.join(str(arg) for arg in (job.sysargs or []))
        except Exception:
            command = ''
    return {
        'name': str(job.name),
        'status': status,
        'schedule': str(schedule) if schedule else '',
        'command': command,
        'via': via,
    }


def get_jobs_index(instance_keys: str, rows: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """
    The jobs that sync each row's pipe: `sync pipes` and `verify pipes` jobs (or such commands of
    an action chain, `a + b : --loop`) whose keys, tags and instance select it, and the jobs of
    saved Pipelines (`sync pipelines NAME`) that list it. Console executions are left out. Cached
    for `JOBS_TTL_SECONDS`.
    """
    cached = _cache_get(('jobs', instance_keys), JOBS_TTL_SECONDS)
    if cached is None:
        cached = _jobs_selections(instance_keys)
        _cache_set(('jobs', instance_keys), cached)
    selections, pipelines_jobs = cached
    index: Dict[str, List[Dict[str, Any]]] = {}
    for row in rows:
        for selection, summary in selections:
            if (
                _values_match(row['ck'], selection.get('connector_keys'))
                and _values_match(row['mk'], selection.get('metric_keys'))
                and _values_match(row['lk'], selection.get('location_keys'))
                and _tags_match(row['tags'], selection.get('tags'))
            ):
                jobs = index.setdefault(row['ref'], [])
                if all(job['name'] != summary['name'] for job in jobs):
                    jobs.append(summary)
    if pipelines_jobs:
        try:
            from meerschaum.core.Pipeline._saved import list_pipelines
            definitions = list_pipelines(mrsm.get_connector(instance_keys)) or {}
        except Exception:
            definitions = {}
        refs = {row['ref'] for row in rows}
        for name, summaries in pipelines_jobs.items():
            targets = set((definitions.get(name) or {}).get('targets') or [])
            for ref in targets & refs:
                jobs = index.setdefault(ref, [])
                for summary in summaries:
                    if all(job['name'] != summary['name'] for job in jobs):
                        jobs.append(summary)
    return _visible_jobs_index(index)


def _visible_jobs_index(index: Dict[str, List[Dict[str, Any]]]) -> Dict[str, List[Dict[str, Any]]]:
    """Keep the jobs the current viewer may see (the selections are cached for every viewer)."""
    try:
        from meerschaum.api.dash import access
        viewer = access.current_viewer()
        if viewer.no_auth or viewer.is_admin:
            return index
        from meerschaum.api.dash.jobs import get_job_snapshots
        visible = set(access.filter_jobs(viewer, get_job_snapshots() or {}))
    except Exception:
        return {}
    filtered = {
        ref: [job for job in jobs if job['name'] in visible]
        for ref, jobs in index.items()
    }
    return {ref: jobs for ref, jobs in filtered.items() if jobs}


#: The commands whose jobs sync the pipes they select (the Jobs column).
SYNCING_COMMANDS: Tuple[Tuple[str, str], ...] = (
    ('sync', 'pipes'), ('sync', 'pipe'), ('verify', 'pipes'), ('verify', 'pipe'),
)
PIPELINE_COMMANDS: Tuple[Tuple[str, str], ...] = (('sync', 'pipelines'), ('sync', 'pipeline'))


def _job_commands(sysargs: List[str]) -> Tuple[List[List[str]], List[str], str]:
    """
    `(commands, chain_args, command_text)` of a job: an action chain's commands (`a + b : --loop`,
    stored as `chain ... -P {...}`) and the flags after its `:`, else the job's one command.
    """
    import shlex
    from meerschaum._internal.arguments._parse_arguments import (
        compress_pipeline_sysargs, split_pipeline_sysargs, split_chained_sysargs,
    )
    compressed = compress_pipeline_sysargs(list(sysargs))
    main, chain_args = split_pipeline_sysargs(compressed)
    commands = [command for command in split_chained_sysargs(main) if command]
    return commands, list(chain_args), shlex.join(compressed)


def _job_instance(job: Any, default_instance: str) -> str:
    """
    The instance a job's commands use without `-i`: the `meerschaum:instance` of the job's own
    `MRSM_PATCH` / `MRSM_CONFIG` (a compose project's `config:`), else the server's.
    """
    import json
    try:
        env = dict(job.env or {})
    except Exception:
        env = {}
    from meerschaum import _core
    for key in ('MRSM_PATCH', 'MRSM_CONFIG'):
        try:
            ### 5.1: the variable, or the file its `*_FILE` form names.
            patch = json.loads(_core.environment_patch_text(key, env=env) or '{}')
        except (TypeError, ValueError):
            continue
        instance = ((patch.get('meerschaum', None) or {}) if isinstance(patch, dict) else {}).get('instance', None)
        if instance:
            return str(instance)
    return default_instance


def _jobs_selections(instance_keys: str) -> Tuple[List[Tuple[Dict[str, Any], Dict[str, Any]]], Dict[str, List[Dict[str, Any]]]]:
    try:
        from meerschaum.jobs import get_jobs
        jobs = get_jobs() or {}
    except Exception:
        return [], {}
    try:
        from meerschaum.api.dash.jobs import is_automatic_job
    except Exception:
        is_automatic_job = lambda job: str(getattr(job, 'name', '')).startswith('execute-')
    default_instance = str(mrsm.get_config('meerschaum', 'instance'))
    selections = []
    pipelines_jobs: Dict[str, List[Dict[str, Any]]] = {}
    for job in jobs.values():
        try:
            if is_automatic_job(job):
                continue
            commands, chain_args, command_text = _job_commands(list(job.sysargs or []))
        except Exception:
            continue
        job_default_instance = None
        for command in commands:
            if tuple(command[:2]) not in SYNCING_COMMANDS + PIPELINE_COMMANDS:
                continue
            args = _parse_job_args(command + chain_args)
            if not args:
                continue
            action = [str(word) for word in (args.get('action') or [])]
            if job_default_instance is None:
                job_default_instance = _job_instance(job, default_instance)
            job_instance = str(args.get('mrsm_instance') or args.get('instance') or job_default_instance)
            if job_instance != str(instance_keys):
                continue
            if tuple(action[:2]) in SYNCING_COMMANDS:
                selections.append((args, _job_summary(job, args, command=command_text)))
            elif tuple(action[:2]) in PIPELINE_COMMANDS and len(action) > 2:
                for name in action[2:]:
                    pipelines_jobs.setdefault(name, []).append(
                        _job_summary(job, args, via=name, command=command_text)
                    )
    return selections, pipelines_jobs
