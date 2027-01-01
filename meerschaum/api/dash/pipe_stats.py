#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Row counts, sync times and sync statuses for visible pipes on the Pipes page and its tabs.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

import meerschaum as mrsm
from meerschaum.api.dash import pipe_jobs, pipe_refs
from meerschaum.api.dash.pipes_cache import _cache_get, _cache_set
from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple

#: Instance flavors whose row estimate is always the exact count (C1).
EXACT_ROWCOUNT_FLAVORS = frozenset({'sqlite', 'duckdb', 'geopackage'})

#: Below this many rows an estimate falls back to the exact count (C1).
EXACT_ROWCOUNT_BELOW: int = 100_000

#: How long (seconds) statistics and sync statuses are reused. Older statistics
#: are shown until they are read again.
STATS_TTL_SECONDS: float = 30.0
STATS_KEPT_SECONDS: float = 600.0
STATUSES_TTL_SECONDS: float = 10.0


def _remember_pipe(ref: str, pipe: mrsm.Pipe) -> None:
    """Keep the pipe (its parameters are cached) for the statistics that follow."""
    _cache_set(('pipe', ref), pipe)


def get_pipe(ref: str) -> mrsm.Pipe:
    """The pipe of a `pipe_ref`: the one just read, else a new `Pipe`."""
    pipe = _cache_get(('pipe', ref), 120.0)
    if pipe is not None:
        return pipe
    instance_keys, connector_keys, metric_key, location_key = pipe_refs.split_ref(ref)
    pipe = mrsm.Pipe(connector_keys, metric_key, location_key, instance=instance_keys)
    _remember_pipe(ref, pipe)
    return pipe


# ------------------------------------------------------------------------------------------------
# Statistics (the slow columns)
# ------------------------------------------------------------------------------------------------

def _accepts_keyword(func: Any, name: str) -> bool:
    import inspect
    try:
        parameters = inspect.signature(func).parameters
    except (TypeError, ValueError):
        return False
    return name in parameters or any(
        parameter.kind == inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )


def get_rowcount(pipe: mrsm.Pipe, estimate: bool = True) -> Tuple[int, bool]:
    """
    Return `(rows, estimated)`: the database's row estimate when the instance can give one
    (`pipe.get_rowcount(estimate=True)`), else the exact count. `estimated` says whether the
    number may be approximate (the exact count is used below `EXACT_ROWCOUNT_BELOW` rows and for
    SQLite, DuckDB and GeoPackage instances).
    """
    use_estimate = estimate and _accepts_keyword(pipe.get_rowcount, 'estimate')
    if use_estimate:
        try:
            rows = pipe.get_rowcount(estimate=True)
        except TypeError:
            use_estimate = False
            rows = pipe.get_rowcount()
    else:
        rows = pipe.get_rowcount()
    rows = int(rows or 0)
    flavor = str(getattr(pipe.instance_connector, 'flavor', '') or '')
    estimated = bool(
        use_estimate
        and flavor not in EXACT_ROWCOUNT_FLAVORS
        and rows >= EXACT_ROWCOUNT_BELOW
    )
    return rows, estimated


def _to_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc)


def _sync_time_fields(value: Any, pipe: Optional[mrsm.Pipe] = None) -> Dict[str, Any]:
    raw = None
    if isinstance(value, (int, float)) and not isinstance(value, bool) and pipe is not None:
        try:
            parameters = pipe.get_parameters(apply_symlinks=False) or {}
            if parameters.get('precision') and parameters.get('columns', {}).get('datetime'):
                from meerschaum.utils.dtypes import (
                    MRSM_PRECISION_UNITS_SCALARS, MRSM_PRECISION_UNITS_ALIASES,
                )
                declared = parameters['precision']
                unit = declared if isinstance(declared, str) else declared.get('unit')
                unit = unit or pipe.precision['unit']
                unit = MRSM_PRECISION_UNITS_ALIASES.get(unit, unit)
                timestamp = datetime.fromtimestamp(value / MRSM_PRECISION_UNITS_SCALARS[unit], timezone.utc)
                raw, value = str(value), timestamp
        except (AttributeError, KeyError, TypeError, ValueError, OverflowError, OSError):
            pass
    if value is None:
        return {'sync_time': None, 'sync_time_sort': None}
    if isinstance(value, datetime):
        value = _to_utc(value)
        text = value.isoformat()
        try:
            sort_key = value.replace(tzinfo=timezone.utc).timestamp() if value.tzinfo is None else value.timestamp()
        except (OverflowError, OSError, ValueError):
            sort_key = None
        return {'sync_time': text, 'sync_time_sort': sort_key, **({'sync_time_raw': raw} if raw is not None else {})}
    if isinstance(value, (int, float)):
        return {'sync_time': str(value), 'sync_time_sort': float(value)}
    return {'sync_time': str(value), 'sync_time_sort': None}


def _pipe_stats(row: Dict[str, Any], instance: Any) -> Dict[str, Any]:
    """The slow columns of one row: its rows (and whether estimated) and its sync time."""
    ref = row['ref']
    cached = _cached_stats(ref)
    if cached is not None and not cached.get('stale'):
        return cached
    stats: Dict[str, Any] = {
        'rows': None,
        'estimated': False,
        'sync_time': None,
        'sync_time_sort': None,
        'error': None,
    }
    try:
        if row.get('parameters') is not None:
            ### The listing read the parameters: the pipe does not read them again.
            pipe = mrsm.Pipe(row['ck'], row['mk'], row['lk'], instance=instance, parameters=row['parameters'])
            pipe._cache_value('_attributes_sync_time', time.time(), memory_only=True)
        else:
            pipe = get_pipe(ref)
        try:
            stats['rows'], stats['estimated'] = get_rowcount(pipe)
        except Exception as e:
            stats['error'] = str(e)
        stats.update(_sync_time_fields(pipe.get_sync_time(), pipe=pipe))
    except Exception as e:
        stats['error'] = stats['error'] or str(e)
    _cache_set(('stats', ref), (time.monotonic(), stats))
    return stats


def _cached_stats(ref: str) -> Optional[Dict[str, Any]]:
    """The statistics last read (`stale` once they should be read again), or `None`."""
    cached = _cache_get(('stats', ref), STATS_KEPT_SECONDS)
    if cached is None:
        return None
    read_at, stats = cached
    return {**stats, 'stale': True} if time.monotonic() - read_at > STATS_TTL_SECONDS else stats


def known_stats(instance: Any, rows: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """
    What is known of `rows` without reading any pipe: each one's last sync (one bulk read) and,
    once they were read, its rows and sync time (`rows` is absent until then).
    """
    statuses = get_sync_statuses(instance)
    return {
        row['ref']: {**(_cached_stats(row['ref']) or {}), 'status': statuses.get(row['ref'], None)}
        for row in rows
    }


def get_sync_statuses(instance: Any) -> Dict[str, Dict[str, Any]]:
    """
    The last sync of every pipe on `instance`, keyed by `pipe_ref`
    (`mrsm.get_sync_statuses()`, C2); empty when this build does not record them.
    """
    instance_keys = str(instance)
    cached = _cache_get(('statuses', instance_keys), STATUSES_TTL_SECONDS)
    if cached is not None:
        return cached
    getter = getattr(mrsm, 'get_sync_statuses', None)
    if getter is None:
        try:
            from meerschaum.core.Pipe._status import get_sync_statuses as getter
        except Exception:
            getter = None
    statuses: Dict[str, Dict[str, Any]] = {}
    if getter is not None:
        try:
            result = getter(instance=instance) or {}
        except TypeError:
            result = getter(instance) or {}
        except Exception:
            result = {}
        if isinstance(result, dict):
            statuses = {str(ref): dict(status) for ref, status in result.items() if isinstance(status, dict)}
        elif isinstance(result, list):
            statuses = {
                str(status.get('pipe_ref')): dict(status)
                for status in result
                if isinstance(status, dict) and status.get('pipe_ref')
            }
    _cache_set(('statuses', instance_keys), statuses)
    return statuses


def get_sync_status(pipe: mrsm.Pipe) -> Optional[Dict[str, Any]]:
    """The last sync of one pipe (`pipe.get_sync_status()`, C2), or `None`."""
    getter = getattr(pipe, 'get_sync_status', None)
    if getter is not None:
        try:
            status = getter()
            return dict(status) if isinstance(status, dict) else None
        except Exception:
            return None
    ref = pipe_refs.ref_from_pipe(pipe)
    return get_sync_statuses(pipe.instance_connector).get(ref, None)


def allowed_rows(
    instance_keys: str,
    rows: List[Dict[str, Any]],
    viewer: Any = None,
) -> List[Dict[str, Any]]:
    """
    The rows (as a page's store sent them back) of pipes on `instance_keys` that `viewer` may
    see: a store is the browser's, so its refs are checked again before anything is read.
    """
    from meerschaum.api.dash import access
    viewer = viewer if viewer is not None else access.current_viewer()
    prefix = str(instance_keys) + '|'
    rows = [
        row for row in (rows or [])
        if isinstance(row, dict) and str(row.get('ref', '')).startswith(prefix)
    ]
    refs = access.visible_refs(viewer, instance_keys)
    if refs is None:
        return rows
    return [row for row in rows if row['ref'] in refs]


def reads_concurrently(instance: Any) -> bool:
    """Whether threads help: an embedded database answers in this process, where they take turns."""
    return (
        bool(getattr(instance, 'IS_THREAD_SAFE', False))
        and str(getattr(instance, 'flavor', '') or '') not in EXACT_ROWCOUNT_FLAVORS
    )


def compute_stats(
    instance_keys: str,
    rows: List[Dict[str, Any]],
    workers: int = 8,
    viewer: Any = None,
    budget: Optional[float] = None,
) -> Dict[str, Dict[str, Any]]:
    """
    The slow columns of `rows`: `{pipe_ref: {rows, estimated, sync_time, sync_time_sort, error,
    status, jobs}}`, computed concurrently when that helps the instance. Only rows of pipes
    `viewer` may see on that instance are computed (`allowed_rows`), and only those started
    within `budget` seconds.
    """
    from meerschaum.api.dash.instances import get_instance
    try:
        instance = get_instance(instance_keys, strict=True)
    except Exception:
        return {}
    instance_keys = str(instance)
    rows = allowed_rows(instance_keys, rows, viewer=viewer)
    if not rows:
        return {}
    deadline = None if budget is None else time.monotonic() + budget

    def read(row):
        return _pipe_stats(row, instance) if deadline is None or time.monotonic() < deadline else None

    if reads_concurrently(instance) and len(rows) > 1:
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=min(workers, len(rows))) as pool:
            results = list(pool.map(read, rows))
    else:
        results = [read(row) for row in rows]
    statuses = get_sync_statuses(instance)
    jobs = pipe_jobs.get_jobs_index(instance_keys, rows)
    return {
        row['ref']: {
            **stats,
            'status': statuses.get(row['ref'], None),
            'jobs': jobs.get(row['ref'], []),
        }
        for row, stats in zip(rows, results)
        if stats is not None
    }
