#! /usr/bin/env python3
# -*- coding: utf-8 -*-

"""What a pipe's page and its callbacks ask about a pipe before they draw anything."""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, Optional, Tuple
from meerschaum.api.dash import pipes_cache, pipes_table

#: The parameters any pipe may have; the rest configure what its connector or plugin fetches.
COMMON_PARAMETERS = frozenset({
    'access', 'autoincrement', 'autotime', 'children', 'child', 'columns', 'dtypes', 'enforce',
    'fetch', 'hypertable', 'indexes', 'indices', 'locks', 'mixed_numerics', 'null_indices', 'parent',
    'parents', 'partition', 'precision', 'query', 'sql', 'definition', 'static', 'tags', 'target',
    'target_name', 'target_table', 'target_table_name', 'tzinfo', 'upsert', 'verify',
})


def read_error(pipe: mrsm.Pipe, error: Any) -> str:
    """`Could not read <instance>: <error>`, with the instance connector's secrets masked."""
    try:
        instance = pipe.instance_connector
    except Exception:
        instance = None
    return f"Could not read {pipe.instance_keys}: {pipes_table.error_text(error, instance)}"


def registration(pipe: mrsm.Pipe) -> Tuple[Optional[bool], str]:
    """
    `(True, '')` when the pipe is registered, `(False, '')` when it is not, and `(None, why)` when
    its instance could not be read (a database outage is not an unregistered pipe).
    """
    try:
        return pipe.get_id() is not None, ''
    except Exception as e:
        return None, read_error(pipe, e)


def runs_available(instance: Any) -> bool:
    """Whether the instance keeps engine runs the console can read."""
    cached = pipes_cache._cache_get(('runs-available', str(instance)), 60.0)
    if cached is not None:
        return cached
    from meerschaum.api.dash import engine
    try:
        engine.get_runs(instance, limit=1)
        available = True
    except Exception:
        available = False
    pipes_cache._cache_set(('runs-available', str(instance)), available)
    return available


def definition_of(pipe: mrsm.Pipe) -> Dict[str, Any]:
    """
    What says where a pipe's rows come from: its `query`, the `plugin` it is fetched with and
    the `parameters` they read (all empty for a pipe that only receives rows).
    """
    from meerschaum.api.dash._support import get_pipe_query
    kind, _, name = str(pipe.connector_keys).partition(':')
    parameters = pipe.get_parameters(apply_symlinks=False, refresh=True) or {}
    query = get_pipe_query(pipe, apply_symlinks=False, warn=False) if kind == 'sql' else None
    own = {
        key: value for key, value in parameters.items()
        if value not in (None, {}, [], '') and (key == 'fetch' or key not in COMMON_PARAMETERS)
    }
    return {'query': query, 'plugin': (name if kind == 'plugin' else None), 'parameters': own}
