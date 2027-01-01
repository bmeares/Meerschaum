#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
A `Pipeline` is a **selection** over the pipe graph (design §5.2, D4, D5): a set of member
pipes plus how many generations of parents and children to pull in. Save it with a name to
keep it on its instance (`Pipeline.save()`), load it again with `mrsm.Pipeline('name')` and
list the saved ones with `mrsm.get_pipelines()`. The Rust Syncing Engine plans it
(`Pipeline.plan()`), runs it (`Pipeline.sync()`) and records every run
(`Pipeline.get_runs()`, `mrsm.get_runs()`).

```python
import meerschaum as mrsm

pipe = mrsm.Pipe('sql:main', 'daily_rollup', instance='sql:main')

pipe.sync()                       # a plain sync of this pipe (no graph)
pipe.sync(parents=True)           # every ancestor in dependency order, then this pipe
pipe.sync(children=1)             # this pipe, then its direct children

pipeline = mrsm.Pipeline(pipe, parents=True)
print(pipeline.plan())            # a dry run: node | action | bounds | chunks | reason
run = pipeline.sync(workers=4)    # a SuccessTuple with `run.run_id`, `run.inserted`, ...
run = pipeline.sync(on_event=print)   # every event live, as a dict (see `_events.py`)
success, msg = pipeline.save('daily')  # keep the selection on the instance

daily = mrsm.Pipeline('daily')    # load the saved Pipeline
daily.sync()
```

The engine is Rust-only: `parents=`, `children=` and `Pipeline` run in the Rust core. A bare
`pipe.sync()` never uses the engine.

The engine reads the graph from the instance, so every pipe in the selection (and the pipes it
reads) must be registered. `Pipeline.sync()` registers member pipes that are not registered yet
(not for a saved Pipeline, whose members must already exist); `Pipeline.plan()` and
`Pipeline.pipes` never register anything.
"""

from __future__ import annotations

from datetime import datetime, timedelta

import meerschaum as mrsm
from meerschaum.connectors.parse import parse_instance_keys
from meerschaum.utils.typing import Any, Dict, List, Optional, Union
from ._engine import build_request, call, since_text
from ._events import EVENT_KEYS, EVENT_NAMES, decode_event
### Older pickles of a RunResult name `_rebuild_run_result` here.
from ._records import Plan, PlannedNode, RunResult, _decode_events, _rebuild_run_result
from ._selection import _pipe_ref, _registry_of
from ._workflow import Pipeline

__all__ = (
    'Pipeline', 'Plan', 'PlannedNode', 'RunResult', 'get_pipelines', 'get_runs',
    'sync_with_graph', 'EVENT_KEYS', 'EVENT_NAMES', 'decode_event',
)


def get_pipelines(instance: Union[str, Any, None] = None) -> List[Pipeline]:
    """
    Return the Pipelines saved on `instance` (default: the configured instance), sorted by name.

    Parameters
    ----------
    instance: Union[str, InstanceConnector, None], default None
        The instance whose saved Pipelines to list.

    Returns
    -------
    A list of `Pipeline` objects, each with its `name` and `definition`.

    Examples
    --------
    >>> for pipeline in mrsm.get_pipelines(instance='sql:main'):
    ...     print(pipeline.name, len(pipeline.members))
    """
    from meerschaum.core.Pipeline._saved import list_pipelines
    registry = _registry_of(instance)
    return [
        Pipeline._from_definitions([definition], registry)
        for _, definition in sorted(list_pipelines(registry).items())
    ]


def get_runs(
    instance: Union[str, Any, None] = None,
    limit: int = 20,
    status: Optional[str] = None,
    pipeline: Union[str, Pipeline, None] = None,
    pipe: Union[mrsm.Pipe, str, None] = None,
    since: Union[datetime, timedelta, str, None] = None,
) -> List[Dict[str, Any]]:
    """
    Recent engine runs on `instance` (default: the configured instance), newest first.

    Parameters
    ----------
    instance: Union[str, InstanceConnector, None], default None
        The instance that keeps the run history.

    limit: int, default 20
        The most runs to return.

    status: Optional[str], default None
        Only `'running'`, `'succeeded'` or `'failed'` runs.

    pipeline: Union[str, Pipeline, None], default None
        Only the runs of this saved Pipeline (a name or a `Pipeline`).

    pipe: Union[mrsm.Pipe, str, None], default None
        Only the runs which targeted or contained this pipe (a `Pipe` or a `pipe_ref`).

    since: Union[datetime, timedelta, str, None], default None
        Only runs started at or after this time: a `datetime` (naive means UTC), a
        `timedelta` (that long ago, e.g. `timedelta(hours=1)`) or an ISO 8601 string.

    Returns
    -------
    Run summaries: `run` (the stored row), `status`, `duration_seconds` and `counts`
    (nodes by status). See `Pipeline.get_runs()`.

    Examples
    --------
    >>> from datetime import timedelta
    >>> failed = mrsm.get_runs(status='failed', since=timedelta(days=1))
    """
    connector = (
        parse_instance_keys(instance)
        if isinstance(instance, (str, type(None)))
        else instance
    )
    request = build_request(connector)
    request['limit'] = limit
    if status is not None:
        request['status'] = status
    if pipeline is not None:
        request['run_name'] = pipeline.name if isinstance(pipeline, Pipeline) else str(pipeline)
    if pipe is not None:
        request['pipe'] = pipe if isinstance(pipe, str) else _pipe_ref(pipe)
    since = since_text(since)
    if since is not None:
        request['since'] = since
    return call('engine_runs', request)


def sync_with_graph(
    pipe: mrsm.Pipe,
    df: Any,
    parents: Union[bool, int, None] = None,
    children: Union[bool, int, None] = None,
    **kwargs: Any
) -> RunResult:
    """
    `Pipe.sync(parents=..., children=...)`: run `pipe` and its ancestors and / or descendants
    through the Syncing Engine. A `df` is not supported (the engine fetches each node itself):
    sync the data with a bare `pipe.sync(df)` first.
    """
    from meerschaum.core.Pipe._sync import InferFetch
    if df is not InferFetch and df is not None:
        raise ValueError(
            "`pipe.sync(df, parents=..., children=...)` is not supported: the Syncing Engine "
            "fetches each node itself. Sync the DataFrame with a bare `pipe.sync(df)`."
        )
    kwargs.pop('debug', None)
    return Pipeline(pipe, parents=parents, children=children).sync(**kwargs)
