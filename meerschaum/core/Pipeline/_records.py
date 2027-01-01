"""Plan nodes, plans and run results decoded from the Syncing Engine."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple, Union
from ._engine import call
from ._events import with_seconds
from ._selection import _pipe_from_ref, _pipe_ref

if TYPE_CHECKING:
    from ._workflow import Pipeline

#: Outcome counts `RunResult` totals over the nodes of a run.
_RUN_TOTALS = ('inserted', 'updated', 'upserted', 'deleted')


def _bounds_text(bounds: Optional[Dict[str, Any]]) -> str:
    """The `[begin, end)` text of a planned node's bounds."""
    if not bounds:
        return ''
    begin = bounds.get('begin', None)
    end = bounds.get('end', None)
    return f"[{_bound_text(begin)}, {_bound_text(end)})"


def _bound_text(bound: Any) -> str:
    if isinstance(bound, dict):
        if 'Default' in bound or bound.get('kind', None) == 'default':
            return 'default'
        values = list(bound.values())
        return str(values[0]) if len(values) == 1 else str(bound)
    if bound is None:
        return 'None'
    return str(bound)


class PlannedNode:
    """
    One node of a `Plan`: a pipe, the action the planner chose for it and why.

    Attributes
    ----------
    pipe_ref: str
        `instance|connector_keys|metric_key|location_key`.

    pipe: mrsm.Pipe
        The pipe (built on first access).

    action: str
        `root`, `skip`, `incremental`, `backfill`, `flush`, `flush_pending` (`rebuild*` aliases), or `observe`.

    bounds: Optional[Dict[str, Any]]
        The overall sync window (`None` when nothing syncs).

    chunks: int
        How many chunks the window is split into (0 when the sync chooses its own).

    reason: str
        The planner's human-readable reason.

    provisional: bool
        `True` for a child planned against current state, which is re-planned when its parents
        finish.

    raw: Dict[str, Any]
        The engine's full record of the node (ranges, cursors, definition hashes, warnings).
    """

    def __init__(self, raw: Dict[str, Any]):
        self.raw = raw
        self.pipe_ref: str = raw['pipe_ref']
        self.action: str = raw['action']
        self.bounds: Optional[Dict[str, Any]] = raw.get('bounds', None)
        self.chunks: int = len(raw.get('chunks', None) or [])
        self.reason: str = raw.get('reason', '')
        self.provisional: bool = bool(raw.get('provisional', False))
        self.requires_confirmation: bool = bool(raw.get('requires_confirmation', False))
        self._pipe: Optional[mrsm.Pipe] = None

    @property
    def pipe(self) -> mrsm.Pipe:
        if self._pipe is None:
            self._pipe = _pipe_from_ref(self.pipe_ref)
        return self._pipe

    def to_dict(self) -> Dict[str, Any]:
        """The plan table row of this node."""
        return {
            'node': str(self.pipe),
            'pipe_ref': self.pipe_ref,
            'action': self.action + ('*' if self.provisional else ''),
            'bounds': _bounds_text(self.bounds),
            'chunks': self.chunks,
            'reason': self.reason,
        }

    def __repr__(self) -> str:
        return f"PlannedNode({self.pipe_ref!r}, action={self.action!r})"


class Plan:
    """
    A dry run: what the engine would do, with no data movement.

    `str(plan)` is the plan table (`node | action | bounds | chunks | reason`, `*` marks a
    provisional plan).

    Attributes
    ----------
    nodes: List[PlannedNode]
        The nodes in dependency order.

    edges: List[Tuple[str, str]]
        The `(parent, child)` pairs inside the selection.

    flat: bool
        `True` for a selection with no traversal and no dependencies between its members:
        every node syncs on its own, like `mrsm sync pipes`.

    warnings: List[str]
        Graph and selection warnings (including one per member pipe that is not registered).

    unregistered: List[mrsm.Pipe]
        Member pipes that are not registered on their instance, so the engine cannot plan
        them yet. `Pipeline.sync()` registers them first (except for a saved Pipeline, whose
        members must already be registered); `pipe.register()` registers one now.
    """

    def __init__(
        self,
        data: Dict[str, Any],
        pipeline: Optional['Pipeline'] = None,
        options: Optional[Dict[str, Any]] = None,
        unregistered: Optional[List[mrsm.Pipe]] = None,
    ):
        self.raw = data
        plan = data['plan']
        self.text: str = data.get('text', '')
        self.nodes: List[PlannedNode] = [PlannedNode(node) for node in plan['nodes']]
        self.edges: List[Tuple[str, str]] = [tuple(edge) for edge in plan.get('edges', [])]
        self.flat: bool = bool(plan.get('flat', False))
        self.warnings: List[str] = list(data.get('warnings', None) or [])
        self.unregistered: List[mrsm.Pipe] = list(unregistered or [])
        self._pipeline = pipeline
        self._options = options or {}
        self._unregistered_warnings: List[str] = [
            _unregistered_warning(pipe, pipeline)
            for pipe in self.unregistered
        ]
        self.warnings.extend(self._unregistered_warnings)

    @property
    def pipes(self) -> List[mrsm.Pipe]:
        """The pipes of the plan, in dependency order (`unregistered` pipes are not planned)."""
        return [node.pipe for node in self.nodes]

    def node(self, pipe: Union[mrsm.Pipe, str]) -> Optional[PlannedNode]:
        """The planned node of a pipe (or `pipe_ref`)."""
        pipe_ref = pipe if isinstance(pipe, str) else _pipe_ref(pipe)
        for node in self.nodes:
            if node.pipe_ref == pipe_ref:
                return node
        return None

    def to_dicts(self) -> List[Dict[str, Any]]:
        """The plan table as a list of rows."""
        return [node.to_dict() for node in self.nodes]

    def to_dataframe(
        self,
        as_polars: Optional[bool] = None,
        as_pandas: Optional[bool] = None,
    ) -> Any:
        """
        The plan table (`node`, `action`, `bounds`, `chunks`, `reason`) as a DataFrame of the
        `meerschaum:dataframe` library (Polars for a new root); `as_polars=True` or
        `as_pandas=True` asks for one.
        """
        from meerschaum.utils.dataframe import resolve_dataframe_library, ensure_dataframe_library
        columns = ['node', 'action', 'bounds', 'chunks', 'reason']
        library = resolve_dataframe_library(as_polars=as_polars, as_pandas=as_pandas)
        module = ensure_dataframe_library(library)
        if library == 'polars':
            schema = {
                'node': module.String,
                'action': module.String,
                'bounds': module.String,
                'chunks': module.Int64,
                'reason': module.String,
            }
            rows = [{col: row.get(col) for col in columns} for row in self.to_dicts()]
            return module.DataFrame(rows, schema=schema, strict=False)
        return module.DataFrame(self.to_dicts(), columns=columns)

    def execute(self, **kwargs: Any) -> 'RunResult':
        """
        Run the pipeline this plan came from with the options it was planned with
        (the engine re-plans against current state as the run proceeds).
        """
        if self._pipeline is None:
            raise ValueError("This plan does not belong to a pipeline.")
        options = {**self._options, **kwargs}
        return self._pipeline.sync(**options)

    def __len__(self) -> int:
        return len(self.nodes)

    def __iter__(self):
        return iter(self.nodes)

    def __str__(self) -> str:
        if not self._unregistered_warnings:
            return self.text
        text = self.text if (not self.text or self.text.endswith('\n')) else self.text + '\n'
        return text + ''.join(f"warning: {warning}\n" for warning in self._unregistered_warnings)

    def __repr__(self) -> str:
        return f"Plan({len(self.nodes)} nodes)"


def _unregistered_warning(pipe: mrsm.Pipe, pipeline: Optional['Pipeline']) -> str:
    """The plan warning of a member pipe that is not registered."""
    owner = pipeline._owner_of(pipe) if pipeline is not None else None
    if owner is not None:
        return (
            f"{pipe} is not registered; register it before syncing "
            f"Pipeline '{owner}' (or remove it from the Pipeline)."
        )
    return (
        f"{pipe} is not registered; `Pipeline.sync()` registers it first "
        "(or call `pipe.register()` to plan it now)."
    )


class RunResult(tuple):
    """
    The result of an engine run: a `SuccessTuple` (`success, message = run` still unpacks)
    with the run's details. `pipe.sync(parents=..., children=...)`, `Pipeline.sync()` and
    `Plan.execute()` return one.

    Attributes
    ----------
    success: bool
        Whether the run succeeded (a failed node fails the run).

    message: str
        The run summary.

    run_id: Optional[str]
        The ID in the run history (`Pipeline.get_run(run_id)`); `None` if the run never started.

    plan: Optional[Plan]
        The plan that was executed.

    inserted, updated, upserted, deleted: Optional[int]
        Rows inserted (updated, ...) by every node of the run together, like the same fields of
        the `SyncResult` a plain `pipe.sync()` returns. `None` if the run never started.

    duration: float
        How long the run took, in wall-clock seconds (nodes that run in parallel overlap, so
        this is not the sum of the nodes' durations).

    outcomes: List[Dict[str, Any]]
        One entry per node that synced, in completion order: `pipe_ref`, `pipe` (`str(pipe)`)
        and `result` (`success`, `message`, `inserted`, `updated`, `upserted`, `deleted`,
        `changed_intervals`, `duration` (float seconds, or `None`), `begin`, `end`).

    critical_path: List[str]
        The `pipe_ref`s of the plan's critical path.

    warnings: List[str]
        Graph, selection and state warnings.

    record: Optional[Dict[str, Any]]
        The persisted run row and node rows.

    callback_error: Optional[Exception]
        The exception an `on_event` callback raised (the run continued without it), else
        `None`.
    """

    success: bool
    message: str

    def __new__(cls, success: bool, message: str, data: Optional[Dict[str, Any]] = None, **kwargs):
        self = super().__new__(cls, (bool(success), message))
        data = data or {}
        self.success = bool(success)
        self.message = message
        self.run_id = data.get('run_id', None)
        self.outcomes = [with_seconds(outcome) for outcome in data.get('outcomes', None) or []]
        self.critical_path = list(data.get('critical_path', None) or [])
        self.warnings = list(data.get('warnings', None) or [])
        self.duration = float(data.get('duration_seconds', 0.0) or 0.0)
        self.record = data.get('record', None)
        self.plan = Plan(data, **kwargs) if data.get('plan', None) else None
        ran = 'outcomes' in data
        for field in _RUN_TOTALS:
            setattr(self, field, _total(self.outcomes, field) if ran else None)
        self._data = data
        self._instance_request: Optional[Dict[str, Any]] = None
        self.callback_error: Optional[BaseException] = None
        return self

    def __reduce__(self):
        ### The details are JSON data; the pipeline back-reference is dropped.
        return (_rebuild_run_result, (self.success, self.message, self._data))

    @property
    def result(self) -> 'RunResult':
        """The run result (this object: it is already `SuccessTuple`-compatible)."""
        return self

    def get_outcome(self, pipe: Union[mrsm.Pipe, str]) -> Optional[Dict[str, Any]]:
        """The outcome of a node of the run."""
        pipe_ref = pipe if isinstance(pipe, str) else _pipe_ref(pipe)
        for outcome in self.outcomes:
            if outcome['pipe_ref'] == pipe_ref:
                return outcome
        return None

    def to_dict(self) -> Dict[str, Any]:
        """The run's summary fields as a dictionary."""
        return {
            'success': self.success,
            'message': self.message,
            'run_id': self.run_id,
            **{field: getattr(self, field) for field in _RUN_TOTALS},
            'duration': self.duration,
        }

    def events(self, after_seq: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        The run's persisted events (`run_started`, `node_started`, `node_finished`,
        `run_finished`, ...) in order, read from the instance after the run
        (`system.engine.events` sets how fine-grained they are). Each row has the keys of a live
        `on_event` event (`event`, `run_id`, `seq`, `ts`, `pipe_ref` and the event's own
        fields) plus `payload`, the event's own fields as one dict. `ts` is the ISO 8601 text
        the instance stored.

        To receive every event live while the run is going, pass `on_event=` to
        `Pipeline.sync()` (or `pipe.sync(parents=..., children=...)`).
        """
        if self.run_id is None or self._instance_request is None:
            return []
        request = {**self._instance_request, 'run_id': self.run_id}
        if after_seq is not None:
            request['after_seq'] = after_seq
        return _decode_events(call('engine_run_events', request))

    def __repr__(self) -> str:
        return f"RunResult(success={self.success}, run_id={self.run_id!r}, message={self.message!r})"


def _total(outcomes: List[Dict[str, Any]], field: str) -> int:
    """The sum of one count over the nodes of a run."""
    total = 0
    for outcome in outcomes:
        value = (outcome.get('result', None) or {}).get(field, None)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            total += int(value)
    return total


def _rebuild_run_result(success: bool, message: str, data: Dict[str, Any]) -> RunResult:
    return RunResult(success, message, data)


def _decode_events(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Decode persisted event rows (`{ts, run_id, seq, pipe_ref, event, payload}`): `payload` is
    parsed and its fields are also set at the top level, as in the live `on_event` events (the
    row's own keys win), with a node result's `duration` in float seconds.
    """
    events = []
    for row in rows:
        payload = row.get('payload', None)
        try:
            decoded = json.loads(payload) if isinstance(payload, str) and payload else payload
        except ValueError:
            decoded = payload
        decoded = with_seconds(decoded)
        fields = (
            {key: value for key, value in decoded.items() if key not in row}
            if isinstance(decoded, dict)
            else {}
        )
        events.append({**row, **fields, 'payload': decoded})
    return events
