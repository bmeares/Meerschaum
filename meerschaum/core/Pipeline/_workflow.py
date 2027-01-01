"""Select Pipeline members, plan and sync them, and query the run history."""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, Iterable, List, Optional, SuccessTuple, Union
from ._engine import build_request, call, get_depth, since_text
from ._events import EventCallback
from ._records import Plan, RunResult, _decode_events
from ._selection import (
    _common, _instance_of, _pipe_from_ref, _pipe_ref, _read_definition, _registry_of,
    _split_selection,
)

_UNSET_BOUND = object()


class Pipeline:
    """
    A selection over the pipe graph: member pipes plus traversal depths (design §5.2, D4).

    Parameters
    ----------
    pipes: Union[str, mrsm.Pipe, Iterable[...], None], default None
        What to select:

        - a `str` without `|` is the **name of a saved Pipeline**, loaded from `instance`
          (`mrsm.Pipeline('daily')`; `ValueError` if it does not exist);
        - a `str` with `|` is a pipe reference, `'instance|connector|metric|location'`;
        - a `Pipe`, or a `(connector_keys, metric_key[, location_key])` tuple, is one member;
        - a list may mix all of these: the members of every named Pipeline plus the given
          pipes (the dictionary `mrsm.get_pipes()` returns works too).

    parents: Union[bool, int, None], default None
        `True` includes every ancestor of the members; an `int` includes that many generations.
        For a saved Pipeline, `None` keeps its saved setting and `False` turns traversal off.

    children: Union[bool, int, None], default None
        `True` includes every descendant of the members; an `int` that many generations.
        For a saved Pipeline, `None` keeps its saved setting and `False` turns traversal off.

    tags, connector_keys, metric_keys, location_keys: Union[str, List[str], None], default None
        Select the members by the same filters as `-t`, `-c`, `-m` and `-l`
        (negate a value with a leading `_`). Used when `pipes` is not provided.

    instance: Union[str, InstanceConnector, None], default None
        The instance that keeps the engine state and the saved Pipelines (default: the member
        pipes' instance, else the configured one). Saved Pipelines are loaded from here.

    name: Optional[str], default None
        The name to save this selection under (`save()`), also used in its run IDs.
        Without `pipes` or filters, `Pipeline(name='daily')` loads the saved Pipeline.

    graph: Optional[bool], default None
        Whether the run respects the dependencies between the members even without traversal
        (a child member waits for its parent member and is capped at its watermark).
        A saved Pipeline keeps its `graph` setting (default `True`), like
        `mrsm sync pipelines NAME`; an unsaved selection without `parents` / `children` syncs
        each member on its own, like `mrsm sync pipes`.

    Examples
    --------
    >>> pipeline = mrsm.Pipeline(pipe, parents=True)
    >>> plan = pipeline.plan()
    >>> run = pipeline.sync(workers=4)
    >>> run.success, run.run_id, run.inserted
    >>> pipeline.save('daily')
    >>> mrsm.Pipeline('daily').sync()
    """

    def __init__(
        self,
        pipes: Union[str, mrsm.Pipe, Iterable[Any], None] = None,
        parents: Union[bool, int, None] = None,
        children: Union[bool, int, None] = None,
        tags: Union[str, List[str], None] = None,
        connector_keys: Union[str, List[str], None] = None,
        metric_keys: Union[str, List[str], None] = None,
        location_keys: Union[str, List[str], None] = None,
        instance: Union[str, Any, None] = None,
        name: Optional[str] = None,
        graph: Optional[bool] = None,
    ):
        if name is not None and not isinstance(name, str):
            raise TypeError(f"A Pipeline name must be a string (got {name!r}).")
        names, targets = _split_selection(pipes)
        filters = {
            'tags': tags,
            'connector_keys': connector_keys,
            'metric_keys': metric_keys,
            'location_keys': location_keys,
        }
        filters = {k: ([v] if isinstance(v, str) else v) for k, v in filters.items() if v}
        if not names and not targets and not filters:
            if not name:
                raise ValueError(
                    "A Pipeline needs member pipes, a tags / keys filter or the name of a saved "
                    "Pipeline, e.g. `mrsm.Pipeline(pipe)`, `mrsm.Pipeline(tags=['daily'])` or "
                    "`mrsm.Pipeline('daily')`."
                )
            names = [name]
        if names and filters:
            raise ValueError(
                "A saved Pipeline cannot be combined with a tags / keys filter: "
                "pass the extra pipes themselves."
            )
        definitions = []
        registry = None
        if names:
            registry = _registry_of(instance)
            seen = set()
            for saved_name in names:
                if saved_name in seen:
                    continue
                seen.add(saved_name)
                definitions.append(_read_definition(saved_name, registry))
        self._configure(
            definitions,
            targets,
            filters,
            parents=parents,
            children=children,
            instance=(registry if registry is not None else instance),
            name=name,
            graph=graph,
        )

    def _configure(
        self,
        definitions: List[Dict[str, Any]],
        targets: List[Any],
        filters: Dict[str, Any],
        parents: Union[bool, int, None] = None,
        children: Union[bool, int, None] = None,
        instance: Union[str, Any, None] = None,
        name: Optional[str] = None,
        graph: Optional[bool] = None,
    ) -> None:
        """Set the selection: saved definitions (in order), extra members and filters."""
        names = [definition['name'] for definition in definitions]
        ### A member given as a `Pipe` object keeps that object (and its in-memory parameters);
        ### the other members of a saved Pipeline are built from their references.
        given = {
            _pipe_ref(target): target
            for target in targets
            if isinstance(target, mrsm.Pipe)
        }
        members: List[Any] = []
        seen = set()
        loaded: Dict[str, mrsm.Pipe] = {}
        for definition in definitions:
            for ref in definition.get('targets', None) or []:
                if ref in seen:
                    continue
                seen.add(ref)
                if ref in given:
                    members.append(given[ref])
                    continue
                member = _pipe_from_ref(ref)
                members.append(member)
                loaded[ref] = member
        for target in targets:
            if isinstance(target, mrsm.Pipe):
                ref = _pipe_ref(target)
                if ref in seen:
                    continue
                seen.add(ref)
            members.append(target)
        self._definitions: List[Dict[str, Any]] = [deepcopy(d) for d in definitions]
        self._loaded = loaded
        self._sources: List[Any] = list(names) + list(targets)
        self._targets: List[Any] = members
        self._filters: Dict[str, Any] = filters
        self.parents = (
            get_depth(parents)
            if parents is not None or not definitions
            else _common([get_depth(d.get('parents')) for d in definitions], 'parents', names)
        )
        self.children = (
            get_depth(children)
            if children is not None or not definitions
            else _common([get_depth(d.get('children')) for d in definitions], 'children', names)
        )
        self._graph: Optional[bool] = None if graph is None else bool(graph)
        if name is None and len(definitions) == 1 and not targets:
            name = definitions[0]['name']
        self.name: Optional[str] = name
        if definitions:
            self.instance = _registry_of(instance)
        else:
            pipe_targets = [target for target in members if isinstance(target, mrsm.Pipe)]
            self.instance = _instance_of(pipe_targets, instance)

    @classmethod
    def _from_definitions(
        cls,
        definitions: List[Dict[str, Any]],
        instance: Any,
        name: Optional[str] = None,
    ) -> 'Pipeline':
        """A Pipeline bound to saved definitions which were already read."""
        pipeline = cls.__new__(cls)
        pipeline._configure(definitions, [], {}, instance=instance, name=name)
        return pipeline

    @classmethod
    def load(cls, name: str, instance=None) -> 'Pipeline':
        """
        Load the saved Pipeline `name` from `instance` (default: the configured instance).
        The same as `mrsm.Pipeline(name, instance=instance)`.
        """
        return cls(name, instance=instance)

    @property
    def definition(self) -> Optional[Dict[str, Any]]:
        """
        The saved definition this Pipeline was loaded from or saved as (`name`, `registry`,
        `id`, `revision`, `targets`, `parents`, `children`, `description`, `defaults`, ...),
        or `None` for an unsaved selection (or one combined from several saved Pipelines).
        """
        return self._definitions[0] if len(self._definitions) == 1 else None

    @definition.setter
    def definition(self, value: Optional[Dict[str, Any]]) -> None:
        self._bind([value] if value else [])

    def _bind(self, definitions: List[Dict[str, Any]]) -> None:
        """Bind this object to saved definitions (after a save, a rename, a refresh, ...)."""
        self._definitions = list(definitions)

    def _owner_of(self, pipe: Any) -> Optional[str]:
        """
        The name of the saved Pipeline that `pipe` was loaded from as a member reference
        (`None` for a pipe given as a `Pipe` object, or one which is not a member).
        A member loaded from a reference must be registered already: registering it would
        create an empty pipe, so `sync()` refuses instead.
        """
        if not isinstance(pipe, mrsm.Pipe):
            return None
        ref = _pipe_ref(pipe)
        if self._loaded.get(ref, None) is not pipe:
            return None
        for definition in self._definitions:
            if ref in (definition.get('targets', None) or []):
                return definition.get('name', None)
        return self.name or ''

    @property
    def graph(self) -> bool:
        """
        Whether runs respect the dependencies between members even without traversal
        (see the `graph` argument).
        """
        if self._graph is not None:
            return self._graph
        if not self._definitions:
            return False
        return _common([d.get('graph', True) for d in self._definitions],
                       'graph', [d['name'] for d in self._definitions])

    @graph.setter
    def graph(self, value: Optional[bool]) -> None:
        self._graph = None if value is None else bool(value)

    @property
    def members(self) -> List[Any]:
        """
        The member pipes (or keys) the selection starts from, before traversal
        (empty for a tags / keys filter). Also available as `targets`.

        Assign a new list (`Pipe` objects, key tuples or `pipe_ref` strings) to change the
        selection, then `save()` to keep the change:

        ```python
        daily = mrsm.Pipeline('daily')
        daily.members = daily.members + [mrsm.Pipe('sql:main', 'weekly')]
        daily.save()
        ```
        """
        return list(self._targets)

    @members.setter
    def members(self, pipes: Any) -> None:
        names, targets = _split_selection(pipes)
        if names:
            raise ValueError(
                "Members are pipes (Pipe objects, key tuples or pipe references), not the names "
                "of saved Pipelines: combine saved Pipelines with `mrsm.Pipeline([...])`."
            )
        members: List[Any] = []
        seen = set()
        for target in targets:
            if isinstance(target, mrsm.Pipe):
                ref = _pipe_ref(target)
                if ref in seen:
                    continue
                seen.add(ref)
            members.append(target)
        self._loaded = {
            ref: member
            for ref, member in self._loaded.items()
            if any(target is member for target in members)
        }
        self._targets = members
        self._filters = {}
        self._sources = list(members)

    @property
    def targets(self) -> List[Any]:
        """The member pipes (or keys) the selection starts from (the same as `members`)."""
        return list(self._targets)

    @targets.setter
    def targets(self, pipes: Any) -> None:
        self.members = pipes

    @property
    def pipes(self) -> List[mrsm.Pipe]:
        """
        Every pipe the selection resolves to (members plus the traversed parents and children),
        in dependency order. This plans the selection, registering nothing: member pipes that
        are not registered yet come last (their dependencies are unknown until they are).
        """
        plan = self.plan()
        planned = plan.pipes
        return planned + [pipe for pipe in plan.unregistered if pipe not in planned]

    def _unregistered(self) -> List[mrsm.Pipe]:
        """Member pipes that are not registered on their instance (temporary pipes excluded)."""
        return [
            target
            for target in self._targets
            if isinstance(target, mrsm.Pipe)
            and not target.temporary
            and target.get_id() is None
        ]

    def _execution_defaults(self, explicit: Dict[str, Any]) -> Dict[str, Any]:
        """The saved execution defaults of the bound definitions (explicit options win)."""
        from meerschaum.core.Pipeline._saved import validate_execution_defaults
        merged: Dict[str, Any] = {}
        owners: Dict[str, str] = {}
        for definition in self._definitions:
            defaults = validate_execution_defaults(definition.get('defaults', None) or {})
            for key, value in defaults.items():
                if key in merged and merged[key] != value and key not in explicit:
                    raise ValueError(
                        f"The saved Pipelines '{owners[key]}' and '{definition['name']}' have "
                        f"different defaults for `{key}`; pass `{key}=` to choose one."
                    )
                if key not in merged:
                    merged[key] = value
                    owners[key] = definition['name']
        return merged

    def _request(self, targets: Optional[List[Any]] = None, **kwargs: Any) -> Dict[str, Any]:
        if self._definitions:
            kwargs = {**self._execution_defaults(kwargs), **kwargs}
            kwargs["pipeline_definitions"] = deepcopy(self._definitions)
        run_name = self.name or ('combined' if len(self._definitions) > 1 else None)
        if run_name:
            kwargs.setdefault("run_name", run_name)
        if self.graph:
            kwargs.setdefault("graph", True)
        parents = kwargs.pop('parents', self.parents)
        children = kwargs.pop('children', self.children)
        for reserved in ('instance', 'targets', 'filters'):
            if reserved in kwargs:
                raise ValueError(f"Set Pipeline {reserved} on the definition, not as an execution option.")
        return build_request(
            self.instance,
            targets=(self._targets if targets is None else targets),
            filters=self._filters,
            parents=parents,
            children=children,
            **kwargs
        )

    def _register_targets(self) -> Optional[SuccessTuple]:
        """The engine reads the graph from the instance, so register the members first."""
        for target in self._targets:
            if not isinstance(target, mrsm.Pipe) or target.temporary:
                continue
            if target.get_id() is None:
                owner = self._owner_of(target)
                if owner is not None:
                    return False, (
                        f"{target} is a member of Pipeline '{owner}' but is not registered "
                        f"on '{target.instance_keys}'. Register it, or remove it from the "
                        "Pipeline."
                    )
                success, message = target.register()
                if not success:
                    return False, message
        return None

    def plan(
        self,
        begin: Any = _UNSET_BOUND,
        end: Any = _UNSET_BOUND,
        expected: bool = False,
        **kwargs: Any
    ) -> Plan:
        """
        Plan the run without moving any data (and without registering anything).

        Parameters
        ----------
        begin, end: Union[datetime, int, str, None], default None
            Optionally bound the sync window. `None` and `''` leave it to the planner
            (a root syncs from its sync time minus the backtrack).

        expected: bool, default False
            If `False`, every node is planned against the state as it is now: a node whose
            parents run first is provisional (`*`) and is planned again by the executor once
            they finish. If `True`, return what `mrsm plan pipes` prints: each provisional node
            re-planned as if every node that runs before it synced new rows after its
            watermark, so its window starts where the executor will start it (often the start
            of a parent's chunk-grid cell). Only the start is predicted; the executor caps the
            end at the parents' new watermarks.

        Returns
        -------
        A `Plan` (`str(plan)` is the table; `plan.nodes` is the data). Member pipes that are
        not registered yet are in `plan.unregistered` and named in `plan.warnings`.
        """
        options = {key: value for key, value in {'begin': begin, 'end': end, **kwargs}.items()
                   if value is not _UNSET_BOUND}
        unregistered = self._unregistered()
        request = self._request(
            targets=(
                [target for target in self._targets if target not in unregistered]
                if unregistered
                else None
            ),
            **options
        )
        if expected:
            request['expected'] = True
        data = call('engine_plan', request)
        return Plan(
            data,
            pipeline=self,
            options={
                key: value
                for key, value in options.items()
                if value not in (None, '')
            },
            unregistered=unregistered,
        )

    def sync(self, begin: Any = _UNSET_BOUND, end: Any = _UNSET_BOUND, **kwargs: Any) -> RunResult:
        """
        Plan and run the selection, registering member pipes that are not registered yet
        (a saved Pipeline's members must already be registered).

        Parameters
        ----------
        begin, end: Union[datetime, int, str, None]
            Bound the sync window of the root nodes (other nodes are clamped to it).
            `None` and `''` leave the window to the planner: a root syncs from its sync time
            minus the backtrack, as a bare `pipe.sync()` does by default. (A bare
            `pipe.sync(begin=None)` means "no lower bound"; in an engine run it does not.)

        workers: Optional[int], default None
            Run up to this many nodes at once (default `system.engine.workers`).

        force, retries, min_seconds, check_existing, enforce_dtypes, chunksize, params, yes, skip_flush:
            `Pipe.sync()` options per node. `yes`/`force` confirms an opted-in `flush` (else `flush_pending`);
            `skip_flush=True` dismisses a pending flush and advances the stored definition hash on success.

        resume: Optional[str], default None
            Re-plan only the nodes that failed or never ran in this earlier run ID.

        on_event: Optional[Callable[[Dict[str, Any]], Any]], default None
            Called with every event of the run as it happens (`run_started`, `node_planned`,
            `node_started`, `chunk_started`, `chunk_finished`, `node_finished`, `node_failed`,
            `node_skipped`, `watermark_advanced`, ..., `run_finished`), each a `dict` with
            `event`, `run_id`, `seq`, `ts` (an aware UTC `datetime`), `pipe_ref` and the
            event's own fields. It runs on this thread; the sync work runs on the engine's
            threads without the GIL. If it raises an `Exception`, the run continues, the error
            is warned about once and kept in `RunResult.callback_error`, and no further events
            are delivered. `KeyboardInterrupt` cancels the run.

        Returns
        -------
        A `RunResult`: a `SuccessTuple` with `run_id`, `plan`, `outcomes`, `events()`, the
        totals `inserted`, `updated`, `upserted` and `deleted` over every node, and `duration`
        (the run's wall-clock seconds).
        """
        on_event = kwargs.pop('on_event', None)
        failure = self._register_targets()
        if failure is not None:
            return RunResult(*failure)
        options = {key: value for key, value in {'begin': begin, 'end': end, **kwargs}.items()
                   if value is not _UNSET_BOUND}
        try:
            request = self._request(**options)
        except ValueError as e:
            return RunResult(False, str(e))
        callback = EventCallback(on_event) if on_event is not None else None
        if callback is None:
            data = call('engine_run', request)
        else:
            data = call('engine_run', request, on_event=callback)
            if callback.warning is not None:
                data['warnings'] = list(data.get('warnings', None) or []) + [callback.warning]
        run = RunResult(data['success'], data['message'], data, pipeline=self)
        run._instance_request = self._instance_request()
        if callback is not None:
            run.callback_error = callback.error
        return run

    def run(self, begin: Any = _UNSET_BOUND, end: Any = _UNSET_BOUND, **kwargs: Any) -> RunResult:
        """An alias of `Pipeline.sync()`."""
        return self.sync(begin=begin, end=end, **kwargs)

    def _instance_request(self) -> Dict[str, Any]:
        return build_request(self.instance)

    from ._registration import (
        _members_to_save, _settings_to_carry, save, exists, delete, rename, copy,
        analyze, apply_analysis, schedule,
    )

    def get_runs(
        self,
        limit: int = 20,
        status: Optional[str] = None,
        all_runs: bool = False,
        since: Union[datetime, timedelta, str, None] = None,
    ) -> List[Dict[str, Any]]:
        """
        Recent runs on the instance, newest first.

        Parameters
        ----------
        limit: int, default 20
            The most runs to return.

        status: Optional[str], default None
            Only `'running'`, `'succeeded'` or `'failed'` runs.

        all_runs: bool, default False
            By default a named Pipeline returns its own runs (those of the saved Pipeline, or
            whose run IDs carry its name), and an unnamed one the runs which targeted or
            contained one of its member pipes. If `True` (or the selection is a tags / keys
            filter), return every run on the instance.

        since: Union[datetime, timedelta, str, None], default None
            Only runs started at or after this time: a `datetime` (naive means UTC), a
            `timedelta` (that long ago, e.g. `timedelta(hours=1)`) or an ISO 8601 string.

        Returns
        -------
        Run summaries: `run` (the stored row), `status`, `duration_seconds` and `counts`
        (nodes by status).
        """
        request = self._instance_request()
        request['limit'] = limit
        if status is not None:
            request['status'] = status
        since = since_text(since)
        if since is not None:
            request['since'] = since
        if all_runs:
            return call('engine_runs', request)
        if self.name:
            ### The runs of the saved Pipeline (and of combined selections that included it), or
            ### those whose run IDs carry the name.
            request['run_name'] = self.name
            return call('engine_runs', request)
        pipe_targets = [t for t in self._targets if isinstance(t, mrsm.Pipe)]
        if len(pipe_targets) != 1 or len(self._targets) != 1:
            runs = call('engine_runs', request)
            if pipe_targets:
                refs = {_pipe_ref(pipe) for pipe in pipe_targets}
                runs = [
                    run for run in runs
                    if refs.intersection(run['run'].get('targets', []) or [])
                ]
            return runs
        request['pipe'] = _pipe_ref(pipe_targets[0])
        return call('engine_runs', request)

    def get_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        """
        One run with its node rows and the planned-vs-actual Gantt bars
        (`None` if the run is unknown).
        """
        request = self._instance_request()
        request['run_id'] = run_id
        return call('engine_run_detail', request)

    def get_events(self, run_id: str, after_seq: Optional[int] = None) -> List[Dict[str, Any]]:
        """The persisted events of a run, in order (see `RunResult.events()`)."""
        request = self._instance_request()
        request['run_id'] = run_id
        if after_seq is not None:
            request['after_seq'] = after_seq
        return _decode_events(call('engine_run_events', request))

    def __repr__(self) -> str:
        if self.name:
            import sys
            from meerschaum.config import get_config
            if hasattr(sys, 'ps1'):
                from meerschaum.utils.formatting._pipes import pipeline_repr
                return pipeline_repr(self.name, str(self.instance))
            suffix = f', instance={str(self.instance)!r}' if str(self.instance) != get_config('meerschaum', 'instance') else ''
            return f'Pipeline({self.name!r}{suffix})'
        if self._definitions:
            parts = [repr(self._sources)]
        else:
            parts = [repr(self._targets)] if self._targets else [repr(self._filters)]
        if self.parents:
            parts.append(f"parents={self.parents!r}")
        if self.children:
            parts.append(f"children={self.children!r}")
        return f"Pipeline({', '.join(parts)})"
