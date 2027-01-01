#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Read and update pipe attributes, live parameters and relationships.
"""

from __future__ import annotations

import uuid
from contextvars import ContextVar
from datetime import timezone

import meerschaum as mrsm
from meerschaum.utils.typing import Dict, Any, Union, Optional, List
from meerschaum.utils.warnings import warn, dprint

_PARAMETER_RESOLUTION_STACK = ContextVar('pipe_parameter_resolution_stack', default=())


@property
def attributes(self) -> Dict[str, Any]:
    """
    Return a dictionary of a pipe's keys and parameters.
    These values are reflected directly from the pipes table of the instance.
    """
    from meerschaum.config import get_config
    from meerschaum.config._patch import apply_patch_to_config
    from meerschaum.utils.venv import Venv
    from meerschaum.connectors import get_connector_plugin
    from meerschaum.utils.dtypes import get_current_timestamp

    if self.temporary:
        return self._attributes

    with self._attributes_lock:
        # Instance connectors may read local parameters while fetching metadata.
        if self.__dict__.get('_attributes_loading', False):
            return self._attributes
        timeout_seconds = get_config('pipes', 'attributes', 'local_cache_timeout_seconds')
        now = get_current_timestamp('ms', as_int=True) / 1000
        sync_time = self._get_cached_value('_attributes_sync_time', debug=self.debug)
        timed_out = (
            sync_time is None
            or (timeout_seconds is not None and (now - sync_time) >= timeout_seconds)
        )
        if timed_out:
            local_attributes = self._get_cached_value('attributes', debug=self.debug) or {}
            self._attributes_loading = True
            try:
                with Venv(get_connector_plugin(self.instance_connector)):
                    instance_attributes = self.instance_connector.get_pipe_attributes(self)
                if not isinstance(instance_attributes, dict) or (
                    not instance_attributes and self._get_cached_value('_id') is not None
                ):
                    raise RuntimeError(f"Missing metadata for registered pipe {self}.")
                self._attributes_instance_registration = bool(instance_attributes), instance_attributes.get('parameters')
                self._cache_value(
                    'attributes',
                    apply_patch_to_config(instance_attributes, local_attributes),
                    memory_only=True,
                    debug=self.debug,
                )
            except Exception as e:
                self._attributes_load_failures = self.__dict__.get('_attributes_load_failures', 0) + 1
                self._clear_cache_key('_attributes_sync_time', debug=self.debug)
                self._warn_attributes_failure(f"Failed to load attributes for {self}: {e}")
                return self._attributes
            finally:
                self._attributes_loading = False
            self._warn_attributes_failure(None)
            synced_at = get_current_timestamp('ms', as_int=True) / 1000
            self._cache_value('_attributes_sync_time', synced_at, memory_only=True, debug=self.debug)

        return self._attributes


def _has_cross_pipe_template(self, core, raw_parameters) -> bool:
    """
    Whether the raw parameters hold a cross-pipe `{{ Pipe() }}` template (memoized per
    `_core.Pipe` generation: the check reprs the whole map).
    """
    generation = core.generation
    cached = self.__dict__.get('_cross_pipe_template', None)
    if cached is not None and cached[0] == generation:
        return cached[1]
    has_template = '{{ Pipe(' in repr(raw_parameters).replace('{{Pipe(', '{{ Pipe(')
    self.__dict__['_cross_pipe_template'] = (generation, has_template)
    return has_template


def _cross_pipe_memo_is_fresh(self) -> bool:
    """
    Whether the memoized resolution of cross-pipe templates is younger than
    `pipes:attributes:local_cache_timeout_seconds` (`None`: never expires, like v4's memo).
    """
    import time
    from meerschaum.config import get_config
    resolved_ts = self.__dict__.get('_resolved_parameters_ts', None)
    if resolved_ts is None:
        return False
    timeout_seconds = get_config('pipes', 'attributes', 'local_cache_timeout_seconds')
    if timeout_seconds is None:
        return True
    return (time.monotonic() - resolved_ts) < timeout_seconds

def get_parameters(
    self,
    apply_symlinks: bool = True,
    refresh: bool = False,
    debug: bool = False,
) -> Dict[str, Any]:
    """
    Return the `parameters` dictionary of the pipe.

    Parameters
    ----------
    apply_symlinks: bool, default True
        If `True`, resolve references to parameters from other pipes.

    refresh: bool, default False
        If `True`, pull the latest attributes for the pipe.

    Returns
    -------
    The pipe's parameters dictionary.
    """
    from copy import deepcopy
    from meerschaum import _core

    if refresh:
        _ = self._invalidate_cache(hard=True)
        with self._attributes_lock:
            self._clear_cache_key('_attributes_sync_time', debug=debug)
            self.__dict__.pop('_target', None)
        _ = self.__dict__.pop('_resolved_parameters_raw', None)
        _ = self.__dict__.pop('_resolved_parameters', None)
        _ = self.__dict__.pop('_resolved_parameters_symlinks', None)

    raw_parameters = self.attributes.get('parameters', {})
    if not apply_symlinks:
        return raw_parameters

    # Resolving a self-table template asks the Python connector for this Pipe's target
    # and schema. Those access parameters again; use the current raw snapshot for that
    # nested metadata read rather than recursively re-entering the native resolver.
    # Context-local keys also cover fresh wrappers for the same Pipe without affecting
    # concurrent readers or caching an incompletely resolved result.
    resolution_key = (self.instance_keys, self.connector_keys, self.metric_key, self.location_key)
    resolution_stack = _PARAMETER_RESOLUTION_STACK.get()
    if resolution_key in resolution_stack:
        return deepcopy(raw_parameters)

    ### Resolving references + `{{ Pipe() }}` / `MRSM{}` symlinks (in Rust) is expensive (it walks
    ### reference pipes and may build connectors), and `get_parameters` is a hot path hit by
    ### `.dtypes`, `.columns`, `.precision`, etc. Memoize the resolved result, keyed on the
    ### mutation counter of the pipe's `_core.Pipe` (the Python view objects keep their identity
    ### across mutations). Schema is *not* part of this: dynamic-schema freshness is handled
    ### separately by `get_columns_types`' TTL cache, so this is safe for dynamic pipes.
    can_memoize = not refresh
    core = self._core_pipe
    ### Cross-pipe `{{ Pipe() }}` templates read other pipes' state. v4 keeps them memoized
    ### forever; here the memo is also keyed on this process's metadata writes (a hard
    ### `_invalidate_cache()`, `register()`, or any `_core.SqlConnector` register / edit / delete,
    ### including a sync's dtype edits) and expires after
    ### `pipes:attributes:local_cache_timeout_seconds`, v4's own staleness window for attributes
    ### (another process's edit of a referenced pipe shows up within it). Re-resolving on every
    ### access cost one instance round trip per reference per access.
    cross_pipe = _has_cross_pipe_template(self, core, raw_parameters)
    if cross_pipe:
        from meerschaum.core.Pipe._cache import _INVALIDATION_EPOCH
        memo_key = (
            core.generation,
            _INVALIDATION_EPOCH[0],
            _core.pipe_metadata_epoch(),
        )
    else:
        memo_key = core.generation
    memo_hit = (
        '_resolved_parameters' in self.__dict__
        and self.__dict__.get('_resolved_parameters_raw', None) == memo_key
        and (not cross_pipe or _cross_pipe_memo_is_fresh(self))
    )
    if can_memoize and memo_hit:
        self._symlinks = self.__dict__.get('_resolved_parameters_symlinks', {})
        ### Return a copy so callers that mutate the result (e.g. `infer_dtypes(persist=True)`)
        ### don't corrupt the memo.
        return deepcopy(self.__dict__['_resolved_parameters'])

    ### References, `{{ Pipe() }}` and `MRSM{}` (against the live config registry) resolve in
    ### `meerschaum_core`; the Rust call also returns the `_symlinks` v4 records on the pipe.
    resolution_token = _PARAMETER_RESOLUTION_STACK.set((*resolution_stack, resolution_key))
    try:
        resolved_parameters, self._symlinks = _core.get_parameters(self, self.__dict__.get('_follows_config', True))
    finally:
        _PARAMETER_RESOLUTION_STACK.reset(resolution_token)

    if can_memoize:
        ### Stash the symlinks captured above alongside the resolved result.
        if cross_pipe:
            import time
            self.__dict__['_resolved_parameters_ts'] = time.monotonic()
        self.__dict__['_resolved_parameters_raw'] = memo_key
        self.__dict__['_resolved_parameters'] = resolved_parameters
        self.__dict__['_resolved_parameters_symlinks'] = self._symlinks
        return deepcopy(resolved_parameters)

    return resolved_parameters


@property
def parameters(self) -> Optional[Dict[str, Any]]:
    """
    Return the parameters dictionary of the pipe.

    The dictionary is a live view (design §4.4): reads are resolved, and mutations (including
    nested ones) write through to the raw parameters, so
    `pipe.parameters['fetch']['backtrack_minutes'] = 5` followed by `pipe.edit()` persists.
    """
    resolved = self.get_parameters(debug=self.debug)
    from ._live_parameters import live_view
    return live_view(self, resolved)


@parameters.setter
def parameters(self, _parameters: Dict[str, Any]) -> None:
    """
    Set the parameters dictionary of the in-memory pipe.
    Call `meerschaum.Pipe.edit()` to persist changes.
    """
    from ._live_parameters import plain
    self._attributes['parameters'] = plain(_parameters)


@property
def tags(self) -> Union[List[str], None]:
    """
    If defined, return the `tags` list defined in `meerschaum.Pipe.parameters`.
    """
    return self.parameters.get('tags', [])


@tags.setter
def tags(self, _tags: List[str]) -> None:
    """
    Override the tags list of the in-memory pipe.
    Call `meerschaum.Pipe.edit` to persist changes.
    """
    from meerschaum.utils.warnings import error
    from meerschaum._internal.static import STATIC_CONFIG
    negation_prefix = STATIC_CONFIG['system']['fetch_pipes_keys']['negation_prefix']
    for t in _tags:
        if t.startswith(negation_prefix):
            error(f"Tags cannot begin with '{negation_prefix}'.")
    self.update_parameters({'tags': _tags}, persist=False)


@property
def upsert(self) -> bool:
    """Return whether `upsert` is set for the pipe.
    """
    val = self.get_parameters(debug=self.debug).get('upsert', False)
    return bool(val.get('enabled', True)) if isinstance(val, dict) else bool(val)


@upsert.setter
def upsert(self, _upsert: Union[bool, Dict[str, Any]]) -> None:
    """
    Set the `upsert` parameter for the pipe.
    """
    self.update_parameters({'upsert': _upsert}, persist=False)


@property
def static(self) -> bool:
    """
    Return whether `static` is set for the pipe.
    """
    return self.get_parameters(debug=self.debug).get('static', False)


@static.setter
def static(self, _static: bool) -> None:
    """
    Set the `static` parameter for the pipe.
    """
    self.update_parameters({'static': _static}, persist=False)
    self._static = _static


@property
def autoincrement(self) -> bool:
    """
    Return the `autoincrement` parameter for the pipe.
    """
    return self.get_parameters(debug=self.debug).get('autoincrement', False)


@autoincrement.setter
def autoincrement(self, _autoincrement: bool) -> None:
    """
    Set the `autoincrement` parameter for the pipe.
    """
    self.update_parameters({'autoincrement': _autoincrement}, persist=False)


@property
def autotime(self) -> bool:
    """
    Return the `autotime` parameter for the pipe.
    """
    return self.get_parameters(debug=self.debug).get('autotime', False)


@autotime.setter
def autotime(self, _autotime: bool) -> None:
    """
    Set the `autotime` parameter for the pipe.
    """
    self.update_parameters({'autotime': _autotime}, persist=False)


@property
def tzinfo(self) -> Union[None, timezone]:
    """
    Return `timezone.utc` if the pipe is timezone-aware.
    """
    _tzinfo = self._get_cached_value('tzinfo', debug=self.debug)
    if _tzinfo is not None:
        return _tzinfo if _tzinfo != 'None' else None

    _tzinfo = None
    dt_col = self.columns.get('datetime', None)
    dt_typ = str(self.dtypes.get(dt_col, 'datetime')) if dt_col else None
    if self.autotime:
        ts_col = mrsm.get_config('pipes', 'autotime', 'column_name_if_datetime_missing')
        ts_typ = self.dtypes.get(ts_col, 'datetime')
        dt_typ = ts_typ

    if dt_typ and 'utc' in dt_typ.lower() or dt_typ == 'datetime':
        _tzinfo = timezone.utc

    self._cache_value('tzinfo', (_tzinfo if _tzinfo is not None else 'None'), debug=self.debug)
    return _tzinfo


@property
def enforce(self) -> bool:
    """
    Return the `enforce` parameter for the pipe.
    """
    return self.get_parameters(debug=self.debug).get('enforce', True)


@enforce.setter
def enforce(self, _enforce: bool) -> None:
    """
    Set the `enforce` parameter for the pipe.
    """
    self.update_parameters({'enforce': _enforce}, persist=False)


@property
def null_indices(self) -> bool:
    """
    Return the `null_indices` parameter for the pipe.
    """
    return self.get_parameters(debug=self.debug).get('null_indices', True)


@null_indices.setter
def null_indices(self, _null_indices: bool) -> None:
    """
    Set the `null_indices` parameter for the pipe.
    """
    self.update_parameters({'null_indices': _null_indices}, persist=False)


@property
def mixed_numerics(self) -> bool:
    """
    Return the `mixed_numerics` parameter for the pipe.
    """
    return self.get_parameters(debug=self.debug).get('mixed_numerics', True)


@mixed_numerics.setter
def mixed_numerics(self, _mixed_numerics: bool) -> None:
    """
    Set the `mixed_numerics` parameter for the pipe.
    """
    self.update_parameters({'mixed_numerics': _mixed_numerics}, persist=False)


def get_id(self, **kw: Any) -> Union[int, str, None]:
    """
    Fetch a pipe's ID from its instance connector.
    If the pipe is not registered, return `None`.
    """
    if self.temporary:
        return None

    from meerschaum.utils.venv import Venv
    from meerschaum.connectors import get_connector_plugin

    with Venv(get_connector_plugin(self.instance_connector)):
        if hasattr(self.instance_connector, 'get_pipe_id'):
            return self.instance_connector.get_pipe_id(self, **kw)

    return None


@property
def id(self) -> Union[int, str, uuid.UUID, None]:
    """
    Fetch and cache a pipe's ID.
    """
    _id = self._get_cached_value('_id', debug=self.debug)
    if _id is None:
        _id = self.get_id(debug=self.debug)
        if _id is not None:
            self._cache_value('_id', _id, debug=self.debug)
    return _id


def _related_pipes(pipe: mrsm.Pipe, plural: str, singular: str) -> List[mrsm.Pipe]:
    """
    The pipes set as `parents` or `children`. One that a template or a `reference` names has only
    its keys (as in the core): no check of this pipe has seen its parameters.
    """
    from meerschaum.utils.pipes import get_pipe_from_value

    def _values(parameters: Dict[str, Any]) -> List[Any]:
        values = parameters.get(plural if plural in parameters else singular, None) or []
        return [values] if isinstance(values, (str, dict)) else values

    values = _values(pipe.get_parameters())
    pipes = [get_pipe_from_value(value, _pipe=pipe) for value in values]
    if values == _values(pipe.get_parameters(apply_symlinks=False)):
        return pipes
    return [other and mrsm.Pipe(**other.meta) for other in pipes]


@property
def parents(self) -> List[mrsm.Pipe]:
    """
    Return a list of `meerschaum.Pipe` objects to be designated as parents.
    """
    _cached_parents = self.__dict__.get('_parents', None)
    if _cached_parents is not None:
        return _cached_parents

    self._parents = _related_pipes(self, 'parents', 'parent')
    return self._parents


@property
def parent(self) -> Union[mrsm.Pipe, None]:
    """
    Return the first pipe in `self.parents` or `None`.
    """
    _parents = self.parents
    if not _parents:
        return None

    return _parents[0]

@parents.setter
def parents(self, _parents) -> None:
    """
    Set `parents`.
    """
    if not isinstance(_parents, list):
        _parents = [_parents]

    need_cache = all(isinstance(_parent, mrsm.Pipe) for _parent in _parents)
    self._parents = (
        _parents
        if need_cache
        else None
    )

    _parents = [
        (
            _parent.keys()
            if isinstance(_parent, mrsm.Pipe)
            else _parent
        )
        for _parent in _parents
    ]
    self.update_parameters({'parents': _parents}, persist=False)
    

@parent.setter
def parent(self, _parent) -> None: 
    """
    Set the `parents` key from `parent`.
    """
    self.parents = _parent


@property
def children(self) -> List[mrsm.Pipe]:
    """
    Return a list of `meerschaum.Pipe` objects to be designated as children.
    """
    _cached_children = self.__dict__.get('_children', None)
    if _cached_children is not None:
        return _cached_children

    self._children = _related_pipes(self, 'children', 'child')
    return self._children


@property
def child(self) -> mrsm.Pipe | None:
    """
    Return the first pipe in `self.children` or None.
    """
    _children = self.children
    if not _children:
        return None

    return _children[0]


@children.setter
def children(self, _children) -> None:
    """
    Set the `children` parameter.
    """
    if not isinstance(_children, list):
        _children = [_children]

    need_cache = all(isinstance(_child, mrsm.Pipe) for _child in _children)
    self._children = (
        _children
        if need_cache
        else None
    )

    _children = [
        (
            _child.keys()
            if isinstance(_child, mrsm.Pipe)
            else _child
        )
        for _child in _children
    ]

    self.update_parameters({'children': _children}, persist=False)


@child.setter
def child(self, _child) -> None:
    """
    Set `children` from `child`.
    """
    self.children = _child

@property
def references(self) -> List[mrsm.Pipe]:
    """
    Return a list of `meerschaum.Pipe` objects to be designated as references.
    """
    _cached_references = self.__dict__.get('_references', None)
    if _cached_references is not None:
        return _cached_references

    from meerschaum.utils.pipes import get_pipe_from_value
    base_params = self.get_parameters(apply_symlinks=False)
    key = 'references' if 'references' in base_params else 'reference'
    refs = base_params.get(key, None) or []
    if isinstance(refs, str) or isinstance(refs, dict):
        refs = [refs]

    if not refs:
        return []

    self._references = [get_pipe_from_value(val, _pipe=self) for val in refs]
    return self._references


@property
def reference(self) -> mrsm.Pipe | None:
    """
    Return the first pipe in `self.references` or None.
    """
    _references = self.references
    if not _references:
        return None

    return _references[0]


@references.setter
def references(self, _references) -> None:
    """
    Set the `references` parameter.
    """
    if not isinstance(_references, list):
        _references = [_references]

    need_cache = all(isinstance(_reference, mrsm.Pipe) for _reference in _references)
    self._references = (
        _references
        if need_cache
        else None
    )

    _references = [
        (
            _reference.keys()
            if isinstance(_reference, mrsm.Pipe)
            else _reference
        )
        for _reference in _references
    ]

    self.update_parameters({'references': _references}, persist=False)


@reference.setter
def reference(self, _reference) -> None:
    """
    Set `references` from `reference`.
    """
    self.references = _reference


@property
def target(self) -> str:
    """
    The target table name.
    Registered pipes do not memoize guessed defaults while metadata failures are outstanding.
    You can set the target name under on of the following keys
    (checked in this order):
      - `target`
      - `target_name`
      - `target_table`
      - `target_table_name`
    """
    cached_target = self.__dict__.get('_target', None)
    if cached_target:
        return cached_target

    load_failures = self.__dict__.get('_attributes_load_failures', 0)
    params = self.parameters
    target_val = params.get('target', None)
    if target_val:
        self.__dict__['_target'] = target_val
        return target_val

    core = self._core_pipe
    default_target = self._target_legacy()
    default_targets = {default_target}
    ### The Rust name rules (`target_name` / `target_table` / ... keys, the legacy default),
    ### over the parameters resolved here (so cross-pipe templates are honored).
    _target = core.target(None, dict(params))

    if self.instance_connector.type == 'sql':
        truncated_target = core.target(self.instance_connector.flavor, dict(params))
        default_targets.add(truncated_target)
        warned_target = self.__dict__.get('_warned_target', False)
        if truncated_target != _target and not warned_target:
            if self.instance_connector.flavor not in ('oracle', 'mysql', 'mariadb'):
                warn(
                    f"The target '{_target}' is too long for '{self.instance_connector.flavor}', "
                    + f"will use {truncated_target} instead."
                )
            self.__dict__['_warned_target'] = True
            _target = truncated_target

    if _target not in default_targets:
        self.target = _target

    # Parameter resolution may retry a failed load; its first snapshot is still stale.
    resolved_cleanly = load_failures == self.__dict__.get('_attributes_load_failures', 0)
    if (params and resolved_cleanly) or self.temporary or self.id is None:
        self.__dict__['_target'] = _target
    return _target


def _target_legacy(self) -> str:
    """
    The old method of determining a pipe's table name by joining the keys with underscores.
    **NOTE:** Converts the `':'` in the `connector_keys` to an `'_'`.
    """
    return self._core_pipe.target_legacy()


@target.setter
def target(self, _target: str) -> None:
    """
    Override the target of the in-memory pipe.
    Call `meerschaum.Pipe.edit` to persist changes.
    """
    self.__dict__.pop('_target', None)
    self.update_parameters({'target': _target}, persist=False)


def update_parameters(
    self,
    parameters_patch: Dict[str, Any],
    persist: bool = True,
    debug: bool = False,
) -> mrsm.SuccessTuple:
    """
    Apply a patch to a pipe's `parameters` dictionary.

    Parameters
    ----------
    parameters_patch: Dict[str, Any]
        The patch to be applied to `Pipe.parameters`.

    persist: bool, default True
        If `True`, call `Pipe.edit()` to persist the new parameters.
    """
    from meerschaum.config import apply_patch_to_config
    if 'parameters' not in self._attributes:
        self._attributes['parameters'] = {}

    self._attributes['parameters'] = apply_patch_to_config(
        self._attributes['parameters'],
        parameters_patch,
    )

    if self.temporary:
        persist = False

    if not persist:
        return True, "Success"

    return self.edit(debug=debug)


def get_precision(self, debug: bool = False) -> Dict[str, Union[str, int]]:
    """
    Return the timestamp precision unit and interval for the `datetime` axis.
    """
    from meerschaum.utils.dtypes import (
        MRSM_PRECISION_UNITS_SCALARS,
        MRSM_PRECISION_UNITS_ALIASES,
        MRSM_PD_DTYPES,
        are_dtypes_equal,
    )
    from meerschaum._internal.static import STATIC_CONFIG

    _precision = self._get_cached_value('precision', debug=debug)
    if _precision:
        if debug:
            dprint(f"Returning cached precision: {_precision}")
        return _precision

    parameters = self.parameters
    _precision = parameters.get('precision', {})
    if isinstance(_precision, str):
        _precision = {'unit': _precision}
    default_precision_unit = STATIC_CONFIG['dtypes']['datetime']['default_precision_unit']

    if not _precision:

        dt_col = parameters.get('columns', {}).get('datetime', None)
        if not dt_col and self.autotime:
            dt_col = mrsm.get_config('pipes', 'autotime', 'column_name_if_datetime_missing')
        if not dt_col:
            if debug:
                dprint(f"No datetime axis, returning default precision '{default_precision_unit}'.")
            return {'unit': default_precision_unit}

        dt_typ = self.dtypes.get(dt_col, 'datetime')
        if are_dtypes_equal(dt_typ, 'datetime'):
            if dt_typ == 'datetime':
                dt_typ = MRSM_PD_DTYPES['datetime']
                if debug:
                    dprint(f"Datetime type is `datetime`, assuming {dt_typ} precision.")

            _precision = {
                'unit': (
                    dt_typ
                    .split('[', maxsplit=1)[-1]
                    .split(',', maxsplit=1)[0]
                    .split(' ', maxsplit=1)[0]
                ).rstrip(']')
            }

            if debug:
                dprint(f"Extracted precision '{_precision['unit']}' from type '{dt_typ}'.")

        elif are_dtypes_equal(dt_typ, 'int'):
            _precision = {
                'unit': (
                    'second'
                    if '32' in dt_typ
                    else default_precision_unit
                )
            }
        elif are_dtypes_equal(dt_typ, 'date'):
            if debug:
                dprint("Datetime axis is 'date', falling back to 'day' precision.")
            _precision = {'unit': 'day'}

    precision_unit = _precision.get('unit', default_precision_unit)
    precision_interval = _precision.get('interval', None)
    true_precision_unit = MRSM_PRECISION_UNITS_ALIASES.get(precision_unit, precision_unit)
    if true_precision_unit is None:
        if debug:
            dprint(f"No precision could be determined, falling back to '{default_precision_unit}'.")
        true_precision_unit = default_precision_unit

    if true_precision_unit not in MRSM_PRECISION_UNITS_SCALARS:
        from meerschaum.utils.misc import items_str
        raise ValueError(
            f"Invalid precision unit '{true_precision_unit}'.\n"
            "Accepted values are "
            f"{items_str(list(MRSM_PRECISION_UNITS_SCALARS) + list(MRSM_PRECISION_UNITS_ALIASES))}."
        )

    _precision = {'unit': true_precision_unit}
    if precision_interval:
        _precision['interval'] = precision_interval
    self._cache_value('precision', _precision, debug=debug)
    return self._precision


@property
def precision(self) -> Dict[str, Union[str, int]]:
    """
    Return the configured or detected precision.
    """
    return self.get_precision(debug=self.debug)


@precision.setter
def precision(self, _precision: Union[str, Dict[str, Union[str, int]]]) -> None:
    """
    Update the `precision` parameter.
    """
    existing_precision = self._attributes.get('parameters', {}).get('precision', None)
    if isinstance(existing_precision, str):
        existing_precision = {'unit': existing_precision}

    true_precision = (
        _precision
        if isinstance(_precision, dict)
        else {
            'unit': _precision,
            **(
                {
                    'interval': existing_precision['interval'],
                } if (existing_precision or {}).get('interval') else {}
            )
        }
    )

    self.update_parameters({'precision': true_precision}, persist=False)
    self._clear_cache_key('precision', debug=self.debug)
