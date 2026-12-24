#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Return a dictionary (or list) of pipe objects. See documentation below for more information.
"""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.utils.typing import (
    Sequence,
    Optional,
    Union,
    Mapping,
    Any,
    PipesDict,
    List,
    Dict,
    Tuple,
    InstanceConnector,
)

__pdoc__ = {'get_pipes': True, 'fetch_pipes_keys': True}


def get_pipes(
    connector_keys: Union[str, List[str], None] = None,
    metric_keys: Union[str, List[str], None] = None,
    location_keys: Union[str, List[str], None] = None,
    tags: Optional[List[str]] = None,
    targets: Optional[List[str]] = None,
    datetime_dtypes: Optional[List[str]] = None,
    params: Optional[Dict[str, Any]] = None,
    mrsm_instance: Union[str, InstanceConnector, None] = None,
    instance: Union[str, InstanceConnector, None] = None,
    as_list: bool = False,
    as_tags_dict: bool = False,
    as_targets_dict: bool = False,
    method: str = 'registered',
    workers: Optional[int] = None,
    debug: bool = False,
    _cache_parameters: bool = True,
    **kw: Any
) -> Union[PipesDict, List[mrsm.Pipe], Dict[str, mrsm.Pipe]]:
    """
    Return a dictionary or list of `meerschaum.Pipe` objects.

    Parameters
    ----------
    connector_keys: Union[str, List[str], None], default None
        String or list of connector keys.
        If omitted or is `'*'`, fetch all possible keys.
        If a string begins with `'_'`, select keys that do NOT match the string.

    metric_keys: Union[str, List[str], None], default None
        String or list of metric keys. See `connector_keys` for formatting.

    location_keys: Union[str, List[str], None], default None
        String or list of location keys. See `connector_keys` for formatting.

    tags: Optional[List[str]], default None
        If provided, only include pipes with these tags.

    datetime_dtypes: Optional[List[str]], default None
        If provided, only include pipes with the corresponding `datetime` axis dtypes.
        Accepted values are `datetime`, `int`, `None` (or `null`, etc.).
        May be negated by `_`.

    params: Optional[Dict[str, Any]], default None
        Dictionary of additional parameters to search by.
        Params are parsed into a SQL WHERE clause.
        E.g. `{'a': 1, 'b': 2}` equates to `'WHERE a = 1 AND b = 2'`

    mrsm_instance: Union[str, InstanceConnector, None], default None
        Connector keys for the Meerschaum instance of the pipes.
        Must be a `meerschaum.connectors.sql.SQLConnector.SQLConnector` or
        `meerschaum.connectors.api.APIConnector.APIConnector`.
        
    as_list: bool, default False
        If `True`, return pipes in a list instead of a hierarchical dictionary.
        `False` : `{connector_keys: {metric_key: {location_key: Pipe}}}`
        `True`  : `[Pipe]`

    as_tags_dict: bool, default False
        If `True`, return a dictionary mapping tags to pipes.
        Pipes with multiple tags will be repeated.

    as_targets_dict: bool, default False
        If `True`, return a dictionary mapping `(schema, target)` tuples to pipes.
        Pipes sharing the same target across different schemata are grouped separately.

    method: str, default 'registered'
        Available options: `['registered', 'explicit', 'all']`
        If `'registered'` (default), create pipes based on registered keys in the connector's pipes table
        (API or SQL connector, depends on mrsm_instance).
        If `'explicit'`, create pipes from provided connector_keys, metric_keys, and location_keys
        instead of consulting the pipes table. Useful for creating non-existent pipes.
        If `'all'`, create pipes from predefined metrics and locations. Required `connector_keys`.
        **NOTE:** Method `'all'` is not implemented!

    workers: Optional[int], default None
        If provided (and `as_tags_dict` or `as_targets_dict` is `True`), set the number of workers
        for the pool to fetch tags or targets.
        Only takes effect if the instance connector supports multi-threading.

    **kw: Any:
        Keyword arguments to pass to the `meerschaum.Pipe` constructor.

    Returns
    -------
    A dictionary of dictionaries and `meerschaum.Pipe` objects
    in the connector, metric, location hierarchy.
    If `as_list` is `True`, return a list of `meerschaum.Pipe` objects.
    If `as_tags_dict` is `True`, return a dictionary mapping tags to pipes.
    If `as_targets_dict` is `True`, return a dictionary mapping targets to pipes.

    Examples
    --------
    ```
    >>> ### Manual definition:
    >>> pipes = {
    ...     <connector_keys>: {
    ...         <metric_key>: {
    ...             <location_key>: Pipe(
    ...                 <connector_keys>,
    ...                 <metric_key>,
    ...                 <location_key>,
    ...             ),
    ...         },
    ...     },
    ... },
    >>> ### Accessing a single pipe:
    >>> pipes['sql:main']['weather'][None]
    >>> ### Return a list instead:
    >>> get_pipes(as_list=True)
    [Pipe('sql:main', 'weather')]
    >>> get_pipes(as_tags_dict=True)
    {'gvl': Pipe('sql:main', 'weather')}
    ```
    """
    import json
    from collections import defaultdict
    from meerschaum.config import get_config
    from meerschaum.config.static import STATIC_CONFIG
    from meerschaum.utils.warnings import error
    from meerschaum.utils.misc import filter_keywords, separate_negation_values
    from meerschaum.utils.pool import get_pool
    from meerschaum.utils.pipes import replace_pipes_syntax
    from meerschaum.utils.debug import dprint
    from meerschaum.utils.dtypes import value_is_null, get_current_timestamp
    from meerschaum import Pipe

    negation_prefix = STATIC_CONFIG['system']['fetch_pipes_keys']['negation_prefix']
    if datetime_dtypes:
        if isinstance(datetime_dtypes, str):
            datetime_dtypes = [datetime_dtypes]
        for _dt in datetime_dtypes:
            _clean = str(_dt).lstrip(negation_prefix).lower()
            if _clean not in ('datetime', 'int') and not value_is_null(_clean):
                error(f"Invalid datetime dtype '{_dt}'.")

    if connector_keys is None:
        connector_keys = []
    if metric_keys is None:
        metric_keys = []
    if location_keys is None:
        location_keys = []
    if params is None:
        params = {}
    if tags is None:
        tags = []

    if isinstance(connector_keys, str):
        connector_keys = [connector_keys]
    if isinstance(metric_keys, str):
        metric_keys = [metric_keys]
    if isinstance(location_keys, str):
        location_keys = [location_keys]

    ### Get SQL or API connector (keys come from `connector.fetch_pipes_keys()`).
    if mrsm_instance is None:
        mrsm_instance = instance
    if mrsm_instance is None:
        mrsm_instance = get_config('meerschaum', 'instance', patch=True)
    if isinstance(mrsm_instance, str):
        from meerschaum.connectors.parse import parse_instance_keys
        connector = parse_instance_keys(keys=mrsm_instance, debug=debug)
    else:
        from meerschaum.connectors import instance_types
        valid_connector = False
        if hasattr(mrsm_instance, 'type'):
            if mrsm_instance.type in instance_types:
                valid_connector = True
        if not valid_connector:
            error(f"Invalid instance connector: {mrsm_instance}")
        connector = mrsm_instance
    if debug:
        dprint(f"Using instance connector: {connector}")
    if not connector:
        error(f"Could not create connector from keys: '{mrsm_instance}'")

    ### Get a list of tuples for the keys needed to build pipes.
    result = fetch_pipes_keys(
        method,
        connector,
        connector_keys = connector_keys,
        metric_keys = metric_keys,
        location_keys = location_keys,
        tags = tags,
        params = params,
        workers = workers,
        debug = debug
    )
    if result is None:
        error("Unable to build pipes!")
    result_items: List[Tuple] = (
        list(result.items())
        if isinstance(result, dict)
        else [(None, keys_tuple) for keys_tuple in result]
    )

    ### Populate the `pipes` dictionary with Pipes based on the keys
    ### obtained from the chosen `method`.
    in_dtypes, ex_dtypes = separate_negation_values(datetime_dtypes or [])
    in_targets, ex_targets = separate_negation_values(targets or [])
    pipes: PipesDict = {}
    targets_pipes: Dict[Tuple[Optional[str], str], List[mrsm.Pipe]] = defaultdict(lambda: [])
    connector_schema = getattr(connector, 'schema', None)
    connector_is_sql = getattr(connector, 'type', None) == 'sql'
    connector_flavor = getattr(connector, 'flavor', None)
    ### The same for every pipe: inspecting the signature costs more than building one.
    pipe_kwargs = filter_keywords(Pipe, **kw)
    for pipe_id, keys_tuple in result_items:
        ck, mk, lk = keys_tuple[0], keys_tuple[1], keys_tuple[2]
        pipe_tags_or_parameters = keys_tuple[3] if len(keys_tuple) == 4 else None
        pipe_parameters = (
            pipe_tags_or_parameters
            if isinstance(pipe_tags_or_parameters, (dict, str))
            else None
        )
        if isinstance(pipe_parameters, str):
            pipe_parameters = json.loads(pipe_parameters)
        pipe_tags = (
            pipe_tags_or_parameters
            if isinstance(pipe_tags_or_parameters, list)
            else (
                pipe_tags_or_parameters.get('tags', [])
                if isinstance(pipe_tags_or_parameters, dict)
                else None
            )
        )

        pipe = Pipe(
            ck, mk, lk,
            mrsm_instance = connector,
            parameters = pipe_parameters,
            tags = pipe_tags,
            debug = debug,
            **pipe_kwargs
        )
        pipe.__dict__['_tags'] = pipe_tags
        if pipe_id is not None:
            pipe._cache_value('_id', pipe_id, memory_only=True, debug=debug)
        if pipe_parameters is not None:
            now = get_current_timestamp('ms', as_int=True) / 1000
            full_attributes = {
                'connector_keys': ck,
                'metric_key': mk,
                'location_key': lk,
                'parameters': pipe_parameters,
            }
            if pipe_id is not None:
                full_attributes['pipe_id'] = pipe_id
            pipe._cache_value('attributes', full_attributes, memory_only=True, debug=debug)
            pipe._cache_value('_attributes_sync_time', now, memory_only=True, debug=debug)

        if datetime_dtypes or targets:
            parameters_str = str(pipe_parameters)
            if pipe_parameters is None or 'MRSM{' in parameters_str or 'Pipe(' in parameters_str:
                pipe_parameters = pipe.get_parameters(debug=debug)

        keep_pipe = True

        if datetime_dtypes:
            columns_val = (pipe_parameters or {}).get('columns', {}) or {}
            dt_col = columns_val.get('datetime', None)
            pipe_dtypes = (
                ((pipe_parameters or {}).get('dtypes', None) or {})
                if dt_col
                else None
            )
            dt_typ = pipe_dtypes.get(dt_col, None) if dt_col else None

            def _dtype_matches(clean_d):
                if not dt_col:
                    return value_is_null(clean_d)
                return (
                    (clean_d == 'int' and 'int' in str(dt_typ).lower())
                    or
                    (clean_d == 'datetime' and 'int' not in str(dt_typ).lower())
                )

            in_match = not in_dtypes or any(_dtype_matches(d) for d in in_dtypes)
            ex_match = bool(ex_dtypes and any(_dtype_matches(d) for d in ex_dtypes))
            keep_pipe = keep_pipe and in_match and not ex_match
            if not keep_pipe:
                continue

        if targets:
            pipe_target = pipe.target
            in_target_match = not in_targets or any(t == pipe_target for t in in_targets)
            ex_target_match = bool(ex_targets and any(t == pipe_target for t in ex_targets))
            keep_pipe = keep_pipe and in_target_match and not ex_target_match
            if not keep_pipe:
                continue

        if ck not in pipes:
            pipes[ck] = {}

        if mk not in pipes[ck]:
            pipes[ck][mk] = {}


        pipes[ck][mk][lk] = pipe

        if as_targets_dict:
            raw_params = pipe_parameters if isinstance(pipe_parameters, dict) else {}
            schema = raw_params.get('schema') or connector_schema
            explicit_target = (
                raw_params.get('target')
                or raw_params.get('target_name')
                or raw_params.get('target_table')
                or raw_params.get('target_table_name')
            )
            if explicit_target:
                target_name = (
                    replace_pipes_syntax(explicit_target, _pipe=pipe)
                    if isinstance(explicit_target, str) and '{{' in explicit_target
                    else explicit_target
                )
            else:
                target_name = pipe._target_legacy()
                if connector_is_sql and connector_flavor:
                    from meerschaum.utils.sql import truncate_item_name
                    target_name = truncate_item_name(target_name, connector_flavor)
            targets_pipes[(schema, target_name)].append(pipe)

    if not as_list and not as_tags_dict and not as_targets_dict:
        return pipes

    from meerschaum.utils.pipes import flatten_pipes_dict
    pipes_list = flatten_pipes_dict(pipes)
    if as_list:
        return pipes_list

    pool = get_pool(workers=(workers if connector.IS_THREAD_SAFE else 1))

    def gather_pipe_tags(pipe: mrsm.Pipe) -> Tuple[mrsm.Pipe, List[str]]:
        _tags = pipe.__dict__.get('_tags', None)
        gathered_tags = _tags if _tags is not None else pipe.tags
        return pipe, (gathered_tags or [])

    if as_tags_dict:
        tags_pipes = defaultdict(lambda: [])
        pipes_tags = dict(pool.map(gather_pipe_tags, pipes_list))
        for pipe, tags in pipes_tags.items():
            for tag in (tags or []):
                tags_pipes[tag].append(pipe)

        return dict(tags_pipes)

    if as_targets_dict:
        return dict(targets_pipes)

    raise NotImplementedError("No futher options for returning pipes.")


def fetch_pipes_keys(
    method: str,
    connector: 'mrsm.connectors.InstanceConnector',
    **kw: Any
) -> Union[List[Tuple[str, str, str]], List[Tuple[str, str, str, Union[str, Dict[str, Any]]]]]:
    """
    Fetch keys for pipes according to a method.

    Parameters
    ----------
    method: str
        The method by which to fetch the keys. See `get_pipes()` above.

    connector: meerschaum.connectors.InstanceConnector
        The connector to use to fetch the keys.
        Must be of type `meerschaum.connectors.sql.SQLConnector.SQLConnector`
        or `meerschaum.connectors.api.APIConnector.APIConnector`.

    connector_keys: Optional[List[str]], default None
        The list of `connector_keys` to filter by.

    metric_keys: Optional[List[str]], default None
        The list of `metric_keys` to filter by.

    location_keys: Optional[List[str]], default None
        The list of `location_keys` to filter by.

    params: Optional[Dict[str, Any]], default None
        A dictionary of parameters to filter by.

    debug: bool
        Verbosity toggle.

    Returns
    -------
    A list or a dictionary (with pipe IDs as indices) of tuples of strings (or `None` for `location_key`)
    in the form `(connector_keys, metric_key, location_key)`.
    Optionally the parameters or tags may be returned alongside the keys.
    Note the return value depends on the instance connector implementation.
    
    Examples
    --------
    >>> fetch_pipes_keys(metric_keys=['weather'])
    {1: ('sql:main', 'weather', None, {'columns': {'datetime': 'ts', 'id': 'station'}})}
    """
    from meerschaum.utils.warnings import error

    def _registered(
        connector_keys: Optional[List[str]] = None,
        metric_keys: Optional[List[str]] = None,
        location_keys: Optional[List[str]] = None,
        tags: Optional[List[str]] = None,
        params: Optional[Dict[str, Any]] = None,
        debug: bool = False,
        **kw
    ) -> List[Tuple[str, str, str]]:
        """
        Get keys from the pipes table or the API directly.
        Builds query or URL based on provided keys and parameters.
        
        Only works for SQL and API Connectors.
        """
        if connector_keys is None:
            connector_keys = []
        if metric_keys is None:
            metric_keys = []
        if location_keys is None:
            location_keys = []
        if params is None:
            params = {}
        if tags is None:
            tags = []

        keys = connector.fetch_pipes_keys(
            connector_keys = connector_keys,
            metric_keys = metric_keys,
            location_keys = location_keys,
            tags = tags,
            params = params,
            debug = debug
        )
        ### Meerschaum's internal pipes (saved Pipelines' registry pipes, ...) stay out of
        ### listings unless `mrsm` is named in `connector_keys` (`-c mrsm`).
        if 'mrsm' in connector_keys:
            return keys
        def _visible(item) -> bool:
            return not (isinstance(item, (list, tuple)) and item and item[0] == 'mrsm')
        if isinstance(keys, dict):
            return {key: val for key, val in keys.items() if _visible(val)}
        if isinstance(keys, list):
            return [item for item in keys if _visible(item)]
        return keys

    def _explicit(
        connector_keys: Optional[List[str]] = None,
        metric_keys: Optional[List[str]] = None,
        location_keys: Optional[List[str]] = None,
        params: Optional[Dict[str, Any]] = None,
        tags: Optional[List[str]] = None,
        debug: bool = False,
        **kw
    ) -> List[Tuple[str, str, str]]:
        """
        Explicitly build Pipes based on provided keys.
        Raises an error if `connector_keys` or `metric_keys` is empty,
        and assumes `location_keys = [None]` if empty.
        """

        if connector_keys is None:
            connector_keys = []
        if metric_keys is None:
            metric_keys = []
        if location_keys is None:
            location_keys = []
        if params is None:
            params = {}

        if not isinstance(connector_keys, list):
            connector_keys = [connector_keys]
        if not isinstance(metric_keys, list):
            metric_keys = [metric_keys]
        if not isinstance(location_keys, list):
            location_keys = [location_keys]

        missing_keys = []
        if len(connector_keys) == 0:
            missing_keys.append('connector_keys')
        if len(metric_keys) == 0:
            missing_keys.append('metric_keys')
        if len(location_keys) == 0:
            location_keys.append(None)
        if len(missing_keys) > 0:
            error_message = "Missing parameters: '" + "', '".join(missing_keys) + "'"
            error_message += "\nSee --help for information for passing parameters."
            error(error_message)
        result = []
        for ck in connector_keys:
            for mk in metric_keys:
                for lk in location_keys:
                    result.append((ck, mk, lk))
        return result

    _method_functions = {
        'registered' : _registered,
        'explicit'   : _explicit,
    }
    if method not in _method_functions:
        error(f"Method '{method}' is not supported!", NotImplementedError)
    return _method_functions[method](**kw)
