"""Pipe column roles, index validation, inferred dtypes and table metadata."""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.utils.typing import Tuple, Dict, Any, Union, List
from meerschaum.utils.warnings import warn, dprint


@property
def columns(self) -> Union[Dict[str, str], None]:
    """
    Return the `columns` dictionary defined in `meerschaum.Pipe.parameters`.
    """
    cols = self.get_parameters(debug=self.debug).get('columns', {})
    if not isinstance(cols, dict):
        return {}
    return {col_ix: col for col_ix, col in cols.items() if col and col_ix}


@columns.setter
def columns(self, _columns: Union[Dict[str, str], List[str]]) -> None:
    """
    Override the columns dictionary of the in-memory pipe.
    Call `meerschaum.Pipe.edit()` to persist changes.
    """
    if isinstance(_columns, (list, tuple)):
        _columns = {col: col for col in _columns}
    if not isinstance(_columns, dict):
        warn(f"{self}.columns must be a dictionary, received {type(_columns)}.")
        return
    self.update_parameters({'columns': _columns}, persist=False)


@property
def indices(self) -> Union[Dict[str, Union[str, List[str]]], None]:
    """
    Return the `indices` dictionary defined in `meerschaum.Pipe.parameters`.
    """
    _parameters = self.get_parameters(debug=self.debug)
    indices_key = (
        'indexes'
        if 'indexes' in _parameters
        else 'indices'
    )

    _indices = _parameters.get(indices_key, {})
    _columns = self.columns
    dt_col = _columns.get('datetime', None)
    if not isinstance(_indices, dict):
        _indices = {}
    unique_cols = list(set((
        [dt_col]
        if dt_col
        else []
    ) + [
        col
        for col_ix, col in _columns.items()
        if col and col_ix != 'datetime'
    ]))
    return {
        **({'unique': unique_cols} if len(unique_cols) > 1 else {}),
        **{col_ix: col for col_ix, col in _columns.items() if col},
        **_indices
    }


@property
def indexes(self) -> Union[Dict[str, Union[str, List[str]]], None]:
    """
    Alias for `meerschaum.Pipe.indices`.
    """
    return self.indices


@indices.setter
def indices(self, _indices: Union[Dict[str, Union[str, List[str]]], List[str]]) -> None:
    """
    Override the indices dictionary of the in-memory pipe.
    Call `meerschaum.Pipe.edit()` to persist changes.
    """
    if not isinstance(_indices, dict):
        warn(f"{self}.indices must be a dictionary, received {type(_indices)}.")
        return
    indices_key = (
        'indexes'
        if 'indexes' in self.parameters
        else 'indices'
    )
    self.update_parameters({indices_key: _indices}, persist=False)


@indexes.setter
def indexes(self, _indexes: Union[Dict[str, Union[str, List[str]]], List[str]]) -> None:
    """
    Alias for `meerschaum.Pipe.indices`.
    """
    self.indices = _indexes


@property
def dtypes(self) -> Dict[str, Any]:
    """
    If defined, return the `dtypes` dictionary defined in `meerschaum.Pipe.parameters`.
    """
    return self.get_dtypes(refresh=False, debug=self.debug)


@dtypes.setter
def dtypes(self, _dtypes: Dict[str, Any]) -> None:
    """
    Override the dtypes dictionary of the in-memory pipe.
    Call `meerschaum.Pipe.edit()` to persist changes.
    """
    self.update_parameters({'dtypes': _dtypes}, persist=False)
    self._clear_cache_key('_remote_dtypes', debug=self.debug)
    self._clear_cache_key('_remote_dtypes_timestamp', debug=self.debug)


def get_dtypes(
    self,
    infer: bool = True,
    refresh: bool = False,
    debug: bool = False,
) -> Dict[str, Any]:
    """
    If defined, return the `dtypes` dictionary defined in `meerschaum.Pipe.parameters`.

    Parameters
    ----------
    infer: bool, default True
        If `True`, include the implicit existing dtypes.
        Else only return the explicitly configured dtypes (e.g. `Pipe.parameters['dtypes']`).

    refresh: bool, default False
        If `True`, invalidate any cache and return the latest known dtypes.

    Returns
    -------
    A dictionary mapping column names to dtypes.
    """
    from meerschaum.config._patch import apply_patch_to_config
    from meerschaum.utils.dtypes import MRSM_ALIAS_DTYPES
    parameters = self.get_parameters(refresh=refresh, debug=debug)
    configured_dtypes = parameters.get('dtypes', {})
    if debug:
        dprint(f"Configured dtypes for {self}:")
        mrsm.pprint(configured_dtypes)

    remote_dtypes = (
        self.infer_dtypes(persist=False, refresh=refresh, debug=debug)
        if infer
        else {}
    )
    if debug and infer:
        dprint(f"Remote dtypes for {self}:")
        mrsm.pprint(remote_dtypes)

    patched_dtypes = apply_patch_to_config((remote_dtypes or {}), (configured_dtypes or {}))

    dt_col = parameters.get('columns', {}).get('datetime', None)
    primary_col = parameters.get('columns', {}).get('primary', None)
    _dtypes = {
        col: MRSM_ALIAS_DTYPES.get(typ, typ)
        for col, typ in patched_dtypes.items()
        if col and typ
    }
    if dt_col and dt_col not in configured_dtypes:
        _dtypes[dt_col] = 'datetime'
    if primary_col and parameters.get('autoincrement', False) and primary_col not in _dtypes:
        _dtypes[primary_col] = 'int'

    return _dtypes


### Dtypes whose values are containers (`dict` / `list`), which Pandas cannot hash.
UNHASHABLE_DTYPES: Tuple[str, ...] = ('json',)


def validate_indices(self, debug: bool = False) -> mrsm.SuccessTuple:
    """
    Return whether this pipe's index columns can actually be used as indices.

    A `json` column holds `dict` or `list` values. Syncing sorts and deduplicates
    on the index columns in Pandas (`Series.unique()`, `DataFrame.sort_values()`),
    and both raise `TypeError: unhashable type: 'dict'` on container values. The
    failure surfaces on the *second* sync — the first one has nothing to diff
    against — so it is worth reporting up front instead of at that point.

    Note this is a client-side limitation, not a database one: on PostgreSQL the
    `json` dtype is stored as `JSONB`, which does support B-tree, hash, and GIN
    indices. Non-unique performance indices declared under `indices` are pure
    DDL and are not affected; only the index *roles* in `columns` are.

    Returns
    -------
    A `SuccessTuple` of whether the index columns are valid.
    """
    columns = self.columns or {}
    if not columns:
        return True, "Success"

    dtypes = self.get_dtypes(infer=False, debug=debug)
    offenders = {
        col_ix: col
        for col_ix, col in columns.items()
        if col and str(dtypes.get(col, '')).lower() in UNHASHABLE_DTYPES
    }
    if not offenders:
        return True, "Success"

    listing = ', '.join(
        f"'{col}' (as the '{col_ix}' index)"
        for col_ix, col in sorted(offenders.items())
    )
    return False, (
        f"Cannot use a 'json' column as an index column: {listing}.\n"
        "    JSON values are dictionaries or lists, which cannot be sorted or "
        "deduplicated when syncing.\n"
        "    Either give the column a scalar dtype (e.g. 'str'), or move it out of "
        "`columns` and\n"
        "    declare it under `indices` if you only need a database index on it."
    )


def get_columns(self, *args: str, error: bool = False) -> Union[str, Tuple[str]]:
    """
    Check if the requested columns are defined.

    Parameters
    ----------
    *args: str
        The column names to be retrieved.

    error: bool, default False
        If `True`, raise an `Exception` if the specified column is not defined.

    Returns
    -------
    A tuple of the same size of `args` or a `str` if `args` is a single argument.

    Examples
    --------
    >>> pipe = mrsm.Pipe('test', 'test')
    >>> pipe.columns = {'datetime': 'dt', 'id': 'id'}
    >>> pipe.get_columns('datetime', 'id')
    ('dt', 'id')
    >>> pipe.get_columns('value', error=True)
    Exception:  🛑 Missing 'value' column for Pipe('test', 'test').
    """
    from meerschaum.utils.warnings import error as _error
    if not args:
        args = tuple(self.columns.keys())
    col_names = []
    for col in args:
        col_name = None
        try:
            col_name = self.columns[col]
            if col_name is None and error:
                _error(f"Please define the name of the '{col}' column for {self}.")
        except Exception:
            col_name = None
        if col_name is None and error:
            _error(f"Missing '{col}'" + f" column for {self}.")
        col_names.append(col_name)
    if len(col_names) == 1:
        return col_names[0]
    return tuple(col_names)


def get_columns_types(
    self,
    refresh: bool = False,
    debug: bool = False,
) -> Union[Dict[str, str], None]:
    """
    Get a dictionary of a pipe's column names and their types.

    Parameters
    ----------
    refresh: bool, default False
        If `True`, invalidate the cache and fetch directly from the instance connector.

    debug: bool, default False:
        Verbosity toggle.

    Returns
    -------
    A dictionary of column names (`str`) to column types (`str`).

    Examples
    --------
    >>> pipe.get_columns_types()
    {
      'dt': 'TIMESTAMP WITH TIMEZONE',
      'id': 'BIGINT',
      'val': 'DOUBLE PRECISION',
    }
    >>>
    """
    from meerschaum.connectors import get_connector_plugin
    from meerschaum.utils.dtypes import get_current_timestamp

    now = get_current_timestamp('ms', as_int=True) / 1000
    cache_seconds = (
        mrsm.get_config('pipes', 'static', 'static_schema_cache_seconds')
        if self.static
        else mrsm.get_config('pipes', 'dtypes', 'columns_types_cache_seconds')
    )
    if refresh:
        self._clear_cache_key('_columns_types_timestamp', debug=debug)
        self._clear_cache_key('_columns_types', debug=debug)

    _columns_types = self._get_cached_value('_columns_types', debug=debug)
    if _columns_types:
        columns_types_timestamp = self._get_cached_value('_columns_types_timestamp', debug=debug)
        if columns_types_timestamp is not None:
            delta = now - columns_types_timestamp
            if delta < cache_seconds:
                if debug:
                    dprint(
                        f"Returning cached `columns_types` for {self} "
                        f"({round(delta, 2)} seconds old)."
                    )
                return _columns_types

    with mrsm.Venv(get_connector_plugin(self.instance_connector)):
        _columns_types = (
            self.instance_connector.get_pipe_columns_types(self, debug=debug)
            if hasattr(self.instance_connector, 'get_pipe_columns_types')
            else None
        )

    self._cache_value('_columns_types', _columns_types, debug=debug)
    self._cache_value('_columns_types_timestamp', now, debug=debug)
    return _columns_types or {}


def get_columns_indices(
    self,
    debug: bool = False,
    refresh: bool = False,
) -> Dict[str, List[Dict[str, str]]]:
    """
    Return a dictionary mapping columns to index information.
    """
    from meerschaum.connectors import get_connector_plugin
    from meerschaum.utils.dtypes import get_current_timestamp

    now = get_current_timestamp('ms', as_int=True) / 1000
    cache_seconds = (
        mrsm.get_config('pipes', 'static', 'static_schema_cache_seconds')
        if self.static
        else mrsm.get_config('pipes', 'dtypes', 'columns_types_cache_seconds')
    )
    if refresh:
        self._clear_cache_key('_columns_indices_timestamp', debug=debug)
        self._clear_cache_key('_columns_indices', debug=debug)

    _columns_indices = self._get_cached_value('_columns_indices', debug=debug)

    if _columns_indices:
        columns_indices_timestamp = self._get_cached_value('_columns_indices_timestamp', debug=debug)
        if columns_indices_timestamp is not None:
            delta = now - columns_indices_timestamp
            if delta < cache_seconds:
                if debug:
                    dprint(
                        f"Returning cached `columns_indices` for {self} "
                        f"({round(delta, 2)} seconds old)."
                    )
                return _columns_indices

    with mrsm.Venv(get_connector_plugin(self.instance_connector)):
        _columns_indices = (
            self.instance_connector.get_pipe_columns_indices(self, debug=debug)
            if hasattr(self.instance_connector, 'get_pipe_columns_indices')
            else None
        )

    self._cache_value('_columns_indices', _columns_indices, debug=debug)
    self._cache_value('_columns_indices_timestamp', now, debug=debug)
    return {k: v for k, v in _columns_indices.items() if k and v} or {}


def get_val_column(self, debug: bool = False) -> Union[str, None]:
    """
    Return the name of the value column if it's defined, otherwise make an educated guess.
    If not set in the `columns` dictionary, return the first numeric column that is not
    an ID or datetime column.
    If none may be found, return `None`.

    Parameters
    ----------
    debug: bool, default False:
        Verbosity toggle.

    Returns
    -------
    Either a string or `None`.
    """
    if debug:
        dprint('Attempting to determine the value column...')
    try:
        val_name = self.get_columns('value')
    except Exception:
        val_name = None
    if val_name is not None:
        if debug:
            dprint(f"Value column: {val_name}")
        return val_name

    cols = self.columns
    if cols is None:
        if debug:
            dprint('No columns could be determined. Returning...')
        return None
    try:
        dt_name = self.get_columns('datetime', error=False)
    except Exception:
        dt_name = None
    try:
        id_name = self.get_columns('id', errors=False)
    except Exception:
        id_name = None

    if debug:
        dprint(f"dt_name: {dt_name}")
        dprint(f"id_name: {id_name}")

    cols_types = self.get_columns_types(debug=debug)
    if cols_types is None:
        return None
    if debug:
        dprint(f"cols_types: {cols_types}")
    if dt_name is not None:
        cols_types.pop(dt_name, None)
    if id_name is not None:
        cols_types.pop(id_name, None)

    candidates = []
    candidate_keywords = {'float', 'double', 'precision', 'int', 'numeric',}
    for search_term in candidate_keywords:
        for col, typ in cols_types.items():
            if search_term in typ.lower():
                candidates.append(col)
                break
    if not candidates:
        if debug:
            dprint("No value column could be determined.")
        return None

    return candidates[0]


def guess_datetime(self) -> Union[str, None]:
    """
    Try to determine a pipe's datetime column.
    """
    _dtypes = self.dtypes

    ### Abort if the user explictly disallows a datetime index.
    if 'datetime' in _dtypes:
        if _dtypes['datetime'] is None:
            return None

    from meerschaum.utils.dtypes import are_dtypes_equal
    dt_cols = [
        col
        for col, typ in _dtypes.items()
        if are_dtypes_equal(typ, 'datetime')
    ]
    if not dt_cols:
        return None
    return dt_cols[0]


def get_indices(self) -> Dict[str, str]:
    """
    Return a dictionary mapping index keys to their names in the database.

    Returns
    -------
    A dictionary of index keys to index names.
    """
    from meerschaum.connectors import get_connector_plugin
    with mrsm.Venv(get_connector_plugin(self.instance_connector)):
        if hasattr(self.instance_connector, 'get_pipe_index_names'):
            result = self.instance_connector.get_pipe_index_names(self)
        else:
            result = {}
    
    return result
