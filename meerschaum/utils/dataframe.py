#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Choose a DataFrame library, convert frames and run DataFrame operations.
"""

from __future__ import annotations

from datetime import datetime
from collections import defaultdict

import meerschaum as mrsm
from meerschaum.utils.typing import (
    Optional, Dict, Any, List, Generator,
    Iterator, Iterable, Union, TYPE_CHECKING, Tuple,
)
from meerschaum import _core
from ._dataframe_columns import (
    get_unhashable_cols, get_json_cols, get_numeric_cols, get_bool_cols, get_uuid_cols,
    get_datetime_cols, get_datetime_cols_types, get_date_cols, get_bytes_cols, get_geometry_cols,
    get_geometry_cols_types, get_special_cols,
)
from ._dataframe_parsing import (
    add_missing_cols_to_df, parse_df_datetimes, df_from_literal, chunksize_to_npartitions,
    get_first_valid_dask_partition,
)

### Keep the published module path for API documentation and pickling.
for _function in (
    get_unhashable_cols, get_json_cols, get_numeric_cols, get_bool_cols, get_uuid_cols,
    get_datetime_cols, get_datetime_cols_types, get_date_cols, get_bytes_cols, get_geometry_cols,
    get_geometry_cols_types, get_special_cols, add_missing_cols_to_df, parse_df_datetimes,
    df_from_literal, chunksize_to_npartitions, get_first_valid_dask_partition,
):
    _function.__module__ = __name__
del _function

if TYPE_CHECKING:
    pd, dask = mrsm.attempt_import('pandas', 'dask')


#: The DataFrame libraries Meerschaum returns frames in (`meerschaum:dataframe`).
DATAFRAME_LIBRARIES: Tuple[str, ...] = ('polars', 'pandas')

#: The environment variable that overrides `meerschaum:dataframe` for one process (and the jobs
#: and workers it starts).
DATAFRAME_ENV_VAR: str = 'MRSM_DATAFRAME'

#: The library of a root that does not say (a fresh root writes `dataframe: polars`).
DEFAULT_DATAFRAME_LIBRARY: str = 'polars'

#: The extra that installs each library.
DATAFRAME_EXTRAS: Dict[str, str] = {'polars': 'polars', 'pandas': 'pandas'}


def _normalize_dataframe_library(value: Any, source: str) -> str:
    """Return `'polars'` or `'pandas'` for a configured value, or raise naming `source`."""
    if value is None:
        return DEFAULT_DATAFRAME_LIBRARY
    text = str(value).strip().lower()
    if not text:
        return DEFAULT_DATAFRAME_LIBRARY
    if text not in DATAFRAME_LIBRARIES:
        raise ValueError(
            f"Unknown DataFrame library '{value}' ({source}): use 'polars' or 'pandas'."
        )
    return text


def get_dataframe_library() -> str:
    """
    Return the DataFrame library Meerschaum returns frames in: `'polars'` or `'pandas'`.

    The setting is `dataframe` in `meerschaum.yaml` (config path `meerschaum:dataframe`), and the
    `MRSM_DATAFRAME` environment variable overrides it for one process (and the jobs it starts).
    A fresh root writes `dataframe: polars`; a root created by Meerschaum 4 or by an earlier 5.0
    release candidate is given `dataframe: pandas` the first time 5.0.0rc15 or newer opens it.

    Every API that returns a DataFrame follows it (`Pipe.get_data()`, `SQLConnector.read()`,
    `Pipe.fetch()`, `Plan.to_dataframe()`, the frames handed to plugin code, ...), and
    `as_polars=True` / `as_pandas=True` override it for one call.

    Returns
    -------
    `'polars'` or `'pandas'`.

    Examples
    --------
    >>> import os
    >>> os.environ['MRSM_DATAFRAME'] = 'pandas'
    >>> get_dataframe_library()
    'pandas'
    """
    import os
    value = os.environ.get(DATAFRAME_ENV_VAR, None)
    if value is not None and value.strip():
        return _normalize_dataframe_library(value, DATAFRAME_ENV_VAR)
    from meerschaum.config import get_config
    return _normalize_dataframe_library(
        get_config('meerschaum', 'dataframe', warn=False),
        'meerschaum:dataframe',
    )


def resolve_dataframe_library(
    as_polars: Optional[bool] = None,
    as_pandas: Optional[bool] = None,
) -> str:
    """
    Return the library one call returns its frames in: `'polars'` or `'pandas'`.

    Parameters
    ----------
    as_polars: Optional[bool], default None
        `True` asks for Polars and `False` for pandas (Meerschaum 4's meaning of
        `as_polars=False`). `None` follows `get_dataframe_library()`.

    as_pandas: Optional[bool], default None
        `True` asks for pandas and `False` for Polars. `None` follows the setting.

    Returns
    -------
    `'polars'` or `'pandas'`. Asking for both (or for neither) raises a `ValueError`.
    """
    wants_polars = None if as_polars is None else bool(as_polars)
    wants_pandas = None if as_pandas is None else bool(as_pandas)
    if wants_polars is not None and wants_pandas is not None and wants_polars == wants_pandas:
        raise ValueError(
            "`as_polars` and `as_pandas` contradict each other: pass only one of them."
        )
    if wants_polars is not None:
        return 'polars' if wants_polars else 'pandas'
    if wants_pandas is not None:
        return 'pandas' if wants_pandas else 'polars'
    return get_dataframe_library()


def wants_polars(
    as_polars: Optional[bool] = None,
    as_pandas: Optional[bool] = None,
) -> bool:
    """Return whether one call returns Polars frames (see `resolve_dataframe_library()`)."""
    return resolve_dataframe_library(as_polars=as_polars, as_pandas=as_pandas) == 'polars'


def import_dataframe_library(library: Optional[str] = None) -> Any:
    """
    Import the `polars` or `pandas` module (the configured one by default).

    A missing library is installed into the `mrsm` virtual environment when automatic installs are
    allowed (as for any other optional package); otherwise the `ImportError` names the extra to
    install (`pip install meerschaum[polars]` or `pip install meerschaum[pandas]`).
    """
    library = library or get_dataframe_library()
    from meerschaum.utils.packages import attempt_import, import_pandas
    module = None
    try:
        if library == 'pandas':
            module = import_pandas(warn=False)
        else:
            module = attempt_import(library, lazy=False, warn=False)
    except Exception:
        module = None
    if module is None:
        raise missing_dataframe_library_error(library)
    return module


def ensure_dataframe_library(library: Optional[str] = None) -> Any:
    """
    Return the `polars` or `pandas` module (the configured one by default), importing it on the
    first call (`import_dataframe_library()`: installed on first use when automatic installs
    are allowed, else an `ImportError` naming the extra). Cheap once the module is imported.
    """
    import sys
    library = library or get_dataframe_library()
    module = sys.modules.get(library, None)
    if module is not None and not getattr(getattr(module, '__spec__', None), '_initializing', False):
        if library != 'pandas' or 'pyarrow' in sys.modules:
            return module
    return import_dataframe_library(library)


def missing_dataframe_library_error(library: str) -> ImportError:
    """The `ImportError` for a DataFrame library that is not installed (names the extra)."""
    extra = DATAFRAME_EXTRAS.get(library, library)
    other = 'pandas' if library == 'polars' else 'polars'
    return ImportError(
        f"Meerschaum returns {library} DataFrames here, but {library} is not installed. "
        f"Install it with `pip install meerschaum[{extra}]`, "
        f"or set `dataframe: {other}` in meerschaum.yaml (`MRSM_DATAFRAME={other}`)."
    )


def is_polars_frame(df: Any) -> bool:
    """Whether `df` is a Polars DataFrame or LazyFrame."""
    return (type(df).__module__ or '').split('.')[0] == 'polars'


def is_pandas_frame(df: Any) -> bool:
    """Whether `df` is a pandas (or GeoPandas) DataFrame."""
    return (
        (type(df).__module__ or '').split('.')[0] in ('pandas', 'geopandas')
        and hasattr(df, 'iloc')
    )


def frame_library_of(df: Any) -> Optional[str]:
    """`'polars'`, `'pandas'` or `None`: the library of a DataFrame (or `None` for other data)."""
    if is_polars_frame(df):
        return 'polars'
    if is_pandas_frame(df):
        return 'pandas'
    return None


def output_library_for(
    df: Any,
    as_polars: Optional[bool] = None,
    as_pandas: Optional[bool] = None,
) -> str:
    """
    The library a function that transforms a frame returns: what the call asks for
    (`as_polars` / `as_pandas`), else the library `df` came in (a Polars frame stays Polars, a
    pandas frame pandas), else (documents, dictionaries, Arrow data) `get_dataframe_library()`.
    """
    if as_polars is not None or as_pandas is not None:
        return resolve_dataframe_library(as_polars=as_polars, as_pandas=as_pandas)
    return frame_library_of(df) or get_dataframe_library()


def frame_from_arrow(
    data: Any,
    *,
    as_polars: Optional[bool] = None,
    as_pandas: Optional[bool] = None,
    dtypes: Optional[Dict[str, str]] = None,
    debug: bool = False,
) -> Any:
    """
    Build the configured library's DataFrame from Arrow data (the one conversion every
    frame-returning API uses).

    Parameters
    ----------
    data: Any
        Anything that implements the Arrow PyCapsule interface (`__arrow_c_stream__` or
        `__arrow_c_array__`): a `meerschaum._core.ArrowStream`, a `pyarrow.Table`,
        `RecordBatch` or `RecordBatchReader`, ... or a list (or tuple) of record batches with one
        schema. A pandas or Polars DataFrame is converted to the requested library.
        `None` returns `None`.

    as_polars: Optional[bool], default None
        `True` returns Polars, `False` pandas; `None` follows `get_dataframe_library()`.

    as_pandas: Optional[bool], default None
        `True` returns pandas, `False` Polars; `None` follows the setting.

    dtypes: Optional[Dict[str, str]], default None
        Per-column dtypes: Meerschaum dtype strings (`'int'`, `'json'`, `'geometry[Point, 4326]'`,
        ...) or pandas dtype strings (`'Int64'`, `'int64[pyarrow]'`, ...).
        For pandas they restore the exact pandas dtype within the column's kind, as every read of
        the façade does (`int64` vs `Int64` vs `int64[pyarrow]`, the datetime unit); a dtype of
        another kind does not cast the column. For Polars, declared `json` and `geometry`
        columns become extension columns even when every value is null.

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    A `polars.DataFrame` or a `pandas.DataFrame` (a `geopandas.GeoDataFrame` when there are
    geometry columns): JSON, UUID, numeric and geometry columns are restored from the Arrow
    field metadata the kernel writes (`ARROW:extension:name`, `meerschaum:dtype`). Polars frames
    carry geometry as GeoArrow WKB (binary) with the CRS in the field metadata.

    Examples
    --------
    >>> import pyarrow as pa
    >>> frame_from_arrow(pa.table({'a': [1, None]}), as_pandas=True).dtypes
    a    Int64
    dtype: object
    >>> frame_from_arrow(pa.table({'a': [1, None]}), as_polars=True).schema
    Schema([('a', Int64)])
    """
    if data is None:
        return None
    library = resolve_dataframe_library(as_polars=as_polars, as_pandas=as_pandas)
    to_polars_frame = library == 'polars'
    current = frame_library_of(data)
    if current is not None:
        if current == library:
            return data
        return to_polars(data) if to_polars_frame else to_pandas(data)
    ensure_dataframe_library(library)
    if isinstance(data, (list, tuple)):
        data = list(data)
    _rust = _core.frame_from_arrow
    return _rust(
        data,
        as_polars=to_polars_frame,
        dtypes=({str(col): str(typ) for col, typ in dtypes.items()} if dtypes else None),
        debug=debug,
    )


def to_pandas(df: Any) -> Any:
    """Convert a Polars DataFrame or LazyFrame to Pandas; otherwise return ``df``."""
    if df.__class__.__module__.split('.')[0] != 'polars':
        return df
    if df.__class__.__name__ == 'LazyFrame':
        df = df.collect()
    json_cols = [
        col
        for col, typ in df.schema.items()
        if getattr(typ, 'ext_name', lambda: None)() == 'arrow.json'
    ]
    if json_cols:
        df = df.with_columns(df[col].ext.storage() for col in json_cols)
    pandas_df = df.to_pandas(use_pyarrow_extension_array=True)
    if json_cols:
        import json
        for col in json_cols:
            pandas_df[col] = pandas_df[col].apply(
                lambda value: json.loads(value) if isinstance(value, str) else None
            )
    return pandas_df


def to_polars(
    df: Any,
    geometry_cols_types_srids: Optional[Dict[str, Tuple[str, Any]]] = None,
    json_cols: Optional[List[str]] = None,
) -> Any:
    """Convert a Pandas DataFrame to Polars; otherwise return ``df``."""
    if df.__class__.__module__.split('.')[0] == 'polars':
        return df
    polars = mrsm.attempt_import('polars')
    geometry_cols_types_srids = (
        get_geometry_cols(df, with_types_srids=True)
        if geometry_cols_types_srids is None and get_geometry_cols(df)
        else (geometry_cols_types_srids or {})
    )
    geometry_cols_types_srids = {
        col: type_srid
        for col, type_srid in geometry_cols_types_srids.items()
        if col in df.columns
    }
    json_cols = [col for col in (json_cols or []) if col in df.columns]
    if geometry_cols_types_srids or json_cols:
        try:
            import json
            geometry_cols = list(geometry_cols_types_srids)
            special_cols = list(dict.fromkeys(geometry_cols + json_cols))
            polars_df = to_polars(
                df.drop(columns=special_cols),
                geometry_cols_types_srids={},
                json_cols=[],
            )
            if geometry_cols:
                from meerschaum.utils.dtypes import attempt_cast_to_geometry
                shapely = mrsm.attempt_import('shapely', lazy=False)
                ### Import inside the `mrsm` venv context: callers (e.g. `mrsm.entry()`)
                ### may have deactivated it, and a bare import would then silently
                ### skip registration so Arrow exports plain binary storage.
                try:
                    geoarrow_pyarrow = mrsm.attempt_import(
                        'geoarrow.types.type_pyarrow',
                        lazy=False,
                        warn=False,
                        install=False,
                    )
                    geoarrow_pyarrow.register_extension_types()
                except Exception:
                    pass
            for col, (_, srid) in geometry_cols_types_srids.items():
                crs = str(srid) if srid else None
                if crs and ':' not in crs:
                    crs = 'EPSG:' + crs
                metadata = json.dumps(
                    ({'crs': crs, 'crs_type': 'authority_code'} if crs else {}),
                    separators=(',', ':'),
                )
                polars_df = polars_df.with_columns(polars.Series(
                    col,
                    shapely.to_wkb(
                        attempt_cast_to_geometry(df[col]),
                        hex=False,
                        include_srid=True,
                    ).tolist(),
                    dtype=polars.Extension('geoarrow.wkb', polars.Binary, metadata),
                ))
            if json_cols:
                from meerschaum.utils.dtypes import json_serialize_value, value_is_null
                for col in json_cols:
                    values = []
                    for value in df[col].tolist():
                        if value_is_null(value):
                            values.append(None)
                            continue
                        if isinstance(value, str):
                            try:
                                value = json.loads(value)
                            except json.JSONDecodeError:
                                pass
                        values.append(json.dumps(
                            value,
                            default=json_serialize_value,
                            separators=(',', ':'),
                            allow_nan=False,
                        ))
                    polars_df = polars_df.with_columns(polars.Series(
                        col,
                        values,
                        dtype=polars.Extension('arrow.json', polars.String, ''),
                    ))
            return polars_df.select(list(df.columns))
        except Exception:
            # ponytail: Preserve compatibility if Polars changes its unstable extension API.
            pass
    if get_uuid_cols(df):
        return polars.DataFrame(df.to_dict(orient='list'), strict=False)
    try:
        return polars.from_pandas(df, include_index=False)
    except (TypeError, ValueError):
        # ponytail: Preserve unsupported Python objects; remove when Polars supports UUIDs.
        return polars.DataFrame(df.to_dict(orient='list'), strict=False)


def filter_unseen_df(
    old_df: 'pd.DataFrame',
    new_df: 'pd.DataFrame',
    safe_copy: bool = True,
    dtypes: Optional[Dict[str, Any]] = None,
    include_unchanged_columns: bool = False,
    coerce_mixed_numerics: bool = True,
    debug: bool = False,
) -> 'pd.DataFrame':
    """
    Left join two DataFrames to find the newest unseen data.

    Parameters
    ----------
    old_df: 'pd.DataFrame'
        The original (target) dataframe. Acts as a filter on the `new_df`.

    new_df: 'pd.DataFrame'
        The fetched (source) dataframe. Rows that are contained in `old_df` are removed.

    safe_copy: bool, default True
        If `True`, create a copy before comparing and modifying the dataframes.
        Setting to `False` may mutate the DataFrames.

    dtypes: Optional[Dict[str, Any]], default None
        Optionally specify the datatypes of the dataframe.

    include_unchanged_columns: bool, default False
        If `True`, include columns which haven't changed on rows which have changed.

    coerce_mixed_numerics: bool, default True
        If `True`, cast mixed integer and float columns between the old and new dataframes into
        numeric values (`decimal.Decimal`).

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    A pandas dataframe of the new, unseen rows in `new_df`.

    Examples
    --------
    ```python
    >>> import pandas as pd
    >>> df1 = pd.DataFrame({'a': [1,2]})
    >>> df2 = pd.DataFrame({'a': [2,3]})
    >>> filter_unseen_df(df1, df2)
       a
    0  3

    ```

    """
    _rust = _core.filter_unseen_df
    return _rust(
        old_df, new_df=new_df, safe_copy=safe_copy, dtypes=dtypes,
        include_unchanged_columns=include_unchanged_columns,
        coerce_mixed_numerics=coerce_mixed_numerics, debug=debug,
    )


def enforce_dtypes(
    df: 'pd.DataFrame',
    dtypes: Dict[str, str],
    explicit_dtypes: Optional[Dict[str, str]] = None,
    safe_copy: bool = True,
    coerce_numeric: bool = False,
    coerce_timezone: bool = True,
    strip_timezone: bool = False,
    as_polars: Optional[bool] = None,
    debug: bool = False,
    as_pandas: Optional[bool] = None,
) -> 'pd.DataFrame':
    """
    Enforce the `dtypes` dictionary on a DataFrame.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame on which to enforce dtypes.

    dtypes: Dict[str, str]
        The data types to attempt to enforce on the DataFrame.

    explicit_dtypes: Optional[Dict[str, str]], default None
        If provided, automatic dtype coersion will respect explicitly configured
        dtypes (`int`, `float`, `numeric`).

    safe_copy: bool, default True
        If `True`, create a copy before comparing and modifying the dataframes.
        Setting to `False` may mutate the DataFrames.
        See `meerschaum.utils.dataframe.filter_unseen_df`.

    coerce_numeric: bool, default False
        If `True`, convert float and int collisions to numeric.

    coerce_timezone: bool, default True
        If `True`, convert datetimes to UTC.

    strip_timezone: bool, default False
        If `coerce_timezone` and `strip_timezone` are `True`,
        remove timezone information from datetimes.

    as_polars: Optional[bool], default None
        `True` returns a Polars DataFrame, `False` a pandas one. By default the result is the
        library `df` came in (a Polars frame stays Polars, a pandas frame pandas).

    debug: bool, default False
        Verbosity toggle.

    as_pandas: Optional[bool], default None
        `True` returns a pandas DataFrame, `False` a Polars one (see `as_polars`).

    Returns
    -------
    The DataFrame with the types enforced, of the library `df` came in (or the one asked for).
    """
    if df is None:
        return df
    library = output_library_for(df, as_polars=as_polars, as_pandas=as_pandas)
    _rust = _core.enforce_dtypes
    return _rust(
        df, dtypes=dtypes, explicit_dtypes=explicit_dtypes, safe_copy=safe_copy,
        coerce_numeric=coerce_numeric, coerce_timezone=coerce_timezone,
        strip_timezone=strip_timezone, as_polars=(library == 'polars'), debug=debug,
    )


def get_datetime_bound_from_df(
    df: Union['pd.DataFrame', Dict[str, List[Any]], List[Dict[str, Any]]],
    datetime_column: str,
    minimum: bool = True,
) -> Union[int, datetime, None]:
    """
    Return the minimum or maximum datetime (or integer) from a DataFrame.

    Parameters
    ----------
    df: Union['pd.DataFrame', Dict[str, List[Any]], List[Dict[str, Any]]]
        The DataFrame, list, or dict which contains the range axis.

    datetime_column: str
        The name of the datetime (or int) column.

    minimum: bool
        Whether to return the minimum (default) or maximum value.

    Returns
    -------
    The minimum or maximum datetime value in the dataframe, or `None`.
    """
    from meerschaum.utils.dtypes import to_datetime, value_is_null

    if df is None:
        return None
    if not datetime_column:
        return None

    def compare(a, b):
        if a is None:
            return b
        if b is None:
            return a
        if minimum:
            return a if a < b else b
        return a if a > b else b

    if isinstance(df, list):
        if len(df) == 0:
            return None
        best_yet = df[0].get(datetime_column, None)
        for doc in df:
            val = doc.get(datetime_column, None)
            best_yet = compare(best_yet, val)
        return best_yet

    if isinstance(df, dict):
        if datetime_column not in df:
            return None
        best_yet = df[datetime_column][0]
        for val in df[datetime_column]:
            best_yet = compare(best_yet, val)
        return best_yet

    if 'DataFrame' in str(type(df)):
        from meerschaum.utils.dtypes import are_dtypes_equal
        pandas = mrsm.attempt_import('pandas')
        is_dask = 'dask' in df.__module__

        if datetime_column not in df.columns:
            return None

        try:
            dt_val = (
                df[datetime_column].min(skipna=True)
                if minimum
                else df[datetime_column].max(skipna=True)
            )
        except Exception:
            dt_val = pandas.NA
        if is_dask and dt_val is not None and dt_val is not pandas.NA:
            dt_val = dt_val.compute()

        return (
            to_datetime(dt_val, as_pydatetime=True)
            if are_dtypes_equal(str(type(dt_val)), 'datetime')
            else (dt_val if not value_is_null(dt_val) else None)
        )

    return None


def get_unique_index_values(
    df: Union['pd.DataFrame', Dict[str, List[Any]], List[Dict[str, Any]]],
    indices: List[str],
) -> Dict[str, List[Any]]:
    """
    Return a dictionary of the unique index values in a DataFrame.

    Parameters
    ----------
    df: Union['pd.DataFrame', Dict[str, List[Any]], List[Dict[str, Any]]]
        The dataframe (or list or dict) which contains index values.

    indices: List[str]
        The list of index columns.

    Returns
    -------
    A dictionary mapping indices to unique values.
    """
    if df is None:
        return {}
    if 'dataframe' in str(type(df)).lower():
        pandas = mrsm.attempt_import('pandas')
        return {
            col: list({
                (val if val is not pandas.NA else None)
                for val in df[col].unique()
            })
            for col in indices
            if col in df.columns
        }

    unique_indices = defaultdict(lambda: set())
    if isinstance(df, list):
        for doc in df:
            for index in indices:
                if index in doc:
                    unique_indices[index].add(doc[index])

    elif isinstance(df, dict):
        for index in indices:
            if index in df:
                unique_indices[index] = unique_indices[index].union(set(df[index]))

    return {key: list(val) for key, val in unique_indices.items()}


def df_is_chunk_generator(df: Any) -> bool:
    """
    Determine whether to treat `df` as a chunk generator.

    Note this should only be used in a context where generators are expected,
    as it will return `True` for any iterable.

    Parameters
    ----------
    The DataFrame or chunk generator to evaluate.

    Returns
    -------
    A `bool` indicating whether to treat `df` as a generator.
    """
    return (
        not isinstance(df, (dict, list, str))
        and 'DataFrame' not in str(type(df))
        and isinstance(df, (Generator, Iterable, Iterator))
    )


def query_df(
    df: 'pd.DataFrame',
    params: Optional[Dict[str, Any]] = None,
    begin: Union[datetime, int, None] = None,
    end: Union[datetime, int, None] = None,
    datetime_column: Optional[str] = None,
    select_columns: Optional[List[str]] = None,
    omit_columns: Optional[List[str]] = None,
    inplace: bool = False,
    reset_index: bool = False,
    coerce_types: bool = False,
    debug: bool = False,
) -> 'pd.DataFrame':
    """
    Query the dataframe with the params dictionary.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame to query against.

    params: Optional[Dict[str, Any]], default None
        The parameters dictionary to use for the query.

    begin: Union[datetime, int, None], default None
        If `begin` and `datetime_column` are provided, only return rows with a timestamp
        greater than or equal to this value.

    end: Union[datetime, int, None], default None
        If `begin` and `datetime_column` are provided, only return rows with a timestamp
        less than this value.

    datetime_column: Optional[str], default None
        A `datetime_column` must be provided to use `begin` and `end`.

    select_columns: Optional[List[str]], default None
        If provided, only return these columns.

    omit_columns: Optional[List[str]], default None
        If provided, do not include these columns in the result.

    inplace: bool, default False
        If `True`, modify the DataFrame inplace rather than creating a new DataFrame.

    reset_index: bool, default False
        If `True`, reset the index in the resulting DataFrame.

    coerce_types: bool, default False
        If `True`, cast the dataframe and parameters as strings before querying.

    Returns
    -------
    A Pandas DataFrame query result.
    """
    _rust = _core.query_df
    return _rust(
        df, params=params, begin=begin, end=end, datetime_column=datetime_column,
        select_columns=select_columns, omit_columns=omit_columns, inplace=inplace,
        reset_index=reset_index, coerce_types=coerce_types, debug=debug,
    )


def to_json(
    df: 'pd.DataFrame',
    safe_copy: bool = True,
    orient: str = 'records',
    date_format: str = 'iso',
    date_unit: str = 'us',
    double_precision: int = 15,
    geometry_format: str = 'geojson',
    **kwargs: Any
) -> str:
    """
    Serialize the given dataframe as a JSON string.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame to be serialized.

    safe_copy: bool, default True
        If `False`, modify the DataFrame inplace.

    date_format: str, default 'iso'
        The default format for timestamps.

    date_unit: str, default 'us'
        The precision of the timestamps.

    double_precision: int, default 15
        The number of decimal places to use when encoding floating point values (maximum 15).

    geometry_format: str, default 'geojson'
        The serialization format for geometry data.
        Accepted values are `geojson`, `wkb_hex`, and `wkt`.

    Returns
    -------
    A JSON string.
    """
    import warnings
    from meerschaum.utils.packages import import_pandas
    from meerschaum.utils.dtypes import (
        serialize_bytes,
        serialize_decimal,
        serialize_geometry,
        serialize_date,
    )
    pd = import_pandas()
    uuid_cols = get_uuid_cols(df)
    bytes_cols = get_bytes_cols(df)
    numeric_cols = get_numeric_cols(df)
    date_cols = get_date_cols(df)
    geometry_cols = get_geometry_cols(df)
    geometry_cols_srids = {
        col: int((getattr(df[col].crs, 'srs', '') or '').split(':', maxsplit=1)[-1] or '0')
        for col in geometry_cols
    } if 'geodataframe' in str(type(df)).lower() else {}
    if safe_copy and bool(uuid_cols or bytes_cols or geometry_cols or numeric_cols):
        df = df.copy()
    if 'geodataframe' in str(type(df)).lower():
        geometry_data = {
            col: df[col]
            for col in geometry_cols
        }
        df = pd.DataFrame({
            col: df[col]
            for col in df.columns
            if col not in geometry_cols
        })
        for col in geometry_cols:
            df[col] = pd.Series(ob for ob in geometry_data[col])
    for col in uuid_cols:
        df[col] = df[col].astype(str)
    for col in bytes_cols:
        df[col] = df[col].apply(serialize_bytes)
    for col in numeric_cols:
        df[col] = df[col].apply(serialize_decimal)
    for col in date_cols:
        df[col] = df[col].apply(serialize_date)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for col in geometry_cols:
            srid = geometry_cols_srids.get(col, None) or None
            df[col] = pd.Series(
                serialize_geometry(val, geometry_format=geometry_format, srid=srid)
                for val in df[col]
            )
    return df.infer_objects().fillna(pd.NA).to_json(
        date_format=date_format,
        date_unit=date_unit,
        double_precision=double_precision,
        orient=orient,
        **kwargs
    )


def to_simple_lines(df: 'pd.DataFrame') -> str:
    """
    Serialize a Pandas Dataframe as lines of simple dictionaries.

    Parameters
    ----------
    df: pd.DataFrame
        The dataframe to serialize into simple lines text.

    Returns
    -------
    A string of simple line dictionaries joined by newlines.
    """
    from meerschaum.utils.misc import to_simple_dict
    if df is None or len(df) == 0:
        return ''

    docs = df if isinstance(df, list) else df.to_dict(orient='records')
    return '\n'.join(to_simple_dict(doc) for doc in docs)


def parse_simple_lines(data: str) -> 'pd.DataFrame':
    """
    Parse simple lines text into a DataFrame.

    Parameters
    ----------
    data: str
        The simple lines text to parse into a DataFrame.

    Returns
    -------
    A dataframe containing the rows serialized in `data`.
    """
    from meerschaum.utils.misc import string_to_dict
    from meerschaum.utils.packages import import_pandas
    pd = import_pandas()
    lines = data.splitlines()
    try:
        docs = [string_to_dict(line) for line in lines]
        df = pd.DataFrame(docs)
    except Exception:
        df = None

    if df is None:
        raise ValueError("Cannot parse simple lines into a dataframe.")

    return df
