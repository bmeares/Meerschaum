#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Filter, query and serialize frames. Library selection and conversion live in `_dataframe_library`.
"""

from __future__ import annotations

from datetime import datetime
from collections import defaultdict

import meerschaum as mrsm
from meerschaum.utils.typing import (
    Optional, Dict, Any, List, Generator, Iterator, Iterable, Union, TYPE_CHECKING,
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

from . import _dataframe_library
from ._dataframe_library import (
    get_dataframe_library, resolve_dataframe_library, wants_polars, import_dataframe_library,
    ensure_dataframe_library, missing_dataframe_library_error, is_polars_frame, is_pandas_frame,
    frame_library_of, output_library_for, frame_from_arrow, to_pandas, to_polars,
)

DATAFRAME_LIBRARIES = _dataframe_library.DATAFRAME_LIBRARIES
DATAFRAME_ENV_VAR = _dataframe_library.DATAFRAME_ENV_VAR
DEFAULT_DATAFRAME_LIBRARY = _dataframe_library.DEFAULT_DATAFRAME_LIBRARY
DATAFRAME_EXTRAS = _dataframe_library.DATAFRAME_EXTRAS

### Keep the published module path for API documentation and pickling.
for _function in (
    get_dataframe_library, resolve_dataframe_library, wants_polars, import_dataframe_library,
    ensure_dataframe_library, missing_dataframe_library_error, is_polars_frame, is_pandas_frame,
    frame_library_of, output_library_for, frame_from_arrow, to_pandas, to_polars,
    get_unhashable_cols, get_json_cols, get_numeric_cols, get_bool_cols, get_uuid_cols,
    get_datetime_cols, get_datetime_cols_types, get_date_cols, get_bytes_cols, get_geometry_cols,
    get_geometry_cols_types, get_special_cols, add_missing_cols_to_df, parse_df_datetimes,
    df_from_literal, chunksize_to_npartitions, get_first_valid_dask_partition,
):
    _function.__module__ = __name__
del _function

if TYPE_CHECKING:
    pd, dask = mrsm.attempt_import('pandas', 'dask')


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
