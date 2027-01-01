"""Identify DataFrame columns by their values and dtypes."""

from __future__ import annotations

from datetime import date

import meerschaum as mrsm
from meerschaum import _core
from meerschaum.utils.typing import Any, Dict, Hashable, List, Tuple, Union, TYPE_CHECKING
from ._dataframe_parsing import get_first_valid_dask_partition

if TYPE_CHECKING:
    pd = mrsm.attempt_import('pandas')


def get_unhashable_cols(df: 'pd.DataFrame') -> List[str]:
    """
    Get the columns which contain unhashable objects from a Pandas DataFrame.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame which may contain unhashable objects.

    Returns
    -------
    A list of columns.
    """
    if df is None:
        return []
    if len(df) == 0:
        return []

    is_dask = 'dask' in df.__module__
    if is_dask:
        from meerschaum.utils.packages import attempt_import
        pandas = attempt_import('pandas')
        df = pandas.DataFrame(get_first_valid_dask_partition(df))
    return [
        col for col, val in df.iloc[0].items()
        if not isinstance(val, Hashable)
    ]


def get_json_cols(df: 'pd.DataFrame') -> List[str]:
    """
    Get the columns which contain unhashable objects from a Pandas DataFrame.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame which may contain unhashable objects.

    Returns
    -------
    A list of columns to be encoded as JSON.
    """
    _rust = _core.get_json_cols
    return _rust(df)


def get_numeric_cols(df: 'pd.DataFrame') -> List[str]:
    """
    Get the columns which contain `decimal.Decimal` objects from a Pandas DataFrame.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame which may contain decimal objects.

    Returns
    -------
    A list of columns to treat as numerics.
    """
    _rust = _core.get_numeric_cols
    return _rust(df)


def get_bool_cols(df: 'pd.DataFrame') -> List[str]:
    """
    Get the columns which contain `bool` objects from a Pandas DataFrame.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame which may contain bools.

    Returns
    -------
    A list of columns to treat as bools.
    """
    if df is None:
        return []

    is_dask = 'dask' in df.__module__
    if is_dask:
        df = get_first_valid_dask_partition(df)

    if len(df) == 0:
        return []

    from meerschaum.utils.dtypes import are_dtypes_equal

    return [
        col
        for col, typ in df.dtypes.items()
        if are_dtypes_equal(str(typ), 'bool')
    ]


def get_uuid_cols(df: 'pd.DataFrame') -> List[str]:
    """
    Get the columns which contain `uuid.UUID` objects from a Pandas DataFrame.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame which may contain UUID objects.

    Returns
    -------
    A list of columns to treat as UUIDs.
    """
    _rust = _core.get_uuid_cols
    return _rust(df)


def get_datetime_cols(
    df: 'pd.DataFrame',
    timezone_aware: bool = True,
    timezone_naive: bool = True,
    with_tz_precision: bool = False,
) -> Union[List[str], Dict[str, Tuple[Union[str, None], str]]]:
    """
    Get the columns which contain `datetime` or `Timestamp` objects from a Pandas DataFrame.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame which may contain `datetime` or `Timestamp` objects.

    timezone_aware: bool, default True
        If `True`, include timezone-aware datetime columns.

    timezone_naive: bool, default True
        If `True`, include timezone-naive datetime columns.

    with_tz_precision: bool, default False
        If `True`, return a dictionary mapping column names to tuples in the form
        `(timezone, precision)`.

    Returns
    -------
    A list of columns to treat as datetimes, or a dictionary of columns to tz+precision tuples
    (if `with_tz_precision` is `True`).
    """
    _rust = _core.get_datetime_cols
    return _rust(
        df, timezone_aware=timezone_aware, timezone_naive=timezone_naive,
        with_tz_precision=with_tz_precision,
    )


def get_datetime_cols_types(df: 'pd.DataFrame') -> Dict[str, str]:
    """
    Return a dictionary mapping datetime columns to specific types strings.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame which may contain datetime columns.

    Returns
    -------
    A dictionary mapping the datetime columns' names to dtype strings
    (containing timezone and precision metadata).

    Examples
    --------
    >>> from datetime import datetime, timezone
    >>> import pandas as pd
    >>> df = pd.DataFrame({'dt_tz_aware': [datetime(2025, 1, 1, tzinfo=timezone.utc)]})
    >>> get_datetime_cols_types(df)
    {'dt_tz_aware': 'datetime64[us, UTC]'}
    >>> df = pd.DataFrame({'distant_dt': [datetime(1, 1, 1)]})
    >>> get_datetime_cols_types(df)
    {'distant_dt': 'datetime64[us]'}
    >>> df = pd.DataFrame({'dt_second': datetime(2025, 1, 1)})
    >>> df['dt_second'] = df['dt_second'].astype('datetime64[s]')
    >>> get_datetime_cols_types(df)
    {'dt_second': 'datetime64[s]'}
    """
    from meerschaum.utils.dtypes import MRSM_PRECISION_UNITS_ABBREVIATIONS
    dt_cols_tuples = get_datetime_cols(df, with_tz_precision=True)
    if not dt_cols_tuples:
        return {}

    return {
        col: (
            f"datetime64[{MRSM_PRECISION_UNITS_ABBREVIATIONS[precision]}]"
            if tz is None
            else f"datetime64[{MRSM_PRECISION_UNITS_ABBREVIATIONS[precision]}, {tz}]"
        )
        for col, (tz, precision) in dt_cols_tuples.items()
    }


def get_date_cols(df: 'pd.DataFrame') -> List[str]:
    """
    Get the `date` columns from a Pandas DataFrame.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame which may contain dates.

    Returns
    -------
    A list of columns to treat as dates.
    """
    from meerschaum.utils.dtypes import are_dtypes_equal
    if df is None:
        return []

    is_dask = 'dask' in df.__module__
    if is_dask:
        df = get_first_valid_dask_partition(df)

    known_date_cols = [
        col
        for col, typ in df.dtypes.items()
        if are_dtypes_equal(typ, 'date')
    ]

    if len(df) == 0:
        return known_date_cols

    cols_indices = {
        col: df[col].first_valid_index()
        for col in df.columns
        if col not in known_date_cols
    }
    object_date_cols = [
        col
        for col, ix in cols_indices.items()
        if (
            ix is not None
            and isinstance(df.loc[ix][col], date)
        )
    ]

    all_date_cols = set(known_date_cols + object_date_cols)

    return [
        col
        for col in df.columns
        if col in all_date_cols
    ]


def get_bytes_cols(df: 'pd.DataFrame') -> List[str]:
    """
    Get the columns which contain bytes strings from a Pandas DataFrame.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame which may contain bytes strings.

    Returns
    -------
    A list of columns to treat as bytes.
    """
    _rust = _core.get_bytes_cols
    return _rust(df)


def get_geometry_cols(
    df: 'pd.DataFrame',
    with_types_srids: bool = False,
) -> Union[List[str], Dict[str, Any]]:
    """
    Get the columns which contain shapely objects from a Pandas DataFrame.

    Parameters
    ----------
    df: pd.DataFrame
        The DataFrame which may contain bytes strings.

    with_types_srids: bool, default False
        If `True`, return a dictionary mapping columns to geometry types and SRIDs.

    Returns
    -------
    A list of columns to treat as `geometry`.
    If `with_types_srids`, return a dictionary mapping columns to tuples in the form (type, SRID).
    """
    _rust = _core.get_geometry_cols
    return _rust(df, with_types_srids=with_types_srids)


def get_geometry_cols_types(df: 'pd.DataFrame') -> Dict[str, str]:
    """
    Return a dtypes dictionary mapping columns to specific geometry types (type, srid).
    """
    geometry_cols_types_srids = get_geometry_cols(df, with_types_srids=True)
    new_cols_types = {}
    for col, (geometry_type, srid) in geometry_cols_types_srids.items():
        new_dtype = "geometry"
        modifier = ""
        if not srid and geometry_type.lower() == 'geometry':
            new_cols_types[col] = new_dtype
            continue

        modifier = "["
        if geometry_type.lower() != 'geometry':
            modifier += f"{geometry_type}"

        if srid:
            if modifier != '[':
                modifier += ", "
            modifier += f"{srid}"
        modifier += "]"
        new_cols_types[col] = f"{new_dtype}{modifier}"
    return new_cols_types


def get_special_cols(df: 'pd.DataFrame') -> Dict[str, str]:
    """
    Return a dtypes dictionary mapping special columns to their dtypes.
    """
    return {
        **{col: 'json' for col in get_json_cols(df)},
        **{col: 'uuid' for col in get_uuid_cols(df)},
        **{col: 'bytes' for col in get_bytes_cols(df)},
        **{col: 'bool' for col in get_bool_cols(df)},
        **{col: 'numeric' for col in get_numeric_cols(df)},
        **{col: 'date' for col in get_date_cols(df)},
        **get_datetime_cols_types(df),
        **get_geometry_cols_types(df),
    }
