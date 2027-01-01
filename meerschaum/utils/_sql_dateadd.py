"""Build a date arithmetic expression for each SQL flavor."""

from __future__ import annotations

from datetime import datetime, timezone

from meerschaum.utils.dtypes.sql import TIMEZONE_NAIVE_FLAVORS
from meerschaum.utils.typing import Optional, Union
from ._sql_identifiers import clean

_VALID_DATEPARTS = frozenset({'year', 'month', 'day', 'hour', 'minute', 'second'})


def dateadd_str(
    flavor: str = 'postgresql',
    datepart: str = 'day',
    number: Union[int, float] = 0,
    begin: Union[str, datetime, int] = 'now',
    db_type: Optional[str] = None,
) -> str:
    """
    Generate a `DATEADD` clause depending on database flavor.

    Parameters
    ----------
    flavor: str, default `'postgresql'`
        SQL database flavor, e.g. `'postgresql'`, `'sqlite'`.

        Currently supported flavors:

        - `'postgresql'`
        - `'postgis'`
        - `'timescaledb'`
        - `'timescaledb-ha'`
        - `'citus'`
        - `'cockroachdb'`
        - `'duckdb'`
        - `'mssql'`
        - `'mysql'`
        - `'mariadb'`
        - `'sqlite'`
        - `'geopackage'`
        - `'oracle'`

    datepart: str, default `'day'`
        Which part of the date to modify. Supported values:

        - `'year'`
        - `'month'`
        - `'day'`
        - `'hour'`
        - `'minute'`
        - `'second'`

    number: Union[int, float], default `0`
        How many units to add to the date part.

    begin: Union[str, datetime], default `'now'`
        Base datetime to which to add dateparts.

    db_type: Optional[str], default None
        If provided, cast the datetime string as the type.
        Otherwise, infer this from the input datetime value.

    Returns
    -------
    The appropriate `DATEADD` string for the corresponding database flavor.

    Examples
    --------
    >>> dateadd_str(
    ...     flavor='mssql',
    ...     begin=datetime(2022, 1, 1, 0, 0),
    ...     number=1,
    ... )
    "DATEADD(day, 1, CAST('2022-01-01 00:00:00' AS DATETIME2))"
    >>> dateadd_str(
    ...     flavor='postgresql',
    ...     begin=datetime(2022, 1, 1, 0, 0),
    ...     number=1,
    ... )
    "CAST('2022-01-01 00:00:00' AS TIMESTAMP) + INTERVAL '1 day'"

    """
    from meerschaum.utils.packages import attempt_import
    from meerschaum.utils.dtypes.sql import get_db_type_from_pd_type, get_pd_type_from_db_type
    dateutil_parser = attempt_import('dateutil.parser')
    if 'int' in str(type(begin)).lower():
        num_str = str(begin)
        if number is not None and number != 0:
            num_str += (
                f' + {number}'
                if number > 0
                else f" - {number * -1}"
            )
        return num_str
    if datepart not in _VALID_DATEPARTS:
        raise ValueError(
            f"Invalid datepart '{datepart}'. Must be one of: {sorted(_VALID_DATEPARTS)}"
        )
    if not begin:
        return ''

    _original_begin = begin
    begin_time = None
    ### Sanity check: make sure `begin` is a valid datetime before we inject anything.
    if not isinstance(begin, datetime):
        try:
            begin_time = dateutil_parser.parse(begin)
        except Exception:
            begin_time = None
    else:
        begin_time = begin

    ### Unable to parse into a datetime.
    if begin_time is None:
        ### Throw an error if banned symbols are included in the `begin` string.
        clean(str(begin))
    ### If begin is a valid datetime, wrap it in quotes.
    else:
        if isinstance(begin, datetime) and begin.tzinfo is not None:
            begin = begin.astimezone(timezone.utc)
        begin = (
            f"'{begin.replace(tzinfo=None)}'"
            if isinstance(begin, datetime) and flavor in TIMEZONE_NAIVE_FLAVORS
            else f"'{begin}'"
        )

    dt_is_utc = (
        begin_time.tzinfo is not None
        if begin_time is not None
        else ('+' in str(begin) or '-' in str(begin).split(':', maxsplit=1)[-1])
    )
    if db_type:
        db_type_is_utc = 'utc' in get_pd_type_from_db_type(db_type).lower()
        dt_is_utc = dt_is_utc or db_type_is_utc
    db_type = db_type or get_db_type_from_pd_type(
        ('datetime64[ns, UTC]' if dt_is_utc else 'datetime64[ns]'),
        flavor=flavor,
    )

    da = ""
    if flavor in (
        'postgresql',
        'postgis',
        'timescaledb',
        'timescaledb-ha',
        'cockroachdb',
        'citus',
    ):
        begin = (
            f"CAST({begin} AS {db_type})" if begin != 'now'
            else f"CAST(NOW() AT TIME ZONE 'utc' AS {db_type})"
        )
        da = begin + (f" + INTERVAL '{number} {datepart}'" if number != 0 else '')

    elif flavor == 'duckdb':
        begin = f"CAST({begin} AS {db_type})" if begin != 'now' else 'NOW()'
        da = begin + (f" + INTERVAL '{number} {datepart}'" if number != 0 else '')

    elif flavor in ('mssql',):
        if begin_time and begin_time.microsecond != 0 and not dt_is_utc:
            begin = begin[:-4] + "'"
        begin = f"CAST({begin} AS {db_type})" if begin != 'now' else 'GETUTCDATE()'
        if dt_is_utc:
            begin += " AT TIME ZONE 'UTC'"
        da = f"DATEADD({datepart}, {number}, {begin})" if number != 0 else begin

    elif flavor in ('mysql', 'mariadb'):
        begin = (
            f"CAST({begin} AS DATETIME(6))"
            if begin != 'now'
            else 'UTC_TIMESTAMP(6)'
        )
        da = (f"DATE_ADD({begin}, INTERVAL {number} {datepart})" if number != 0 else begin)

    elif flavor in ('sqlite', 'geopackage'):
        da = f"datetime({begin}, '{number} {datepart}')"

    elif flavor == 'oracle':
        if begin == 'now':
            begin = str(
                datetime.now(timezone.utc).replace(tzinfo=None).strftime(r'%Y:%m:%d %M:%S.%f')
            )
        elif begin_time:
            begin = str(begin_time.strftime(r'%Y-%m-%d %H:%M:%S.%f'))
        dt_format = 'YYYY-MM-DD HH24:MI:SS.FF'
        _begin = f"'{begin}'" if begin_time else begin
        da = (
            (f"TO_TIMESTAMP({_begin}, '{dt_format}')" if begin_time else _begin)
            + (f" + INTERVAL '{number}' {datepart}" if number != 0 else "")
        )
    return da
