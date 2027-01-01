"""Infer column types and write pandas and Polars frames through the Rust connector."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

from ._native_bind import _dialect
from ._native_errors import database_error

#: pandas' `to_sql` column types (`SQLTable._sqlalchemy_type`) as each flavor's DDL writes them.
_TO_SQL_TYPES: Dict[str, Dict[str, str]] = {
    'sqlite': {
        'bigint': 'BIGINT', 'int': 'INTEGER', 'smallint': 'SMALLINT', 'float': 'FLOAT',
        'real': 'FLOAT', 'bool': 'BOOLEAN', 'datetime': 'DATETIME', 'datetimetz': 'TIMESTAMP',
        'date': 'DATE', 'time': 'TIME', 'text': 'TEXT',
    },
    'postgresql': {
        'bigint': 'BIGINT', 'int': 'INTEGER', 'smallint': 'SMALLINT', 'float': 'FLOAT(53)',
        'real': 'FLOAT(23)', 'bool': 'BOOLEAN', 'datetime': 'TIMESTAMP WITHOUT TIME ZONE',
        'datetimetz': 'TIMESTAMP WITH TIME ZONE', 'date': 'DATE',
        'time': 'TIME WITHOUT TIME ZONE', 'text': 'TEXT',
    },
    'mysql': {
        'bigint': 'BIGINT', 'int': 'INTEGER', 'smallint': 'SMALLINT', 'float': 'FLOAT(53)',
        'real': 'FLOAT(23)', 'bool': 'BOOL', 'datetime': 'DATETIME(6)', 'datetimetz': 'DATETIME(6)',
        'date': 'DATE', 'time': 'TIME(6)', 'text': 'TEXT',
    },
    'mssql': {
        'bigint': 'BIGINT', 'int': 'INTEGER', 'smallint': 'SMALLINT', 'float': 'FLOAT(53)',
        'real': 'FLOAT(24)', 'bool': 'BIT', 'datetime': 'DATETIME2(7)',
        'datetimetz': 'DATETIMEOFFSET(7)', 'date': 'DATE', 'time': 'TIME', 'text': 'NVARCHAR(MAX)',
    },
    ### v4 forced `INTEGER` for every integer column and `NVARCHAR(2000)` for text on Oracle.
    'oracle': {
        'bigint': 'INTEGER', 'int': 'INTEGER', 'smallint': 'INTEGER', 'float': 'BINARY_DOUBLE',
        'real': 'BINARY_FLOAT', 'bool': 'INTEGER', 'datetime': 'TIMESTAMP(9)',
        'datetimetz': 'TIMESTAMP(9) WITH TIME ZONE', 'date': 'DATE', 'time': 'NVARCHAR2(2000)',
        'text': 'NVARCHAR2(2000)',
    },
    'duckdb': {
        'bigint': 'BIGINT', 'int': 'INTEGER', 'smallint': 'SMALLINT', 'float': 'DOUBLE',
        'real': 'FLOAT', 'bool': 'BOOLEAN', 'datetime': 'TIMESTAMP', 'datetimetz': 'TIMESTAMPTZ',
        'date': 'DATE', 'time': 'TIME', 'text': 'TEXT',
    },
}
_TO_SQL_FAMILY = {
    'geopackage': 'sqlite', 'mariadb': 'mysql', 'postgis': 'postgresql',
    'timescaledb': 'postgresql', 'timescaledb-ha': 'postgresql', 'citus': 'postgresql',
    'cockroachdb': 'postgresql',
}


def to_sql_column_type(series: Any, flavor: str) -> str:
    """
    The database type pandas' `to_sql()` gives a column (`lib.infer_dtype(col, skipna=True)` as
    `SQLTable._sqlalchemy_type` maps it), in the flavor's DDL.
    """
    from meerschaum.utils.packages import import_pandas
    pd = import_pandas()
    types = _TO_SQL_TYPES[_TO_SQL_FAMILY.get(flavor, flavor)]
    col_type = pd.api.types.infer_dtype(series, skipna=True)
    if col_type in ('datetime64', 'datetime'):
        tz = getattr(getattr(series, 'dt', None), 'tz', None)
        return types['datetimetz'] if tz is not None else types['datetime']
    if col_type == 'timedelta64':
        return types['bigint']
    if col_type == 'floating':
        return types['real'] if str(series.dtype) == 'float32' else types['float']
    if col_type == 'integer':
        name = str(series.dtype).lower()
        if name in ('int8', 'uint8', 'int16'):
            return types['smallint']
        if name in ('uint16', 'int32'):
            return types['int']
        if name == 'uint64':
            raise ValueError("Unsigned 64 bit integer datatype is not supported")
        return types['bigint']
    if col_type == 'boolean':
        return types['bool']
    if col_type == 'date':
        return types['date']
    if col_type == 'time':
        return types['time']
    if col_type == 'complex':
        raise ValueError("Complex datatypes not supported")
    return types['text']


def _db_type_text(connector: Any, typ: Any) -> str:
    """A `dtype=` value as DDL text: SQLAlchemy types compile for the flavor; text stays."""
    if isinstance(typ, str):
        return typ
    if isinstance(typ, type):
        typ = typ()
    if hasattr(typ, 'compile'):
        return typ.compile(dialect=_dialect(connector))
    return str(typ)


def to_sql_write(
    self,
    df: Any,
    name: str,
    schema: Optional[str],
    if_exists: str,
    index: bool,
    chunksize: Optional[int],
    dtype: Optional[Dict[str, Any]] = None,
) -> Tuple[bool, str]:
    """
    Write the prepared frame of `SQLConnector.to_sql()` through the Rust connector: the table is
    created with pandas' column types (or `dtype`) as `if_exists` asks, then the rows are inserted
    in the same transaction. Returns `(success, error message)`.
    """
    if if_exists not in ('fail', 'replace', 'append'):
        raise ValueError(f"'{if_exists}' is not valid for if_exists")
    index_columns: List[str] = []
    if index:
        before = list(df.columns)
        df = df.reset_index()
        index_columns = [str(c) for c in df.columns if c not in before]
    column_types = {
        str(col): to_sql_column_type(df[col], self.flavor)
        for col in df.columns
    }
    for col, typ in (dtype or {}).items():
        if str(col) in column_types:
            column_types[str(col)] = _db_type_text(self, typ)
    rust = self._core_connector()
    ok, msg = rust.sql_to_sql(
        df,
        name,
        schema,
        if_exists,
        column_types,
        index_columns,
        chunksize,
    )
    return ok, msg


def polars_column_type(series: Any, flavor: str) -> str:
    """The `to_sql()` column type of a Polars column (the type pandas would give its values)."""
    import polars as pl
    types = _TO_SQL_TYPES[_TO_SQL_FAMILY.get(flavor, flavor)]
    dtype = series.dtype
    if dtype in (pl.Int8, pl.Int16, pl.UInt8):
        return types['smallint']
    if dtype in (pl.Int32, pl.UInt16):
        return types['int']
    if dtype in (pl.Int64, pl.UInt32, pl.Duration):
        return types['bigint']
    if dtype == pl.UInt64:
        raise ValueError("Unsigned 64 bit integer datatype is not supported")
    if dtype == pl.Float32:
        return types['real']
    if dtype == pl.Float64:
        return types['float']
    if dtype == pl.Boolean:
        return types['bool']
    if isinstance(dtype, pl.Datetime):
        return types['datetimetz'] if dtype.time_zone else types['datetime']
    if dtype == pl.Date:
        return types['date']
    if dtype == pl.Time:
        return types['time']
    return types['text']


def to_sql_polars(
    self,
    df: Any,
    name: str,
    if_exists: str = 'replace',
    chunksize: Optional[int] = -1,
    schema: Optional[str] = None,
    silent: bool = False,
    debug: bool = False,
    as_tuple: bool = False,
    as_dict: bool = False,
    dtype: Optional[Dict[str, Any]] = None,
) -> Any:
    """
    `SQLConnector.to_sql()` of a Polars frame through the Rust connector (the columns cross as
    Arrow: JSON, UUID, decimal and datetime values are encoded for the flavor in Rust).
    """
    import time
    from datetime import timedelta
    from meerschaum.utils.misc import interval_str
    from meerschaum.utils._sql_identifiers import truncate_item_name
    from meerschaum.utils.warnings import warn
    from meerschaum.connectors.sql._read_policy import _max_chunks_flavors

    default_chunksize = self._sys_config.get('chunksize', None)
    chunksize = chunksize if chunksize != -1 else default_chunksize
    if chunksize is not None and self.flavor in _max_chunks_flavors:
        chunksize = min(chunksize, _max_chunks_flavors[self.flavor])
    truncated_name = truncate_item_name(name, self.flavor)
    if name != truncated_name and self.flavor not in ('oracle', 'mysql', 'mariadb'):
        warn(
            f"Table '{name}' is too long for '{self.flavor}',"
            f" will instead create the table '{truncated_name}'."
        )
    column_types = {col: polars_column_type(df[col], self.flavor) for col in df.columns}
    for col, typ in (dtype or {}).items():
        if str(col) in column_types:
            column_types[str(col)] = _db_type_text(self, typ)
    stats = {'target': name, 'method': 'multi', 'chunksize': chunksize, 'num_rows': len(df)}
    start = time.perf_counter()
    try:
        success, msg = self._core_connector().sql_to_sql(
            df, truncated_name, schema, if_exists, column_types, [], chunksize,
        )
    except Exception as e:
        success, msg = False, str(database_error(e))
    end = time.perf_counter()
    if success:
        msg = (
            f"It took {interval_str(timedelta(seconds=(end - start)))} "
            + f"to sync {len(df):,} row"
            + ('s' if len(df) != 1 else '')
            + f" to {name}."
        )
    elif not silent:
        warn(msg)
    stats.update({'start': start, 'end': end, 'duration': end - start, 'success': success, 'msg': msg})
    if debug:
        from meerschaum.utils.debug import dprint
        dprint(msg)
    if as_tuple:
        return success, msg
    if as_dict:
        return stats
    return success
