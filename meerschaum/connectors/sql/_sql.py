#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8
"""
Write DataFrames to tables: `SQLConnector.to_sql()` and its SQLAlchemy insert methods.

`_read.py` and `_execute.py` hold the other raw SQL methods. Each runs through the Rust
connector (modules listed in `_native.py`) where the flavor and the call allow it.
"""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.utils.debug import dprint
from meerschaum.utils.typing import (
    Any, Dict, Hashable, Iterable, List, Optional, SuccessTuple, Union,
)
from ._create_engine import import_pandas_for_sql, import_sqlalchemy
from ._read_policy import _max_chunks_flavors

### database flavors that can use bulk insert
_bulk_flavors = {
    'postgresql',
    'postgis',
    'timescaledb',
    'timescaledb-ha',
    'citus',
    'mssql',
}


def to_sql(
    self,
    df: pandas.DataFrame,
    name: str = None,
    index: bool = False,
    if_exists: str = 'replace',
    method: str = "",
    chunksize: Optional[int] = -1,
    schema: Optional[str] = None,
    safe_copy: bool = True,
    silent: bool = False,
    debug: bool = False,
    as_tuple: bool = False,
    as_dict: bool = False,
    _connection=None,
    _transaction=None,
    **kw
) -> Union[bool, SuccessTuple]:
    """
    Upload a DataFrame's contents to the SQL server.

    The rows go through the connector's Rust connection pool (no SQLAlchemy) for every flavor in
    `meerschaum.connectors.sql._native_query.NATIVE_SQL_FLAVORS`; a new table gets the column types
    `pandas.DataFrame.to_sql()` would create (or `dtype`).

    Parameters
    ----------
    df: Union[pd.DataFrame, pl.DataFrame, pyarrow.Table]
        The DataFrame to be inserted: pandas, Polars, or Arrow data (anything with
        `__arrow_c_stream__`).

    name: str
        The name of the table to be created.

    index: bool, default False
        If True, creates the DataFrame's indices as columns.

    if_exists: str, default 'replace'
        Drop and create the table ('replace') or append if it exists
        ('append') or raise Exception ('fail').
        Options are ['replace', 'append', 'fail'].

    method: str, default ''
        None or multi. Details on pandas.to_sql.

    chunksize: Optional[int], default -1
        How many rows to insert at a time.

    schema: Optional[str], default None
        Optionally override the schema for the table.
        Defaults to `SQLConnector.schema`.

    safe_copy: bool, defaul True
        If `True`, copy the dataframe before making any changes.

    as_tuple: bool, default False
        If `True`, return a (success_bool, message) tuple instead of a `bool`.
        Defaults to `False`.

    as_dict: bool, default False
        If `True`, return a dictionary of transaction information.
        The keys are `success`, `msg`, `start`, `end`, `duration`, `num_rows`, `chunksize`,
        `method`, and `target`.

    kw: Any
        Additional arguments will be passed to the DataFrame's `to_sql` function

    Returns
    -------
    Either a `bool` or a `SuccessTuple` (depends on `as_tuple`).
    """
    import time
    import json
    from datetime import timedelta
    from meerschaum.utils.warnings import error, warn
    import warnings
    import functools
    import traceback

    if name is None:
        error(f"Name must not be `None` to insert data into {self}.")

    from meerschaum.connectors import protected_refusal
    refusal = protected_refusal(self, f"write to table '{name}'")
    if refusal is not None:
        if not silent:
            warn(refusal, stack=False)
        if as_dict:
            return {'success': False, 'msg': refusal, 'target': name}
        return (False, refusal) if as_tuple else False

    ### We're requiring `name` to be positional, and sometimes it's passed in from background jobs.
    kw.pop('name', None)

    ### Arrow data (a pyarrow table, any `__arrow_c_stream__` producer) becomes the configured
    ### library's frame first.
    module_name = str(getattr(type(df), '__module__', ''))
    if (
        df is not None
        and not module_name.startswith(('pandas', 'polars', 'geopandas', 'dask'))
        and (hasattr(df, '__arrow_c_stream__') or hasattr(df, '__arrow_c_array__'))
    ):
        from meerschaum.utils.dataframe import frame_from_arrow
        df = frame_from_arrow(df)

    ### The rows go through the Rust connector unless the call needs SQLAlchemy.
    from meerschaum.connectors.sql import _native_query as _native
    from ._native_write import to_sql_polars, to_sql_write
    is_dask = 'dask' in str(getattr(type(df), '__module__', ''))
    is_polars = str(getattr(type(df), '__module__', '')).startswith('polars')
    native = _native.uses_native(self)
    if native:
        reason = (
            'Dask frames write through `DataFrame.to_sql()`'
            if is_dask
            else (
                'a custom `method` writes through SQLAlchemy'
                if callable(method)
                else (
                    'it was given a SQLAlchemy connection or transaction'
                    if (_connection is not None or _transaction is not None)
                    else None
                )
            )
        )
        if reason is not None:
            native = False
            _native.fallback(self, 'to_sql', reason, debug)
    if is_polars and not native:
        df = df.to_pandas()
        is_polars = False

    schema = schema or self.schema

    from meerschaum.utils._sql_flavors import DROP_IF_EXISTS_FLAVORS, json_flavors
    from meerschaum.utils._sql_identifiers import sql_item_name, truncate_item_name
    from meerschaum.utils._sql_reflection import table_exists
    from meerschaum.utils.dataframe import (
        get_json_cols,
        get_numeric_cols,
        get_uuid_cols,
        get_bytes_cols,
        get_geometry_cols,
    )
    from meerschaum.utils.dtypes import (
        are_dtypes_equal,
        coerce_timezone,
        encode_bytes_for_bytea,
        serialize_bytes,
        serialize_decimal,
        serialize_geometry,
        json_serialize_value,
        get_geometry_type_srid,
    )
    from meerschaum.utils.dtypes._sqlalchemy_types import PD_TO_SQLALCHEMY_DTYPES_FLAVORS
    from meerschaum.utils.dtypes.sql import (
        TIMEZONE_NAIVE_FLAVORS,
        get_db_type_from_pd_type,
        get_pd_type_from_db_type,
        get_numeric_precision_scale,
    )
    from meerschaum.utils.misc import interval_str
    from meerschaum.connectors.sql._create_engine import flavor_configs
    from meerschaum.utils.packages import attempt_import, import_pandas
    sqlalchemy = import_sqlalchemy() if not native else None
    if native and is_polars:
        return to_sql_polars(
            self, df, name,
            if_exists=if_exists,
            chunksize=chunksize,
            schema=schema,
            silent=silent,
            debug=debug,
            as_tuple=as_tuple,
            as_dict=as_dict,
            dtype=kw.get('dtype', None),
        )
    pd = import_pandas_for_sql()

    bytes_cols = get_bytes_cols(df)
    numeric_cols = get_numeric_cols(df)
    geometry_cols = get_geometry_cols(df)
    ### NOTE: This excludes non-numeric serialized Decimals (e.g. SQLite).
    numeric_cols_dtypes = {
        col: typ
        for col, typ in kw.get('dtype', {}).items()
        if (
            col in df.columns
            and 'numeric' in str(typ).lower()
        )
    }
    numeric_cols.extend([col for col in numeric_cols_dtypes if col not in numeric_cols])
    numeric_cols_precisions_scales = {
        col: (
            (typ.precision, typ.scale)
            if hasattr(typ, 'precision')
            else get_numeric_precision_scale(self.flavor)
        )
        for col, typ in numeric_cols_dtypes.items()
    }
    geometry_cols_dtypes = {
        col: typ
        for col, typ in kw.get('dtype', {}).items()
        if (
            col in df.columns
            and ('geometry' in str(typ).lower() or 'geography' in str(typ).lower())
        )
    }
    geometry_cols.extend([col for col in geometry_cols_dtypes if col not in geometry_cols])
    geometry_cols_types_srids = {
        col: (typ.geometry_type, typ.srid)
        if hasattr(typ, 'srid')
        else get_geometry_type_srid()
        for col, typ in geometry_cols_dtypes.items()
    }

    if self.flavor in TIMEZONE_NAIVE_FLAVORS:
        for col, typ in df.dtypes.items():
            if are_dtypes_equal(str(typ), 'datetime'):
                df[col] = coerce_timezone(df[col], strip_utc=True)

    cols_pd_types = {
        col: get_pd_type_from_db_type(str(typ))
        for col, typ in kw.get('dtype', {}).items()
    }
    cols_pd_types.update({
        col: f'numeric[{precision},{scale}]'
        for col, (precision, scale) in numeric_cols_precisions_scales.items()
        if precision and scale
    })
    cols_db_types = {
        col: get_db_type_from_pd_type(typ, flavor=self.flavor)
        for col, typ in cols_pd_types.items()
    }

    enable_bulk_insert = mrsm.get_config(
        'system', 'connectors', 'sql', 'bulk_insert', self.flavor,
        warn=False,
    ) or False
    stats = {'target': name}
    ### resort to defaults if None
    copied = False
    use_bulk_insert = False
    if method == "":
        if enable_bulk_insert:
            method = (
                functools.partial(mssql_insert_json, cols_types=cols_db_types, debug=debug)
                if self.flavor == 'mssql'
                else functools.partial(psql_insert_copy, debug=debug)
            )
            use_bulk_insert = True
        else:
            ### Should resolve to 'multi' or `None`.
            method = flavor_configs.get(self.flavor, {}).get('to_sql', {}).get('method', 'multi')
    ### The Rust connector bulk-inserts itself (`COPY` / `OPENJSON`) when the flag is on.
    method_name = (
        (method.func.__name__ if isinstance(method, functools.partial) else method.__name__)
        if callable(method)
        else str(method)
    )

    if bytes_cols and (use_bulk_insert or self.flavor == 'oracle'):
        if safe_copy and not copied:
            df = df.copy()
            copied = True
        bytes_serializer = (
            functools.partial(encode_bytes_for_bytea, with_prefix=(self.flavor != 'oracle'))
            if self.flavor != 'mssql'
            else serialize_bytes
        )
        for col in bytes_cols:
            df[col] = df[col].apply(bytes_serializer)

    ### Check for numeric columns.
    for col in numeric_cols:
        precision, scale = numeric_cols_precisions_scales.get(
            col,
            get_numeric_precision_scale(self.flavor)
        )
        df[col] = df[col].apply(
            functools.partial(
                serialize_decimal,
                quantize=True,
                precision=precision,
                scale=scale,
            )
        )

    geometry_format = 'wkt' if self.flavor == 'mssql' else (
        'gpkg_wkb'
        if self.flavor == 'geopackage'
        else 'wkb_hex'
    )
    for col in geometry_cols:
        geometry_type, srid = geometry_cols_types_srids.get(col, get_geometry_type_srid())
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            df[col] = df[col].apply(
                functools.partial(
                    serialize_geometry,
                    geometry_format=geometry_format,
                )
            )

    stats['method'] = method_name

    default_chunksize = self._sys_config.get('chunksize', None)
    chunksize = chunksize if chunksize != -1 else default_chunksize
    if chunksize is not None and self.flavor in _max_chunks_flavors:
        if chunksize > _max_chunks_flavors[self.flavor]:
            if chunksize != default_chunksize:
                warn(
                    f"The specified chunksize of {chunksize} exceeds the maximum of "
                    + f"{_max_chunks_flavors[self.flavor]} for flavor '{self.flavor}'.\n"
                    + f"    Falling back to a chunksize of {_max_chunks_flavors[self.flavor]}.",
                    stacklevel = 3,
                )
            chunksize = _max_chunks_flavors[self.flavor]
    stats['chunksize'] = chunksize

    success, msg = False, "Default to_sql message"
    start = time.perf_counter()
    if debug:
        msg = f"[{self}] Inserting {len(df)} rows with chunksize: {chunksize}..."
        print(msg, end="", flush=True)
    stats['num_rows'] = len(df)

    ### Check if the name is too long.
    truncated_name = truncate_item_name(name, self.flavor)
    if name != truncated_name:
        if self.flavor not in ('oracle', 'mysql', 'mariadb'):
            warn(
                f"Table '{name}' is too long for '{self.flavor}',"
                f" will instead create the table '{truncated_name}'."
            )

    ### filter out non-pandas args
    import inspect
    to_sql_params = inspect.signature(df.to_sql).parameters
    to_sql_kw = {}
    for k, v in kw.items():
        if k in to_sql_params:
            to_sql_kw[k] = v

    to_sql_kw.update({
        'name': truncated_name,
        'schema': schema,
        'index': index,
        'if_exists': if_exists,
        'method': method,
        'chunksize': chunksize,
    })
    if not native:
        to_sql_kw[('con' if not is_dask else 'uri')] = (
            self.engine if not is_dask else self.URI
        )
    if is_dask:
        to_sql_kw.update({
            'parallel': True,
        })
    elif _connection is not None:
        to_sql_kw['con'] = _connection

    if_exists_str = "IF EXISTS" if self.flavor in DROP_IF_EXISTS_FLAVORS else ""
    if self.flavor == 'oracle' and not native:
        ### For some reason 'replace' doesn't work properly in pandas,
        ### so try dropping first.
        if if_exists == 'replace' and table_exists(name, self, schema=schema, debug=debug):
            success = self.exec(
                f"DROP TABLE {if_exists_str}" + sql_item_name(name, 'oracle', schema)
            ) is not None
            if not success:
                warn(f"Unable to drop {name}")

        ### Enforce NVARCHAR(2000) as text instead of CLOB.
        dtype = to_sql_kw.get('dtype', {})
        for col, typ in df.dtypes.items():
            if are_dtypes_equal(str(typ), 'object'):
                dtype[col] = sqlalchemy.types.NVARCHAR(2000)
            elif are_dtypes_equal(str(typ), 'int'):
                dtype[col] = sqlalchemy.types.INTEGER
        to_sql_kw['dtype'] = dtype
    elif self.flavor == 'duckdb':
        dtype = to_sql_kw.get('dtype', {})
        dt_cols = [col for col, typ in df.dtypes.items() if are_dtypes_equal(str(typ), 'datetime')]
        for col in dt_cols:
            df[col] = coerce_timezone(df[col], strip_utc=False)
    elif self.flavor == 'mssql' and not native:
        dtype = to_sql_kw.get('dtype', {})
        dt_cols = [col for col, typ in df.dtypes.items() if are_dtypes_equal(str(typ), 'datetime')]
        new_dtype = {}
        for col in dt_cols:
            if col in dtype:
                continue
            dt_typ = get_db_type_from_pd_type(str(df.dtypes[col]), self.flavor, as_sqlalchemy=True)
            if col not in dtype:
                new_dtype[col] = dt_typ

        dtype.update(new_dtype)
        to_sql_kw['dtype'] = dtype

    ### Check for JSON columns.
    if self.flavor not in json_flavors:
        json_cols = get_json_cols(df)
        for col in json_cols:
            df[col] = df[col].apply(
                (
                    lambda x: json.dumps(x, default=json_serialize_value, sort_keys=True)
                    if not isinstance(x, Hashable)
                    else x
                )
            )

    if PD_TO_SQLALCHEMY_DTYPES_FLAVORS['uuid'].get(self.flavor, None) != 'Uuid':
        uuid_cols = get_uuid_cols(df)
        for col in uuid_cols:
            df[col] = df[col].astype(str)

    if native:
        try:
            success, error_msg = to_sql_write(
                self,
                df,
                truncated_name,
                schema,
                if_exists,
                index,
                chunksize,
                dtype=kw.get('dtype', None),
            )
        except Exception:
            success, error_msg = False, traceback.format_exc()
        if not success:
            if not silent:
                warn(error_msg)
            msg = error_msg
    else:
        try:
            with warnings.catch_warnings():
                warnings.filterwarnings('ignore')
                df.to_sql(**to_sql_kw)
            success = True
        except Exception:
            if not silent:
                warn(traceback.format_exc())
            success, msg = False, traceback.format_exc()

    end = time.perf_counter()
    if success:
        num_rows = len(df)
        msg = (
            f"It took {interval_str(timedelta(seconds=(end - start)))} "
            + f"to sync {num_rows:,} row"
            + ('s' if num_rows != 1 else '')
            + f" to {name}."
        )
    stats['start'] = start
    stats['end'] = end
    stats['duration'] = end - start

    if debug:
        print(" done.", flush=True)
        dprint(msg)

    stats['success'] = success
    stats['msg'] = msg
    if as_tuple:
        return success, msg
    if as_dict:
        return stats
    return success


def psql_insert_copy(
    table: pandas.io.sql.SQLTable,
    conn: Union[sqlalchemy.engine.Engine, sqlalchemy.engine.Connection],
    keys: List[str],
    data_iter: Iterable[Any],
    debug: bool = False,
) -> None:
    """
    Execute SQL statement inserting data for PostgreSQL.

    Parameters
    ----------
    table: pandas.io.sql.SQLTable
    
    conn: Union[sqlalchemy.engine.Engine, sqlalchemy.engine.Connection]
    
    keys: List[str]
        Column names
    
    data_iter: Iterable[Any]
        Iterable that iterates the values to be inserted

    Returns
    -------
    None
    """
    import csv
    import json
    import io

    from meerschaum.utils._sql_identifiers import sql_item_name
    from meerschaum.utils.warnings import dprint
    from meerschaum.utils.dtypes import json_serialize_value, value_is_null

    ### NOTE: PostgreSQL doesn't support NUL chars in text, so they're removed from strings.
    data_iter = (
        (
            (
                (
                    json.dumps(
                        item,
                        default=json_serialize_value,
                    ).replace('\0', '').replace('\\u0000', '')
                    if isinstance(item, (dict, list))
                    else (
                        json_serialize_value(item, default_to_str=False)
                        if not isinstance(item, str)
                        else item.replace('\0', '').replace('\\u0000', '')
                    )
                )
            ) if not value_is_null(item)
            else r'\N'
            for item in row
        ) for row in data_iter
    )

    table_name = sql_item_name(table.name, 'postgresql', table.schema)
    columns = ', '.join('"' + str(k).replace('"', '""') + '"' for k in keys)
    sql = f"COPY {table_name} ({columns}) FROM STDIN WITH CSV NULL '\\N'"
    if debug:
        dprint(sql)

    dbapi_conn = conn.connection
    with dbapi_conn.cursor() as cur:
        copy_method = getattr(cur, 'copy', None)
        copy_expert_method = getattr(cur, 'copy_expert', None)
        if copy_method is not None:
            with cur.copy(sql) as copy:
                writer = csv.writer(copy)
                writer.writerows(data_iter)
        elif copy_expert_method is not None:
            buffer = io.StringIO()
            writer = csv.writer(buffer)
            writer.writerows(data_iter)
            buffer.seek(0)
            copy_expert_method(sql, buffer)
        else:
            raise SystemError(
                "Cannot obtain `copy` or `copy_expert` from the PostgreSQL driver:\n"
                f"{conn}\n{dbapi_conn}\n{cur}"
            )


def mssql_insert_json(
    table: pandas.io.sql.SQLTable,
    conn: Union[sqlalchemy.engine.Engine, sqlalchemy.engine.Connection],
    keys: List[str],
    data_iter: Iterable[Any],
    cols_types: Optional[Dict[str, str]] = None,
    debug: bool = False,
):
    """
    Execute SQL statement inserting data via OPENJSON.

    Adapted from this snippet:
    https://gist.github.com/gordthompson/1fb0f1c3f5edbf6192e596de8350f205

    Parameters
    ----------
    table: pandas.io.sql.SQLTable
    
    conn: Union[sqlalchemy.engine.Engine, sqlalchemy.engine.Connection]
    
    keys: List[str]
        Column names
    
    data_iter: Iterable[Any]
        Iterable that iterates the values to be inserted

    cols_types: Optional[Dict[str, str]], default None
        If provided, use these as the columns and types for the table.

    Returns
    -------
    None
    """
    import json
    from meerschaum.utils._sql_identifiers import sql_item_name
    from meerschaum.utils.dtypes import json_serialize_value
    from meerschaum.utils.dtypes.sql import get_pd_type_from_db_type, get_db_type_from_pd_type
    from meerschaum.utils.warnings import dprint
    table_name = sql_item_name(table.name, 'mssql', table.schema)
    if not cols_types:
        pd_types = {
            str(column.name): get_pd_type_from_db_type(str(column.type))
            for column in table.table.columns
        }
        numeric_cols_types = {
            col: table.table.columns[col].type
            for col, typ in pd_types.items()
            if typ.startswith('numeric') and col in keys
        }
        pd_types.update({
            col: f'numeric[{typ.precision},{typ.scale}]'
            for col, typ in numeric_cols_types.items()
        })
        cols_types = {
            col: get_db_type_from_pd_type(typ, 'mssql')
            for col, typ in pd_types.items()
        }
    columns = ",\n    ".join([f"[{k}]" for k in keys])
    json_data = [dict(zip(keys, row)) for row in data_iter]
    with_clause = ",\n    ".join(
        [
            f"[{col_name}] {col_type} '$.\"{col_name}\"'"
            for col_name, col_type in cols_types.items()
        ]
    )
    placeholder = "?" if conn.dialect.paramstyle == "qmark" else "%s"
    sql = (
        f"INSERT INTO {table_name} (\n    {columns}\n)\n"
        f"SELECT\n    {columns}\n"
        f"FROM OPENJSON({placeholder})\n"
        "WITH (\n"
        f"    {with_clause}\n"
        ");"
    )
    if debug:
        dprint(sql)

    serialized_data = json.dumps(json_data, default=json_serialize_value)
    conn.exec_driver_sql(sql, (serialized_data,))
