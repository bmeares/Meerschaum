#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8
"""
This module contains SQLConnector functions for executing SQL queries.
"""

from __future__ import annotations

import contextlib

import meerschaum as mrsm
from meerschaum.utils.typing import (
    Union, List, Dict, SuccessTuple, Optional, Any, Iterable, Callable,
    Tuple, Hashable,
)

from meerschaum.utils.debug import dprint
from meerschaum.utils.warnings import warn
from meerschaum.connectors.sql._create_engine import import_sqlalchemy, import_pandas_for_sql

### database flavors that can use bulk insert
_bulk_flavors = {
    'postgresql',
    'postgis',
    'timescaledb',
    'timescaledb-ha',
    'citus',
    'mssql',
}
### flavors that do not support chunks
_disallow_chunks_flavors = ['duckdb']
_max_chunks_flavors = {'sqlite': 1000, 'geopackage': 1000}
SKIP_READ_TRANSACTION_FLAVORS: list[str] = ['mssql']

### How a read on a protected connector (without the allowance) keeps the database from changing:
### a read-only transaction, or SQLite's `query_only` (its Python driver runs DDL outside
### transactions). Every flavor also rolls the read's transaction back. (Oracle's read-only
### transactions cannot read a table altered in the last few seconds, ORA-01466: the rollback
### and the statement check keep its reads from writing.)
_SET_READ_ONLY_FLAVORS = {
    'postgresql', 'postgis', 'timescaledb', 'timescaledb-ha', 'citus', 'cockroachdb',
}
_START_READ_ONLY_FLAVORS = {'mysql', 'mariadb'}
_QUERY_ONLY_FLAVORS = {'sqlite', 'geopackage'}


def _read_guard(self, query: Any) -> Tuple[bool, Optional[str]]:
    """
    How a read of the caller's `query` runs on this connector.

    Returns `(False, None)` normally. On a protected connector without the allowance
    (`--allow-protected`, `MRSM_ALLOW_PROTECTED=1`, `allow_protected()`), returns `(True, None)`
    when `query` is one read statement (it then runs read-only, see `_read_only_connection()`),
    else `(True, refusal)`.
    """
    from meerschaum.connectors import protected_refusal
    refusal = protected_refusal(self, 'execute SQL')
    if refusal is None:
        return False, None
    from meerschaum import _core
    if _core.sql_is_read_statement(str(query), self.flavor):
        return True, None
    return True, refusal


@contextlib.contextmanager
def _read_only_connection(self):
    """
    Yield a new connection for one read on a protected connector: its transaction is read-only
    on PostgreSQL and MySQL / MariaDB, SQLite refuses writes (`PRAGMA query_only`), and the
    transaction is rolled back at the end.
    """
    connection = self.engine.connect()
    query_only = self.flavor in _QUERY_ONLY_FLAVORS
    try:
        statement = (
            'PRAGMA query_only = ON'
            if query_only
            else (
                'START TRANSACTION READ ONLY'
                if self.flavor in _START_READ_ONLY_FLAVORS
                else (
                    'SET TRANSACTION READ ONLY'
                    if self.flavor in _SET_READ_ONLY_FLAVORS
                    else None
                )
            )
        )
        if statement is not None:
            try:
                connection.exec_driver_sql(statement)
            except Exception:
                ### The rollback at the end still undoes the read's writes.
                connection.rollback()
                if query_only:
                    raise
        yield connection
    finally:
        try:
            connection.rollback()
        except Exception:
            pass
        if query_only:
            try:
                connection.exec_driver_sql('PRAGMA query_only = OFF')
                connection.rollback()
            except Exception:
                ### Never return a read-only connection to the pool.
                connection.invalidate()
        connection.close()


class _HeldIterator:
    """
    Iterate over a read's chunks, then close the read-only connection they come from (also
    when the iterator is dropped before its end, so a SQLite connection never goes back to the
    pool with `query_only` on).
    """

    def __init__(self, iterator: Iterable[Any], stack: contextlib.ExitStack):
        self._iterator = iter(iterator)
        self._stack = stack

    def __iter__(self) -> '_HeldIterator':
        return self

    def __next__(self) -> Any:
        try:
            return next(self._iterator)
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        """Close the connection the chunks come from."""
        self._stack.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


def read(
    self,
    query_or_table: Union[str, sqlalchemy.Query],
    params: Union[Dict[str, Any], List[str], None] = None,
    dtype: Optional[Dict[str, Any]] = None,
    coerce_float: bool = True,
    chunksize: Optional[int] = -1,
    workers: Optional[int] = None,
    chunk_hook: Optional[Callable[[pandas.DataFrame], Any]] = None,
    as_hook_results: bool = False,
    chunks: Optional[int] = None,
    schema: Optional[str] = None,
    as_chunks: bool = False,
    as_iterator: bool = False,
    as_dask: bool = False,
    index_col: Optional[str] = None,
    silent: bool = False,
    debug: bool = False,
    as_polars: Optional[bool] = None,
    as_pandas: Optional[bool] = None,
    **kw: Any
) -> Union[
    pandas.DataFrame,
    dask.DataFrame,
    List[pandas.DataFrame],
    List[Any],
    None,
]:
    """
    Read a SQL query or table into a DataFrame (Polars or pandas, see `as_polars`).

    The query runs on the connector's Rust connection pool (the one `Pipe` methods use) for every
    flavor in `meerschaum.connectors.sql._native.NATIVE_SQL_FLAVORS`, so no SQLAlchemy is needed;
    the frame is the one Meerschaum 4 built with `pd.read_sql_query()` (same columns, dtypes and
    values) when the result is pandas.

    Parameters
    ----------
    query_or_table: Union[str, sqlalchemy.Query]
        The SQL query (text, or a SQLAlchemy construct such as `text()` or `select()`) or the name
        of the table from which to select.

    params: Union[Dict[str, Any], List[Any], None], default None
        The query's parameters: a dictionary for `:name` placeholders (SQLAlchemy's style, also
        `%(name)s`), or a list / tuple of values for `?` (or `%s`) placeholders, in order.

    dtype: Optional[Dict[str, Any]], default None
        A dictionary of pandas data types to cast columns to (`DataFrame.astype()`).
        For Polars results, declared `json` and `geometry` columns.

    chunksize: Optional[int], default -1
        How many chunks to read at a time. `None` will read everything in one large chunk.
        Defaults to system configuration.

        **NOTE:** DuckDB does not allow for chunking.

    workers: Optional[int], default None
        How many threads to use when consuming the generator.
        Only applies if `chunk_hook` is provided.

    chunk_hook: Optional[Callable[[pandas.DataFrame], Any]], default None
        Hook function to execute once per chunk, e.g. writing and reading chunks intermittently.
        See `--sync-chunks` for an example.
        **NOTE:** `as_iterator` MUST be False (default).

    as_hook_results: bool, default False
        If `True`, return a `List` of the outputs of the hook function.
        Only applicable if `chunk_hook` is not None.

        **NOTE:** `as_iterator` MUST be `False` (default).

    chunks: Optional[int], default None
        Limit the number of chunks to read into memory, i.e. how many chunks to retrieve and
        return into a single dataframe.
        For example, to limit the returned dataframe to 100,000 rows,
        you could specify a `chunksize` of `1000` and `chunks` of `100`.

    schema: Optional[str], default None
        If just a table name is provided, optionally specify the table schema.
        Defaults to `SQLConnector.schema`.

    as_chunks: bool, default False
        If `True`, return a list of DataFrames.
        Otherwise return a single DataFrame.

    as_iterator: bool, default False
        If `True`, return the pandas DataFrame iterator.
        `chunksize` must not be `None` (falls back to 1000 if so),
        and hooks are not called in this case.

    index_col: Optional[str], default None
        Make this column the index of a pandas result (with Dask, the index column).

    silent: bool, default False
        If `True`, return `None` instead of raising when the query fails, without a warning
        (Meerschaum 4's behavior). By default, database errors raise.

    as_polars: Optional[bool], default None
        `True` returns Polars frames, `False` pandas; `None` follows the `dataframe` setting
        (`meerschaum.utils.dataframe.get_dataframe_library()`).

    as_pandas: Optional[bool], default None
        `True` returns pandas frames, `False` Polars; `None` follows the setting.

    Returns
    -------
    A DataFrame (default case), or an iterator, or a list of dataframes / iterators.
    Raises the database error if the query fails (`None` with `silent=True`): a PEP 249 exception
    (`meerschaum.connectors.sql.OperationalError`, `ProgrammingError`, `IntegrityError`, ...;
    also an instance of SQLAlchemy's class of the same name when SQLAlchemy is imported).
    On a protected connector (`protected: true`) without the allowance (`--allow-protected`,
    `MRSM_ALLOW_PROTECTED=1`, `meerschaum.connectors.allow_protected()`), the query must be one
    read statement (else `PermissionError`), and it runs in a transaction that is rolled back
    (read-only on PostgreSQL and MySQL / MariaDB).

    """
    from meerschaum.connectors.sql import _native
    if _native.uses_native(self):
        from meerschaum.utils.packages import pandas_name
        if 'dask' not in pandas_name():
            return _native.read(
                self,
                query_or_table,
                params=params,
                dtype=dtype,
                coerce_float=coerce_float,
                chunksize=chunksize,
                workers=workers,
                chunk_hook=chunk_hook,
                as_hook_results=as_hook_results,
                chunks=chunks,
                schema=schema,
                as_chunks=as_chunks,
                as_iterator=as_iterator,
                index_col=index_col,
                silent=silent,
                debug=debug,
                as_polars=as_polars,
                as_pandas=as_pandas,
                **kw
            )
        _native.fallback(self, 'read', 'the configured pandas implementation is Dask', debug)
    result = _sqlalchemy_read(
        self,
        query_or_table,
        params=params,
        dtype=dtype,
        coerce_float=coerce_float,
        chunksize=chunksize,
        workers=workers,
        chunk_hook=chunk_hook,
        as_hook_results=as_hook_results,
        chunks=chunks,
        schema=schema,
        as_chunks=as_chunks,
        as_iterator=as_iterator,
        as_dask=as_dask,
        index_col=index_col,
        silent=silent,
        debug=debug,
        **kw
    )
    return _as_library(result, as_polars, as_pandas)


def _as_library(result: Any, as_polars: Optional[bool], as_pandas: Optional[bool]) -> Any:
    """
    The SQLAlchemy path's pandas result in the library the call asked for (frames, lists of
    frames and iterators of frames; anything else unchanged).
    """
    if result is None or (as_polars is None and as_pandas is None and _default_is_pandas()):
        return result
    from meerschaum.utils.dataframe import frame_from_arrow, frame_library_of

    def convert(item):
        if frame_library_of(item) is None:
            return item
        return frame_from_arrow(item, as_polars=as_polars, as_pandas=as_pandas)

    if isinstance(result, list):
        return [convert(item) for item in result]
    if hasattr(result, '__next__'):
        return (convert(item) for item in result)
    return convert(result)


def _default_is_pandas() -> bool:
    try:
        from meerschaum.utils.dataframe import get_dataframe_library
    except ImportError:
        return True
    return get_dataframe_library() == 'pandas'


def _sqlalchemy_read(
    self,
    query_or_table: Union[str, sqlalchemy.Query],
    params: Union[Dict[str, Any], List[str], None] = None,
    dtype: Optional[Dict[str, Any]] = None,
    coerce_float: bool = True,
    chunksize: Optional[int] = -1,
    workers: Optional[int] = None,
    chunk_hook: Optional[Callable[[pandas.DataFrame], Any]] = None,
    as_hook_results: bool = False,
    chunks: Optional[int] = None,
    schema: Optional[str] = None,
    as_chunks: bool = False,
    as_iterator: bool = False,
    as_dask: bool = False,
    index_col: Optional[str] = None,
    silent: bool = False,
    debug: bool = False,
    **kw: Any
) -> Any:
    """
    `read()` through SQLAlchemy and `pd.read_sql_query()` (Meerschaum 4's implementation): for
    flavors outside `NATIVE_SQL_FLAVORS`, connectors with `native_sql: false` and Dask.
    """
    if chunks is not None and chunks <= 0:
        return []

    from meerschaum.utils.sql import sql_item_name, truncate_item_name
    from meerschaum.utils.dtypes import are_dtypes_equal, coerce_timezone
    from meerschaum.utils.dtypes.sql import TIMEZONE_NAIVE_FLAVORS
    from meerschaum.utils.packages import attempt_import, import_pandas
    from meerschaum.utils.pool import get_pool
    from meerschaum.utils.dataframe import chunksize_to_npartitions, get_numeric_cols
    from meerschaum.utils.misc import filter_arguments
    import warnings
    import traceback
    from decimal import Decimal

    sqlalchemy = import_sqlalchemy()
    pd = import_pandas_for_sql()
    is_dask = 'dask' in pd.__name__
    dd = pd if is_dask else None
    pandas = attempt_import('pandas')
    npartitions = chunksize_to_npartitions(chunksize)
    if is_dask:
        chunksize = None

    schema = schema or self.schema
    utc_dt_cols = [
        col
        for col, typ in dtype.items()
        if are_dtypes_equal(typ, 'datetime') and 'utc' in typ.lower()
    ] if dtype else []

    if dtype and utc_dt_cols and self.flavor in TIMEZONE_NAIVE_FLAVORS:
        dtype = dtype.copy()
        for col in utc_dt_cols:
            dtype[col] = 'datetime64[us]'

    pool = get_pool(workers=workers)
    default_chunksize = self._sys_config.get('chunksize', None)
    chunksize = chunksize if chunksize != -1 else default_chunksize
    if chunksize is None and as_iterator:
        if not silent and self.flavor not in _disallow_chunks_flavors:
            warn(
                "An iterator may only be generated if chunksize is not None.\n"
                + "Falling back to a chunksize of 1000.", stacklevel=3,
            )
        chunksize = 1000
    if chunksize is not None and self.flavor in _max_chunks_flavors:
        if chunksize > _max_chunks_flavors[self.flavor]:
            if chunksize != default_chunksize:
                warn(
                    f"The specified chunksize of {chunksize} exceeds the maximum of "
                    + f"{_max_chunks_flavors[self.flavor]} for flavor '{self.flavor}'.\n"
                    + f"    Falling back to a chunksize of {_max_chunks_flavors[self.flavor]}.",
                    stacklevel=3,
                )
            chunksize = _max_chunks_flavors[self.flavor]

    if chunksize is not None and self.flavor in _disallow_chunks_flavors:
        chunksize = None

    if debug:
        import time
        start = time.perf_counter()
        dprint(f"[{self}]\n{query_or_table}")
        dprint(f"[{self}] Fetching with chunksize: {chunksize}")

    ### This might be sqlalchemy object or the string of a table name.
    ### We check for spaces and quotes to see if it might be a weird table.
    if (
        ' ' not in str(query_or_table)
        or (
            ' ' in str(query_or_table)
            and str(query_or_table).startswith('"')
            and str(query_or_table).endswith('"')
        )
    ):
        truncated_table_name = truncate_item_name(str(query_or_table), self.flavor)
        if truncated_table_name != str(query_or_table) and not silent:
            if self.flavor not in ('oracle', 'mysql', 'mariadb'):
                warn(
                    f"Table '{query_or_table}' is too long for '{self.flavor}',"
                    + f" will instead read the table '{truncated_table_name}'."
                )

        query_or_table = sql_item_name(str(query_or_table), self.flavor, schema)
        if debug:
            dprint(f"[{self}] Reading from table {query_or_table}")
        formatted_query = sqlalchemy.text("SELECT * FROM " + str(query_or_table))
        str_query = f"SELECT * FROM {query_or_table}"
    else:
        str_query = query_or_table

    formatted_query = (
        sqlalchemy.text(str_query)
        if not is_dask and isinstance(str_query, str)
        else format_sql_query_for_dask(str_query)
    )

    ### A protected connector (without `--allow-protected`) reads one read statement, read-only.
    read_only, refusal = _read_guard(self, str_query)
    if refusal is not None:
        if silent:
            return None
        raise PermissionError(refusal)

    def _get_chunk_args_kwargs(_chunk):
        return filter_arguments(
            chunk_hook,
            _chunk,
            workers=workers,
            chunksize=chunksize,
            debug=debug,
            **kw
        )

    chunk_list = []
    chunk_hook_results = []
    def _process_chunk(_chunk, _retry_on_failure: bool = True):
        if self.flavor in TIMEZONE_NAIVE_FLAVORS:
            for col in utc_dt_cols:
                _chunk[col] = coerce_timezone(_chunk[col], strip_utc=False)
        if not as_hook_results:
            chunk_list.append(_chunk)

        if chunk_hook is None:
            return None

        chunk_args, chunk_kwargs = _get_chunk_args_kwargs(_chunk)

        result = None
        try:
            result = chunk_hook(*chunk_args, **chunk_kwargs)
        except Exception:
            result = False, traceback.format_exc()
            from meerschaum.utils.formatting import print_exception
            if not silent:
                print_exception()

        ### If the chunk fails to process, try it again one more time.
        if isinstance(result, tuple) and result[0] is False:
            if _retry_on_failure:
                return _process_chunk(_chunk, _retry_on_failure=False)

        return result

    try:
        stream_results = not as_iterator and chunk_hook is not None and chunksize is not None
        with warnings.catch_warnings():
            warnings.filterwarnings('ignore', 'case sensitivity issues')

            read_sql_query_kwargs = {
                'params': params,
                'dtype': dtype,
                'coerce_float': coerce_float,
                'index_col': index_col,
            }
            if is_dask:
                if index_col is None:
                    dd = None
                    pd = attempt_import('pandas')
                    read_sql_query_kwargs.update({
                        'chunksize': chunksize,
                    })
            else:
                read_sql_query_kwargs.update({
                    'chunksize': chunksize,
                })

            if is_dask and dd is not None:
                ddf = dd.read_sql_query(
                    formatted_query,
                    self.URI,
                    **read_sql_query_kwargs
                )
            else:

                def get_chunk_generator(connectable):
                    chunk_generator = pd.read_sql_query(
                        formatted_query,
                        connectable, # NOTE: test this against `self.engine`.
                        **read_sql_query_kwargs
                    )

                    to_return = (
                        iter((chunk_generator,))
                        if chunksize is None and as_iterator
                        else (
                            chunk_generator
                            if as_iterator
                            else (
                                list(pool.imap(_process_chunk, chunk_generator))
                                if as_hook_results and chunksize is not None
                                else None
                            )
                        )
                    )
                    return chunk_generator, to_return

                if read_only:
                    ### The read-only connection stays open while the chunks are read: an
                    ### iterator holds it until it ends, other reads take their chunks here.
                    stack = contextlib.ExitStack()
                    held = False
                    try:
                        connection = stack.enter_context(_read_only_connection(self))
                        connection.execution_options(stream_results=stream_results)
                        chunk_generator, to_return = get_chunk_generator(connection)
                        if to_return is not None and as_iterator:
                            held = True
                            return _HeldIterator(to_return, stack)
                        if to_return is None and chunksize is not None:
                            import itertools
                            chunk_generator = list(itertools.islice(chunk_generator, chunks))
                    finally:
                        if not held:
                            stack.close()
                elif self.flavor in SKIP_READ_TRANSACTION_FLAVORS:
                    chunk_generator, to_return = get_chunk_generator(self.engine)
                else:
                    with self.engine.begin() as transaction:
                        with transaction.execution_options(
                            stream_results=stream_results,
                        ) as connection:
                            chunk_generator, to_return = get_chunk_generator(connection)

                if to_return is not None:
                    return to_return

    except Exception:
        if debug:
            dprint(f"[{self}] Failed to execute query:\n\n{query_or_table}\n\n")
        ### Database errors raise; `silent=True` returns `None` without a warning (v4's result).
        if silent:
            return None
        raise

    if is_dask and dd is not None:
        ddf = ddf.reset_index()
        return ddf

    chunk_list = []
    read_chunks = 0
    chunk_hook_results = []
    if chunksize is None:
        chunk_list.append(chunk_generator)
    elif as_iterator:
        return chunk_generator
    else:
        try:
            for chunk in chunk_generator:
                if chunk_hook is not None:
                    chunk_args, chunk_kwargs = _get_chunk_args_kwargs(chunk)
                    chunk_hook_results.append(chunk_hook(*chunk_args, **chunk_kwargs))
                chunk_list.append(chunk)
                read_chunks += 1
                if chunks is not None and read_chunks >= chunks:
                    break
        except Exception:
            if not silent:
                raise

    ### If no chunks returned, read without chunks
    ### to get columns
    if len(chunk_list) == 0:
        with warnings.catch_warnings():
            warnings.filterwarnings('ignore', 'case sensitivity issues')
            _ = read_sql_query_kwargs.pop('chunksize', None)
            with (
                _read_only_connection(self) if read_only else self.engine.begin()
            ) as connection:
                chunk_list.append(
                    pd.read_sql_query(
                        formatted_query,
                        connection,
                        **read_sql_query_kwargs
                    )
                )

    ### call the hook on any missed chunks.
    if chunk_hook is not None and len(chunk_list) > len(chunk_hook_results):
        for c in chunk_list[len(chunk_hook_results):]:
            chunk_args, chunk_kwargs = _get_chunk_args_kwargs(c)
            chunk_hook_results.append(chunk_hook(*chunk_args, **chunk_kwargs))

    ### chunksize is not None so must iterate
    if debug:
        end = time.perf_counter()
        dprint(f"Fetched {len(chunk_list)} chunks in {round(end - start, 2)} seconds.")

    if as_hook_results:
        return chunk_hook_results
    
    ### Skip `pd.concat()` if `as_chunks` is specified.
    if as_chunks:
        for c in chunk_list:
            c.reset_index(drop=True, inplace=True)
            for col in get_numeric_cols(c):
                c[col] = c[col].apply(lambda x: x.canonical() if isinstance(x, Decimal) else x)
        return chunk_list

    df = pd.concat(chunk_list).reset_index(drop=True)
    ### NOTE: The calls to `canonical()` are to drop leading and trailing zeroes.
    for col in get_numeric_cols(df):
        df[col] = df[col].apply(lambda x: x.canonical() if isinstance(x, Decimal) else x)

    return df


def value(
    self,
    query: str,
    *args: Any,
    use_pandas: bool = False,
    **kw: Any
) -> Any:
    """
    Execute the provided query and return the first value.

    Parameters
    ----------
    query: str
        The SQL query to execute.
        
    *args: Any
        The arguments passed to `meerschaum.connectors.sql.SQLConnector.exec`
        if `use_pandas` is `False` (default) or to `meerschaum.connectors.sql.SQLConnector.read`.
        
    use_pandas: bool, default False
        If `True`, use `meerschaum.connectors.SQLConnector.read`, otherwise use
        `meerschaum.connectors.sql.SQLConnector.exec` (default).
        **NOTE:** This is always `True` for DuckDB.

    **kw: Any
        See `args`. `silent=True` returns `None` instead of raising when the query fails.

    Returns
    -------
    Any value returned from the query (`None` when it returns no rows), as the flavor's Python
    driver returns it (`int`, `float`, `Decimal`, `str`, `datetime`, ...; a NumPy scalar on DuckDB,
    as in Meerschaum 4, which read it through pandas).
    Raises the database error if the query fails (`None` with `silent=True`).
    On a protected connector without the allowance, the query must be one read statement
    (else `PermissionError`), and it runs read-only, as in `read()`.

    """
    from meerschaum.connectors.sql import _native
    if _native.uses_native(self):
        return _native.value(self, query, *args, use_pandas=use_pandas, **kw)
    ### A missing `sql` extra is an `ImportError`, not a swallowed failure.
    import_sqlalchemy()
    silent = kw.get('silent', False)
    if self.flavor == 'duckdb':
        use_pandas = True
    if use_pandas:
        import_pandas_for_sql()
        df = self.read(query, *args, **kw)
        if df is None:
            return None
        try:
            return df.iloc[0, 0]
        except IndexError:
            return None

    _close = kw.pop('close', True)
    _commit = kw.pop('commit', (self.flavor != 'mssql'))

    ### A protected connector (without `--allow-protected`) reads one read statement, read-only.
    read_only, refusal = _read_guard(self, query)
    if refusal is not None:
        if silent:
            return None
        raise PermissionError(refusal)
    if read_only:
        try:
            with _read_only_connection(self) as connection:
                result = self.exec(
                    query,
                    *args,
                    close=False,
                    commit=False,
                    _connection=connection,
                    _skip_protected=True,
                    **kw
                )
                first = result.first() if result is not None else None
                return first[0] if first is not None else None
        except Exception:
            if not silent:
                raise
            return None

    ### Database errors raise; `silent=True` returns `None` without a warning (v4's result).
    result, connection = self.exec(
        query,
        *args,
        with_connection=True,
        close=False,
        commit=_commit,
        _skip_protected=True,
        **kw
    )
    try:
        first = result.first() if result is not None else None
        _val = first[0] if first is not None else None
    except Exception:
        if not silent:
            raise
        _val = None
    finally:
        if _close and connection is not None:
            try:
                connection.close()
            except Exception as e:
                warn("Failed to close connection with exception:\n" + str(e))
    return _val


def execute(
    self,
    *args : Any,
    **kw : Any
) -> Optional[sqlalchemy.engine.result.resultProxy]:
    """
    An alias for `meerschaum.connectors.sql.SQLConnector.exec`.
    """
    return self.exec(*args, **kw)


def exec(
    self,
    query: str,
    *args: Any,
    silent: bool = False,
    debug: bool = False,
    commit: Optional[bool] = None,
    close: Optional[bool] = None,
    with_connection: bool = False,
    _connection=None,
    _transaction=None,
    **kw: Any
) -> Union[
        sqlalchemy.engine.result.resultProxy,
        sqlalchemy.engine.cursor.LegacyCursorResult,
        Tuple[sqlalchemy.engine.result.resultProxy, sqlalchemy.engine.base.Connection],
        Tuple[sqlalchemy.engine.cursor.LegacyCursorResult, sqlalchemy.engine.base.Connection],
        None
]:
    """
    Execute SQL code and return the result, e.g. when calling stored procedures.

    The statement runs on the connector's Rust connection pool for every flavor in
    `meerschaum.connectors.sql._native.NATIVE_SQL_FLAVORS` (no SQLAlchemy needed), and the result
    has the parts of SQLAlchemy's `CursorResult` that code written for Meerschaum 4 uses
    (`fetchall()`, `first()`, `scalar()`, `mappings()`, `keys()`, `rowcount`, iteration, ...).
    `with_connection=True` (which returns a SQLAlchemy connection) uses SQLAlchemy.

    If inserting data, please use bind variables to avoid SQL injection!

    Parameters
    ----------
    query: Union[str, List[str], Tuple[str]]
        The query to execute (text, or a SQLAlchemy construct).
        If `query` is a list or tuple, call `self.exec_queries()` instead.

    args: Any
        The statement's parameters: a dictionary for `:name` placeholders, a list / tuple of
        values for `?` (or `%s`) placeholders, or a list of dictionaries to run the statement
        once per dictionary (`executemany`). `parameters=` is accepted too.

    silent: bool, default False
        If `True`, return `None` instead of raising when the query fails, without a warning
        (Meerschaum 4's behavior). By default, database errors raise.

    commit: Optional[bool], default None
        If `True`, commit the changes after execution.
        Causes issues with flavors like `'mssql'`.
        This does not apply if `query` is a list of strings.

    close: Optional[bool], default None
        If `True`, close the connection after execution.
        Causes issues with flavors like `'mssql'`.
        This does not apply if `query` is a list of strings.

    with_connection: bool, default False
        If `True`, return a tuple including the connection object.
        This does not apply if `query` is a list of strings.

    Returns
    -------
    The `sqlalchemy` result object, or a tuple with the connection if `with_connection` is provided.
    Raises the database error if the query fails (`None` with `silent=True`), and
    `PermissionError` on a protected connector unless writes are allowed
    (`--allow-protected`, `MRSM_ALLOW_PROTECTED=1`, `meerschaum.connectors.allow_protected()`).

    """
    if isinstance(query, (list, tuple)):
        return self.exec_queries(
            list(query),
            *args,
            silent=silent,
            debug=debug,
            **kw
        )

    ### A protected connector refuses raw SQL unless writes are allowed
    ### (`--allow-protected`, `MRSM_ALLOW_PROTECTED=1`, `allow_protected()`).
    if not kw.pop('_skip_protected', False):
        from meerschaum.connectors import protected_refusal
        refusal = protected_refusal(self, 'execute SQL')
        if refusal is not None:
            if silent:
                return (None, None) if with_connection else None
            raise PermissionError(refusal)

    from meerschaum.connectors.sql import _native
    if _native.uses_native(self):
        reason = (
            '`with_connection=True` returns a SQLAlchemy connection'
            if with_connection
            else (
                'it was given a SQLAlchemy connection or transaction'
                if (_connection is not None or _transaction is not None)
                else None
            )
        )
        if reason is None:
            return _native.exec(
                self, query, *args,
                silent=silent, debug=debug, commit=commit, close=close, **kw
            )
        _native.fallback(self, 'exec', reason, debug)

    from meerschaum.utils.packages import attempt_import
    sqlalchemy = import_sqlalchemy()
    if debug:
        dprint(f"[{self}] Executing query:\n{query}")

    _close = close if close is not None else (self.flavor != 'mssql')
    _commit = commit if commit is not None else (
        (self.flavor != 'mssql' or 'select' not in str(query).lower())
    )

    ### Select and Insert objects need to be compiled (SQLAlchemy 2.0.0+).
    if not hasattr(query, 'compile'):
        query = sqlalchemy.text(query)

    connection = _connection if _connection is not None else self.get_connection()

    try:
        transaction = (
            _transaction
            if _transaction is not None else (
                connection.begin()
                if _commit
                else None
            )
        )
    except sqlalchemy.exc.InvalidRequestError as e:
        if _connection is not None or _transaction is not None:
            raise e
        connection = self.get_connection(rebuild=True)
        transaction = connection.begin()

    if transaction is not None and not transaction.is_active and _transaction is not None:
        connection = self.get_connection(rebuild=True)
        transaction = connection.begin() if _commit else None

    result = None
    try:
        result = connection.execute(query, *args, **kw)
        if _commit:
            transaction.commit()
    except Exception as e:
        if debug:
            dprint(f"[{self}] Failed to execute query:\n\n{query}\n\n{e}")
        result = None
        if _commit:
            if debug:
                dprint(f"[{self}] Rolling back failed transaction...")
            transaction.rollback()
            connection = self.get_connection(rebuild=True)
        ### Database errors raise; `silent=True` returns `None` without a warning (v4's result).
        if not silent:
            if _connection is None and not _close:
                try:
                    connection.close()
                except Exception:
                    pass
            raise
    finally:
        if _close:
            connection.close()

    if debug:
        dprint(f"[{self}] Done executing.")

    if with_connection:
        return result, connection

    return result


def exec_queries(
    self,
    queries: List[
        Union[
            str,
            Tuple[str, Callable[['sqlalchemy.orm.session.Session'], List[str]]]
        ]
    ],
    break_on_error: bool = False,
    rollback: bool = True,
    silent: bool = False,
    debug: bool = False,
) -> List[Union[sqlalchemy.engine.cursor.CursorResult, None]]:
    """
    Execute a list of queries in a single transaction.

    Parameters
    ----------
    queries: List[
        Union[
            str,
            Tuple[str, Callable[[], List[str]]]
        ]
    ]
        The queries in the transaction to be executed.
        If a query is a tuple, the second item of the tuple
        will be considered a callable hook that returns a list of queries to be executed
        before the next item in the list.

    break_on_error: bool, default False
        If `True`, stop executing when a query fails.

    rollback: bool, default True
        If `break_on_error` is `True`, rollback the transaction if a query fails.

    silent: bool, default False
        If `True`, suppress warnings.

    Returns
    -------
    A list of SQLAlchemy results.
    """
    from meerschaum.utils.warnings import warn
    from meerschaum.utils.debug import dprint
    from meerschaum.utils.packages import attempt_import
    from meerschaum.connectors import protected_refusal
    refusal = protected_refusal(self, 'execute SQL')
    if refusal is not None:
        if silent:
            return []
        raise PermissionError(refusal)
    from meerschaum.connectors.sql import _native
    if _native.uses_native(self):
        return _native.exec_queries(
            self,
            queries,
            break_on_error=break_on_error,
            rollback=rollback,
            silent=silent,
            debug=debug,
        )
    sqlalchemy, sqlalchemy_orm = import_sqlalchemy('sqlalchemy', 'sqlalchemy.orm')
    session = sqlalchemy_orm.Session(self.engine)

    result = None
    results = []
    with session.begin():
        for query in queries:
            hook = None
            result = None

            if isinstance(query, tuple):
                query, hook = query
            if isinstance(query, str):
                query = sqlalchemy.text(query)

            if debug:
                dprint(f"[{self}]\n" + str(query))

            try:
                result = session.execute(query)
                session.flush()
            except Exception as e:
                msg = (f"Encountered error while executing:\n{e}")
                if not silent:
                    warn(msg)
                elif debug:
                    dprint(f"[{self}]\n" + str(msg))
                result = None

            if debug:
                dprint(f"[{self}] Finished executing.")

            if result is None and break_on_error:
                if rollback:
                    if debug:
                        dprint(f"[{self}] Rolling back...")
                    session.rollback()
                results.append(result)
                break
            elif result is not None and hook is not None:
                hook_queries = hook(session)
                if hook_queries:
                    hook_results = self.exec_queries(
                        hook_queries,
                        break_on_error = break_on_error,
                        rollback=rollback,
                        silent=silent,
                        debug=debug,
                    )
                    result = (result, hook_results)

            results.append(result)

    return results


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
    `meerschaum.connectors.sql._native.NATIVE_SQL_FLAVORS`; a new table gets the column types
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
    from meerschaum.connectors.sql import _native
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

    from meerschaum.utils.sql import (
        sql_item_name,
        table_exists,
        json_flavors,
        truncate_item_name,
        DROP_IF_EXISTS_FLAVORS,
    )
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
    from meerschaum.utils.dtypes.sql import (
        PD_TO_SQLALCHEMY_DTYPES_FLAVORS,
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
        return _native.to_sql_polars(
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
            success, error_msg = _native.to_sql_write(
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

    from meerschaum.utils.sql import sql_item_name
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
    from meerschaum.utils.sql import sql_item_name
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


def format_sql_query_for_dask(query: str) -> 'sqlalchemy.sql.selectable.Select':
    """
    Given a `SELECT` query, return a `sqlalchemy` query for Dask to use.
    This may only work with specific database flavors like PostgreSQL.

    Parameters
    ----------
    query: str
        The `SELECT` query to be parsed.

    Returns
    -------
    A `sqlalchemy` selectable.
    """
    if 'sqlalchemy' in str(type(query)):
        return query

    if 'select ' not in query.lower():
        raise ValueError(f"Cannot convert query to SQLAlchemy:\n\n{query}")

    def _remove_leading_select(q: str) -> str:
        return q.replace("SELECT ", "", 1)

    from meerschaum.utils.packages import attempt_import
    sqlalchemy_sql = attempt_import("sqlalchemy.sql")
    select, text = sqlalchemy_sql.select, sqlalchemy_sql.text

    meta_query = f"SELECT * FROM (\n{query}\n) AS s"
    return select(text(_remove_leading_select(meta_query)))


def get_connection(self, rebuild: bool = False) -> 'sqlalchemy.engine.base.Connection':
    """
    Return the current alive connection.

    Parameters
    ----------
    rebuild: bool, default False
        If `True`, close the previous connection and open a new one.

    Returns
    -------
    A `sqlalchemy.engine.base.Connection` object.
    """
    import threading
    if '_thread_connections' not in self.__dict__:
        self.__dict__['_thread_connections'] = {}

    self._cleanup_connections()

    thread_id = threading.get_ident()

    thread_connections = self.__dict__.get('_thread_connections', {})
    connection = thread_connections.get(thread_id, None)

    if rebuild and connection is not None:
        try:
            connection.close()
        except Exception:
            pass

        _ = thread_connections.pop(thread_id, None)
        connection = None

    if connection is None or connection.closed:
        connection = self.engine.connect()
        thread_connections[thread_id] = connection

    return connection


def _cleanup_connections(self) -> None:
    """
    Remove connections for inactive threads.
    """
    import threading
    thread_connections = self.__dict__.get('_thread_connections', None)
    if not thread_connections:
        return
    thread_ids = set(thread_connections)
    active_threads = [
        thread
        for thread in threading.enumerate()
        if thread.ident in thread_ids
    ]
    active_thread_ids = {thread.ident for thread in active_threads}
    inactive_thread_ids = thread_ids - active_thread_ids
    for thread_id in inactive_thread_ids:
        connection = thread_connections.pop(thread_id, None)
        if connection is None:
            continue
        try:
            connection.close()
        except Exception:
            pass
