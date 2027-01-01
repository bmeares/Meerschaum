"""Dispatch frame and scalar reads and handle SQLAlchemy chunks, iterators and Dask queries."""

from __future__ import annotations

import contextlib

from meerschaum.utils.debug import dprint
from meerschaum.utils.typing import Any, Callable, Dict, List, Optional, Union
from meerschaum.utils.warnings import warn
from ._create_engine import import_pandas_for_sql, import_sqlalchemy
from ._read_policy import (
    SKIP_READ_TRANSACTION_FLAVORS, _HeldIterator, _disallow_chunks_flavors,
    _max_chunks_flavors, _read_guard, _read_only_connection,
)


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
    flavor in `meerschaum.connectors.sql._native_query.NATIVE_SQL_FLAVORS`, so no SQLAlchemy is
    needed; the frame is the one Meerschaum 4 built with `pd.read_sql_query()` (same columns, dtypes and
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
    from meerschaum.connectors.sql import _native_query as _native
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

    from meerschaum.utils._sql_identifiers import sql_item_name, truncate_item_name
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
    from meerschaum.connectors.sql import _native_query as _native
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
