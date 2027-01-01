"""Run statements, transactions and frame reads through the native SQL connection pool."""

from __future__ import annotations

import sys
from typing import Any, Dict, Iterable, List, Optional, Tuple, Union

from ._native_bind import PreparedStatement, prepare
from ._native_errors import _resource_closed, database_error
from ._native_results import (
    NativeResult, _rowcount_of_query, _rowcount_of_statement, frame_result,
)

#: The flavors whose raw SQL (`read`, `exec`, `exec_queries`, `value`, `to_sql`) runs through the
#: Rust connector. Removing a flavor sends its raw SQL back to SQLAlchemy.
NATIVE_SQL_FLAVORS = frozenset({
    'postgresql', 'postgis', 'timescaledb', 'timescaledb-ha', 'citus', 'cockroachdb',
    'mysql', 'mariadb',
    'mssql',
    'oracle',
    'sqlite', 'geopackage',
    'duckdb',
})


def uses_native(connector: Any) -> bool:
    """
    Whether this connector's raw SQL runs through the Rust connector: its flavor is in
    `NATIVE_SQL_FLAVORS` and the connector does not set `native_sql: false`.
    """
    if connector.__dict__.get('flavor', None) not in NATIVE_SQL_FLAVORS:
        return False
    value = connector.__dict__.get('native_sql', True)
    if isinstance(value, str):
        return value.strip().lower() not in ('false', '0', 'no', 'off')
    return bool(value)


def fallback(connector: Any, method: str, reason: str, debug: bool = False) -> None:
    """Note (with `debug`) that a raw SQL call uses SQLAlchemy, and why."""
    if debug:
        from meerschaum.utils.debug import dprint
        dprint(f"[{connector}] `{method}()` uses SQLAlchemy: {reason}.")


def returns_rows(sql: str, flavor: str) -> bool:
    """Whether a statement returns rows (`driver::raw::returns_rows`)."""
    from meerschaum import _core
    return _core.sql_returns_rows(sql, flavor)


def commits_when_finished(sql: str, flavor: str) -> bool:
    """Whether a write commits only once read to its end (`driver::raw::commits_when_finished`)."""
    from meerschaum import _core
    return _core.sql_commits_when_finished(sql, flavor)


class NativeSession:
    """
    The `session` an `exec_queries()` hook receives: `execute(query)` runs in the same
    transaction as the queries before it.
    """

    def __init__(self, connector: Any, tx: Any):
        self._connector = connector
        self._tx = tx

    def execute(self, query: Any, params: Any = None, **kw: Any) -> NativeResult:
        params = params if params is not None else kw.get('parameters', None)
        stmt = prepare(self._connector, query, params)
        return run_in_tx(self._connector, self._tx, stmt)

    def flush(self) -> None:
        """Nothing to flush (statements run when executed)."""


def run_in_tx(connector: Any, tx: Any, stmt: PreparedStatement) -> NativeResult:
    """Run a prepared statement inside an open `_core.SqlTx`."""
    flavor = connector.flavor
    try:
        if stmt.many:
            total = 0
            if stmt.params is None:
                for sql, values in stmt.sql:
                    total += tx.execute(sql, values)
            else:
                for values in stmt.params:
                    total += tx.execute(stmt.sql, values)
            return NativeResult(rowcount=total)
        if returns_rows(stmt.sql, flavor):
            return frame_result(tx.query(stmt.sql, stmt.params), flavor)
        affected = tx.execute(stmt.sql, stmt.params)
        return NativeResult(rowcount=_rowcount_of_statement(stmt.sql, flavor, affected))
    except Exception as e:
        raise database_error(e, stmt.original, stmt.params) from None


def run(
    connector: Any,
    stmt: PreparedStatement,
    commit: bool = True,
    read_only: bool = False,
) -> NativeResult:
    """
    Run a prepared statement on the connector's pool: a write commits (each statement on its
    own, as autocommit drivers do), `commit=False` runs it in a transaction that is rolled back,
    `read_only` in a read-only transaction that is rolled back.
    """
    rust = connector._core_connector()
    flavor = connector.flavor
    if read_only or not commit:
        tx = rust.sql_begin(read_only=read_only)
        try:
            return run_in_tx(connector, tx, stmt)
        finally:
            tx.rollback()
    try:
        if stmt.many:
            if stmt.params is None:
                tx = rust.sql_begin(write=True)
                try:
                    total = 0
                    for sql, values in stmt.sql:
                        total += tx.execute(sql, values)
                    tx.commit()
                finally:
                    tx.rollback()
                return NativeResult(rowcount=total)
            return NativeResult(rowcount=rust.sql_execute_many(stmt.sql, stmt.params))
        if returns_rows(stmt.sql, flavor):
            chunks = rust.sql_query(stmt.sql, stmt.params, sys.maxsize)
            frames = list(chunks)
            if not frames:
                return NativeResult(keys=list(chunks.columns), rows=[], rowcount=0)
            if len(frames) == 1:
                return frame_result(frames[0], flavor)
            keys = list(frames[0].columns)
            rows: List[tuple] = []
            for frame in frames:
                rows.extend(frame.rows())
            return NativeResult(keys=keys, rows=rows, rowcount=_rowcount_of_query(flavor, len(rows)))
        affected = rust.sql_execute(stmt.sql, stmt.params)
        return NativeResult(rowcount=_rowcount_of_statement(stmt.sql, flavor, affected))
    except Exception as e:
        raise database_error(e, stmt.original, stmt.params) from None


# ------------------------------------------------------------------------------------------------
# DataFrames

def _pandas_options() -> Tuple[bool, str]:
    """pandas' string inference setting and datetime unit (`us` from pandas 3, else `ns`)."""
    from meerschaum.utils.packages import import_pandas
    pd = import_pandas()
    try:
        infer_string = bool(pd.get_option('future.infer_string'))
    except Exception:
        infer_string = False
    try:
        major = int(str(pd.__version__).split('.', 1)[0])
    except ValueError:
        major = 3
    return infer_string, ('us' if major >= 3 else 'ns')


def to_dataframe(
    frame: Any,
    library: str,
    coerce_float: bool = True,
    dtype: Optional[Dict[str, Any]] = None,
    index_col: Optional[Union[str, List[str]]] = None,
    debug: bool = False,
) -> Any:
    """
    One `_core.SqlFrame` as the requested library's frame: the one conversion of `read()`.

    pandas: the frame v4's `pd.read_sql_query()` built from the DBAPI's values (`SqlFrame.to_pandas`,
    pandas' own inference rules for raw SQL results), then `astype(dtype)` and `set_index(index_col)`.
    Polars: `meerschaum.utils.dataframe.frame_from_arrow` over the Arrow columns (`dtype` declares
    `json` / `geometry` columns).
    """
    if library == 'polars':
        from meerschaum.utils.dataframe import frame_from_arrow
        dtypes = {str(k): str(v) for k, v in dtype.items()} if dtype else None
        return frame_from_arrow(frame, as_polars=True, dtypes=dtypes, debug=debug)
    infer_string, unit = _pandas_options()
    df = frame.to_pandas(coerce_float=coerce_float, infer_string=infer_string, unit=unit)
    if dtype:
        df = df.astype(dtype)
    if index_col is not None:
        df = df.set_index(index_col)
    return df


def _concat(frames: List[Any], library: str) -> Any:
    if library == 'polars':
        import polars as pl
        return pl.concat(frames, how='diagonal_relaxed') if len(frames) > 1 else frames[0]
    from meerschaum.utils.packages import import_pandas
    pd = import_pandas()
    if len(frames) == 1:
        return frames[0]
    return pd.concat(frames)


def _resolve_library(as_polars: Optional[bool], as_pandas: Optional[bool]) -> str:
    try:
        from meerschaum.utils.dataframe import resolve_dataframe_library
    except ImportError:
        return 'polars' if as_polars else 'pandas'
    return resolve_dataframe_library(as_polars=as_polars, as_pandas=as_pandas)


# ------------------------------------------------------------------------------------------------
# The connector methods, which `_read.py` and `_execute.py` call when `uses_native()` is true

def read(
    self,
    query_or_table: Any,
    params: Any = None,
    dtype: Optional[Dict[str, Any]] = None,
    coerce_float: bool = True,
    chunksize: Optional[int] = -1,
    workers: Optional[int] = None,
    chunk_hook: Optional[Any] = None,
    as_hook_results: bool = False,
    chunks: Optional[int] = None,
    schema: Optional[str] = None,
    as_chunks: bool = False,
    as_iterator: bool = False,
    index_col: Optional[str] = None,
    silent: bool = False,
    debug: bool = False,
    as_polars: Optional[bool] = None,
    as_pandas: Optional[bool] = None,
    **kw: Any
) -> Any:
    """`SQLConnector.read()` through the Rust connector (see `_read.read` for the parameters)."""
    import time
    import traceback
    from meerschaum.utils._sql_identifiers import sql_item_name, truncate_item_name
    from meerschaum.utils.dtypes import are_dtypes_equal, coerce_timezone
    from meerschaum.utils.dtypes.sql import TIMEZONE_NAIVE_FLAVORS
    from meerschaum.utils.pool import get_pool
    from meerschaum.utils.misc import filter_arguments
    from meerschaum.utils.warnings import warn
    from meerschaum.utils.debug import dprint
    from meerschaum.connectors.sql._read_policy import (
        _disallow_chunks_flavors, _max_chunks_flavors, _read_guard,
    )

    if chunks is not None and chunks <= 0:
        return []

    library = _resolve_library(as_polars, as_pandas)
    if library == 'pandas':
        from meerschaum.connectors.sql._create_engine import import_pandas_for_sql
        import_pandas_for_sql()

    schema = schema or self.schema
    utc_dt_cols = [
        col
        for col, typ in dtype.items()
        if are_dtypes_equal(str(typ), 'datetime') and 'utc' in str(typ).lower()
    ] if dtype else []
    if dtype and utc_dt_cols and self.flavor in TIMEZONE_NAIVE_FLAVORS:
        dtype = dtype.copy()
        for col in utc_dt_cols:
            dtype[col] = 'datetime64[us]'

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
        start = time.perf_counter()
        dprint(f"[{self}]\n{query_or_table}")
        dprint(f"[{self}] Fetching with chunksize: {chunksize}")

    ### A table name (no spaces, or a quoted name).
    query_text = str(query_or_table) if isinstance(query_or_table, str) else None
    if query_text is not None and (
        ' ' not in query_text
        or (query_text.startswith('"') and query_text.endswith('"'))
    ):
        truncated_table_name = truncate_item_name(query_text, self.flavor)
        if truncated_table_name != query_text and not silent:
            if self.flavor not in ('oracle', 'mysql', 'mariadb'):
                warn(
                    f"Table '{query_text}' is too long for '{self.flavor}',"
                    + f" will instead read the table '{truncated_table_name}'."
                )
        table_name = sql_item_name(query_text, self.flavor, schema)
        if debug:
            dprint(f"[{self}] Reading from table {table_name}")
        query_or_table = f"SELECT * FROM {table_name}"

    read_only, refusal = _read_guard(self, str(query_or_table))
    if refusal is not None:
        if silent:
            return None
        raise PermissionError(refusal)

    try:
        stmt = prepare(self, query_or_table, params)
    except Exception:
        if silent:
            return None
        raise

    ### Chunks are visible to the caller only through these: otherwise the rows are read in one
    ### batch and typed once (v4 concatenated per-chunk frames; see PARITY.md).
    chunked = chunksize is not None and (
        as_iterator or as_chunks or chunk_hook is not None or chunks is not None
    )
    batch_size = chunksize if chunked else sys.maxsize

    def convert(frame):
        df = to_dataframe(frame, library, coerce_float, dtype, index_col, debug=debug)
        if library == 'pandas' and self.flavor in TIMEZONE_NAIVE_FLAVORS:
            for col in utc_dt_cols:
                if col in df.columns:
                    df[col] = coerce_timezone(df[col], strip_utc=False)
        return df

    def open_frames() -> Tuple[Iterable[Any], Any]:
        """The source of `SqlFrame` batches, and how to close it."""
        rust = self._core_connector()
        if read_only:
            tx = rust.sql_begin(read_only=True)
            try:
                whole = tx.query(stmt.sql, stmt.params)
            finally:
                tx.rollback()
            frames = (
                [whole.slice(i, batch_size) for i in range(0, max(len(whole), 1), batch_size)]
                if chunked and len(whole) > batch_size
                else [whole]
            )
            return frames, (lambda: None)
        source = rust.sql_query(stmt.sql, stmt.params, batch_size)
        return source, source.close

    try:
        frames, close = open_frames()
    except Exception as e:
        if debug:
            dprint(f"[{self}] Failed to execute query:\n\n{query_or_table}\n\n")
        if silent:
            return None
        raise database_error(e, stmt.original, stmt.params, for_read=True) from None

    if as_iterator:
        def _iterate():
            try:
                for frame in frames:
                    yield convert(frame)
            except Exception as e:
                raise database_error(e, stmt.original, stmt.params, for_read=True) from None
            finally:
                close()
        return _iterate()

    def _get_chunk_args_kwargs(_chunk):
        return filter_arguments(
            chunk_hook,
            _chunk,
            workers=workers,
            chunksize=chunksize,
            debug=debug,
            **kw
        )

    def _process_chunk(_chunk, _retry_on_failure: bool = True):
        chunk_args, chunk_kwargs = _get_chunk_args_kwargs(_chunk)
        result = None
        try:
            result = chunk_hook(*chunk_args, **chunk_kwargs)
        except Exception:
            result = False, traceback.format_exc()
            from meerschaum.utils.formatting import print_exception
            if not silent:
                print_exception()
        if isinstance(result, tuple) and result[0] is False and _retry_on_failure:
            return _process_chunk(_chunk, _retry_on_failure=False)
        return result

    chunk_list: List[Any] = []
    chunk_hook_results: List[Any] = []
    try:
        try:
            if chunk_hook is not None and as_hook_results and chunked:
                pool = get_pool(workers=workers)
                return list(pool.imap(_process_chunk, (convert(f) for f in frames)))
            read_chunks = 0
            for frame in frames:
                chunk = convert(frame)
                if chunk_hook is not None and chunked:
                    chunk_args, chunk_kwargs = _get_chunk_args_kwargs(chunk)
                    chunk_hook_results.append(chunk_hook(*chunk_args, **chunk_kwargs))
                chunk_list.append(chunk)
                read_chunks += 1
                if chunks is not None and read_chunks >= chunks:
                    break
        finally:
            close()
    except Exception as e:
        if debug:
            dprint(f"[{self}] Failed to execute query:\n\n{query_or_table}\n\n")
        if silent:
            return None
        raise database_error(e, stmt.original, stmt.params, for_read=True) from None

    ### Call the hook on any missed chunks (an unchunked read).
    if chunk_hook is not None and len(chunk_list) > len(chunk_hook_results):
        for c in chunk_list[len(chunk_hook_results):]:
            chunk_args, chunk_kwargs = _get_chunk_args_kwargs(c)
            chunk_hook_results.append(chunk_hook(*chunk_args, **chunk_kwargs))

    if debug:
        end = time.perf_counter()
        dprint(f"Fetched {len(chunk_list)} chunks in {round(end - start, 2)} seconds.")

    if as_hook_results:
        return chunk_hook_results

    if as_chunks:
        if library == 'pandas' and index_col is None:
            for c in chunk_list:
                c.reset_index(drop=True, inplace=True)
        return chunk_list

    df = _concat(chunk_list, library)
    if library == 'pandas' and index_col is None and len(chunk_list) > 1:
        df = df.reset_index(drop=True)
    return df


def value(self, query: Any, *args: Any, use_pandas: bool = False, **kw: Any) -> Any:
    """`SQLConnector.value()` through the Rust connector (see `_read.value`)."""
    from meerschaum.connectors.sql._read_policy import _read_guard
    silent = kw.get('silent', False)
    debug = kw.get('debug', False)
    if self.flavor == 'duckdb':
        use_pandas = True
    if use_pandas:
        df = self.read(query, *args, as_pandas=True, **kw)
        if df is None:
            return None
        try:
            return df.iloc[0, 0]
        except IndexError:
            return None

    _close = kw.pop('close', True)
    _commit = kw.pop('commit', (self.flavor != 'mssql'))
    _ = _close
    params = args[0] if args else kw.get('params', kw.get('parameters', None))

    read_only, refusal = _read_guard(self, str(query))
    if refusal is not None:
        if silent:
            return None
        raise PermissionError(refusal)

    if debug:
        from meerschaum.utils.debug import dprint
        dprint(f"[{self}] Executing query:\n{query}")
    try:
        stmt = prepare(self, query, params)
        if stmt.many or not returns_rows(stmt.sql, self.flavor):
            ### v4 ran the statement, then `result.first()` raised (no rows to return).
            run(self, stmt, commit=bool(_commit), read_only=read_only)
            raise _resource_closed()
        rust = self._core_connector()
        if read_only:
            tx = rust.sql_begin(read_only=True)
            try:
                frame = tx.query(stmt.sql, stmt.params)
            finally:
                tx.rollback()
            return frame.first_value()
        if not _commit:
            tx = rust.sql_begin()
            try:
                frame = tx.query(stmt.sql, stmt.params)
            finally:
                tx.rollback()
            return frame.first_value()
        finish = commits_when_finished(stmt.sql, self.flavor)
        source = rust.sql_query(stmt.sql, stmt.params, None if finish else 1)
        try:
            for frame in source:
                first = frame.first_value()
                if finish:
                    ### The rest is read only to commit the write (a refusal raises here).
                    for _ in source:
                        pass
                return first
            return None
        finally:
            source.close()
    except Exception as e:
        if silent:
            return None
        raise database_error(e, str(query), params) from None


def exec(
    self,
    query: Any,
    *args: Any,
    silent: bool = False,
    debug: bool = False,
    commit: Optional[bool] = None,
    close: Optional[bool] = None,
    **kw: Any
) -> Optional[NativeResult]:
    """`SQLConnector.exec()` through the Rust connector (see `_execute.exec`)."""
    _ = close
    if debug:
        from meerschaum.utils.debug import dprint
        dprint(f"[{self}] Executing query:\n{query}")
    _commit = commit if commit is not None else (
        (self.flavor != 'mssql' or 'select' not in str(query).lower())
    )
    params = args[0] if args else kw.pop('parameters', kw.pop('params', None))
    try:
        stmt = prepare(self, query, params)
        result = run(self, stmt, commit=bool(_commit))
    except Exception as e:
        if debug:
            from meerschaum.utils.debug import dprint
            dprint(f"[{self}] Failed to execute query:\n\n{query}\n\n{e}")
        if silent:
            return None
        raise database_error(e, str(query), params) from None
    if debug:
        from meerschaum.utils.debug import dprint
        dprint(f"[{self}] Done executing.")
    return result


def exec_queries(
    self,
    queries: List[Any],
    break_on_error: bool = False,
    rollback: bool = True,
    silent: bool = False,
    debug: bool = False,
) -> List[Any]:
    """
    `SQLConnector.exec_queries()` through the Rust connector: the queries run in one
    transaction; a failed query is `None` in the results (and warned about unless `silent`); a
    `(query, hook)` pair calls `hook(session)` after `query` succeeds and runs the queries it
    returns in the same transaction (v4 opened a second one, which waited forever for the first
    one's lock on SQLite), its result then being `(result, hook_results)`.
    """
    rust = self._core_connector()
    tx = rust.sql_begin(write=True)
    try:
        results, rolled_back = _exec_queries_in(
            self, tx, queries, break_on_error, rollback, silent, debug,
        )
        if not rolled_back:
            try:
                tx.commit()
            except Exception as e:
                if not silent:
                    from meerschaum.utils.warnings import warn
                    warn(f"Encountered error while committing:\n{database_error(e)}")
    finally:
        tx.rollback()
    return results


def _exec_queries_in(
    self,
    tx: Any,
    queries: List[Any],
    break_on_error: bool,
    rollback: bool,
    silent: bool,
    debug: bool,
) -> Tuple[List[Any], bool]:
    """Run `exec_queries()`' queries in `tx`: the results and whether `tx` was rolled back."""
    from meerschaum.utils.warnings import warn
    from meerschaum.utils.debug import dprint
    session = NativeSession(self, tx)
    results: List[Any] = []
    for query in queries:
        hook = None
        if isinstance(query, tuple):
            query, hook = query
        if debug:
            dprint(f"[{self}]\n" + str(query))
        result = None
        try:
            stmt = prepare(self, query, None)
            result = run_in_tx(self, tx, stmt)
        except Exception as e:
            msg = f"Encountered error while executing:\n{e}"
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
                tx.rollback()
            results.append(result)
            return results, rollback
        if result is not None and hook is not None:
            hook_queries = hook(session)
            if hook_queries:
                hook_results, rolled_back = _exec_queries_in(
                    self, tx, hook_queries, break_on_error, rollback, silent, debug,
                )
                result = (result, hook_results)
                if rolled_back:
                    results.append(result)
                    return results, True
        results.append(result)
    return results, False


def sql_text(connectable: Any, query: str) -> Any:
    """
    `query` for `connectable.execute()`: the text itself for a `SQLConnector` whose raw SQL runs
    through the Rust connector (no SQLAlchemy needed), else `sqlalchemy.text(query)` (a
    SQLAlchemy session, engine or connection).
    """
    if (
        getattr(connectable, 'type', None) == 'sql'
        and hasattr(connectable, '_core_connector')
        and uses_native(connectable)
    ):
        return query
    from meerschaum.connectors.sql._create_engine import import_sqlalchemy
    return import_sqlalchemy().text(query)


def table_exists(connector: Any, table: str, schema: Optional[str] = None) -> Optional[bool]:
    """
    Whether `table` exists, asked through the Rust connector (`None` when the connector's raw
    SQL does not run there).
    """
    if not (getattr(connector, 'type', None) == 'sql' and uses_native(connector)):
        return None
    try:
        return connector._core_connector().sql_table_exists(table, schema)
    except Exception as e:
        raise database_error(e) from None
