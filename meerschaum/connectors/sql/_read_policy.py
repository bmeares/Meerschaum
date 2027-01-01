"""Apply SQL read protections and flavor limits and prepare arguments for chunk hooks."""

from __future__ import annotations

import contextlib

from meerschaum.utils.typing import Any, Iterable, Optional, Tuple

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


def _chunk_hook_arguments(filter_arguments, chunk_hook, workers, chunksize, debug, kw):
    """Build the argument filter shared by native and SQLAlchemy chunk readers."""
    def _get_chunk_args_kwargs(_chunk):
        return filter_arguments(
            chunk_hook,
            _chunk,
            workers=workers,
            chunksize=chunksize,
            debug=debug,
            **kw
        )
    return _get_chunk_args_kwargs
