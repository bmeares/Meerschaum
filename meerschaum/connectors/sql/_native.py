#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Raw SQL through the Rust connector.

`SQLConnector.read()`, `exec()` / `execute()`, `exec_queries()`, `value()` and `to_sql()` run on
the connector's Rust connection pool (`meerschaum._core.SqlConnector`, the one `Pipe` methods
use), for every flavor in `NATIVE_SQL_FLAVORS`, instead of SQLAlchemy:

- one database library per process: on SQLite, Python's `sqlite3` (SQLAlchemy's driver) and the
  extension's bundled SQLite kept separate lock bookkeeping for the same file, so closing it in
  one dropped the other's locks (sqlite.org/howtocorrupt.html, 2.2.1);
- no SQLAlchemy (the `sql` extra) is needed for raw SQL, and its per-row overhead is gone.

The results keep Meerschaum 4.1's contract: `read()` returns the frame `pd.read_sql_query()`
built from the DBAPI's values (or a Polars frame, see `meerschaum.utils.dataframe`), `exec()` a
result with `fetchall()`, `first()`, `scalar()`, `mappings()`, `rowcount`, ..., whose rows hold
the values the flavor's DBAPI returns, and database errors raise PEP 249 exceptions (also
instances of SQLAlchemy's classes of the same name when SQLAlchemy is imported).

SQLAlchemy stays for `.engine` and for calls that hand the caller a SQLAlchemy object or take
one (`exec(..., with_connection=True)`, `_connection=`, a custom `to_sql(method=...)`, Dask
frames): those fall back explicitly (a debug message names the reason).

| Job | Module |
| --- | --- |
| Compile statements, bind parameters | `_native_bind.py` |
| Which flavors use Rust; run statements, transactions and reads | `_native_query.py` |
| Rows and results | `_native_results.py` |
| Write frames | `_native_write.py` |
| PEP 249 exceptions | `_native_errors.py` |
"""

from __future__ import annotations

from ._native_bind import PreparedStatement, prepare
from ._native_errors import (
    DatabaseError, InterfaceError, OperationalError, ProgrammingError, IntegrityError,
    DataError, InternalError, NotSupportedError, ResourceClosedError, database_error,
)
from ._native_query import (
    NATIVE_SQL_FLAVORS, uses_native, fallback, returns_rows, commits_when_finished,
    NativeSession, run_in_tx, run, to_dataframe, read, value, exec, exec_queries,
    sql_text, table_exists,
)
from ._native_results import Row, RowMapping, NativeResult, frame_result
from ._native_write import (
    to_sql_column_type, to_sql_write, polars_column_type, to_sql_polars,
)
