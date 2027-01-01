"""Present native query results as rows, scalar and mapping views, and driver row counts."""

from __future__ import annotations

import re
import sys
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

from ._native_errors import _resource_closed


class Row(tuple):
    """
    A result row: a tuple (index, unpack, compare with tuples) whose values are also reachable by
    column name (`row.name`, `row._mapping['name']`, `row._asdict()`), like SQLAlchemy's `Row`.
    """

    __slots__ = ()
    _fields: Tuple[str, ...] = ()
    _index: Dict[str, int] = {}

    def __getattr__(self, name: str) -> Any:
        try:
            return self[type(self)._index[name]]
        except KeyError:
            raise AttributeError(name) from None

    @property
    def _mapping(self) -> 'RowMapping':
        return RowMapping(zip(self._fields, self))

    def _asdict(self) -> Dict[str, Any]:
        return dict(zip(self._fields, self))

    @property
    def _t(self) -> tuple:
        return tuple(self)

    def _tuple(self) -> tuple:
        return tuple(self)


class RowMapping(dict):
    """A row as a dictionary of column name to value (`result.mappings()`)."""


def _row_class(keys: Sequence[str]) -> type:
    index: Dict[str, int] = {}
    for i, key in enumerate(keys):
        index.setdefault(key, i)
    return type('Row', (Row,), {'__slots__': (), '_fields': tuple(keys), '_index': index})


class _ScalarResult:
    """`result.scalars()`: the values of one column."""

    def __init__(self, values: List[Any]):
        self._values = values

    def all(self) -> List[Any]:
        values, self._values = self._values, []
        return values

    def first(self) -> Any:
        return self._values[0] if self._values else None

    def one(self) -> Any:
        if len(self._values) != 1:
            raise _no_result(len(self._values))
        return self._values[0]

    def one_or_none(self) -> Any:
        if len(self._values) > 1:
            raise _no_result(len(self._values))
        return self._values[0] if self._values else None

    def __iter__(self):
        return iter(self.all())


class _MappingResult(_ScalarResult):
    """`result.mappings()`: each row as a `RowMapping`."""


def _no_result(count: int) -> Exception:
    sa_exc = sys.modules.get('sqlalchemy.exc', None)
    message = (
        "No row was found when one was required"
        if count == 0
        else "Multiple rows were found when exactly one was required"
    )
    cls_name = 'NoResultFound' if count == 0 else 'MultipleResultsFound'
    cls = getattr(sa_exc, cls_name, None) if sa_exc is not None else None
    return cls(message) if cls is not None else LookupError(message)


class NativeResult:
    """
    The result of a raw statement through the Rust connector, with the parts of SQLAlchemy's
    `CursorResult` that code written for Meerschaum 4 uses: `fetchall()`, `fetchone()`,
    `fetchmany()`, `all()`, `first()`, `one()`, `one_or_none()`, `scalar()`, `scalar_one()`,
    `scalars()`, `mappings()`, `keys()`, iteration, `rowcount`, `returns_rows`, `close()`.

    A statement that returns no rows (`INSERT`, `CREATE TABLE`, ...) has `returns_rows=False` and
    its `rowcount`; asking it for rows raises `ResourceClosedError`, as SQLAlchemy does.
    """

    def __init__(
        self,
        keys: Optional[Sequence[str]] = None,
        rows: Optional[List[tuple]] = None,
        rowcount: int = -1,
    ):
        self._keys = list(keys) if keys is not None else []
        self.returns_rows = rows is not None
        cls = _row_class(self._keys)
        self._rows: List[Row] = [cls(row) for row in rows] if rows is not None else []
        self._pos = 0
        self.rowcount = rowcount
        self.closed = rows is None
        self.lastrowid = None

    def __repr__(self) -> str:
        if not self.returns_rows:
            return f"<NativeResult rowcount={self.rowcount}>"
        return f"<NativeResult rows={len(self._rows)} keys={self._keys}>"

    def _check(self) -> None:
        if not self.returns_rows:
            raise _resource_closed()

    def keys(self) -> List[str]:
        """The column names."""
        return list(self._keys)

    def fetchall(self) -> List[Row]:
        """The remaining rows."""
        self._check()
        rows = self._rows[self._pos:]
        self._pos = len(self._rows)
        return rows

    def all(self) -> List[Row]:
        """The remaining rows (`fetchall()`)."""
        return self.fetchall()

    def fetchone(self) -> Optional[Row]:
        """The next row, or `None`."""
        self._check()
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchmany(self, size: Optional[int] = None) -> List[Row]:
        """The next `size` rows (1 by default)."""
        self._check()
        size = size or 1
        rows = self._rows[self._pos:self._pos + size]
        self._pos += len(rows)
        return rows

    def first(self) -> Optional[Row]:
        """The first remaining row (or `None`); the result is closed afterwards."""
        self._check()
        row = self._rows[self._pos] if self._pos < len(self._rows) else None
        self.close()
        return row

    def one(self) -> Row:
        """The only row (an error when there are none or several)."""
        rows = self.fetchall()
        if len(rows) != 1:
            raise _no_result(len(rows))
        return rows[0]

    def one_or_none(self) -> Optional[Row]:
        """The only row or `None` (an error when there are several)."""
        rows = self.fetchall()
        if len(rows) > 1:
            raise _no_result(len(rows))
        return rows[0] if rows else None

    def scalar(self) -> Any:
        """The first column of the first row, or `None`."""
        row = self.first()
        return row[0] if row is not None and len(row) else None

    def scalar_one(self) -> Any:
        """The first column of the only row."""
        return self.one()[0]

    def scalar_one_or_none(self) -> Any:
        """The first column of the only row, or `None`."""
        row = self.one_or_none()
        return row[0] if row is not None else None

    def scalars(self, index: int = 0) -> _ScalarResult:
        """The values of column `index` of the remaining rows."""
        return _ScalarResult([row[index] for row in self.fetchall()])

    def mappings(self) -> _MappingResult:
        """The remaining rows as dictionaries (`RowMapping`)."""
        return _MappingResult([row._mapping for row in self.fetchall()])

    def tuples(self) -> 'NativeResult':
        """This result (rows are already tuples)."""
        return self

    def close(self) -> None:
        """Close the result (the rows were fetched when the statement ran)."""
        self._pos = len(self._rows)
        self.closed = True

    def __iter__(self) -> Iterator[Row]:
        self._check()
        while self._pos < len(self._rows):
            row = self._rows[self._pos]
            self._pos += 1
            yield row


_DML_WORDS = {'INSERT', 'UPDATE', 'DELETE', 'REPLACE', 'MERGE', 'UPSERT', 'COPY'}
_FIRST_WORD_RE = re.compile(r"^(?:\s+|--[^\n]*\n?|/\*.*?\*/|\()*([A-Za-z]+)", re.DOTALL)


def _rowcount_of_statement(sql: str, flavor: str, affected: int) -> int:
    """
    `cursor.rowcount` after a statement without rows: the rows affected by a write, `-1` for
    other statements (DDL, ...) on the drivers that report it so (`sqlite3`, psycopg, pyodbc,
    duckdb); PyMySQL and python-oracledb report the count.
    """
    if flavor in ('mysql', 'mariadb', 'oracle'):
        return affected
    match = _FIRST_WORD_RE.match(sql or '')
    word = match.group(1).upper() if match else ''
    if word in _DML_WORDS or word == 'WITH':
        return affected
    return -1


def _rowcount_of_query(flavor: str, nrows: int) -> int:
    """`cursor.rowcount` after a query: `-1` on `sqlite3` and duckdb, else the rows returned."""
    if flavor in ('sqlite', 'geopackage', 'duckdb'):
        return -1
    return nrows


def frame_result(frame: Any, flavor: str) -> NativeResult:
    """A `NativeResult` of a `_core.SqlFrame` (a statement that returned no columns has none)."""
    columns = list(frame.columns)
    if not columns:
        return NativeResult(rowcount=-1)
    rows = frame.rows()
    return NativeResult(keys=columns, rows=rows, rowcount=_rowcount_of_query(flavor, len(rows)))
