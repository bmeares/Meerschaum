"""Adapt Rust database errors to PEP 249 and any loaded SQLAlchemy or pandas exception types."""

from __future__ import annotations

import sys
import threading
from typing import Any, Dict, Optional, Tuple


class DatabaseError(Exception):
    """
    A database error from raw SQL through the Rust connector (PEP 249's `DatabaseError`).

    Attributes: `statement` (the SQL that failed), `params` (its parameters), `sqlstate` (the
    SQLSTATE or the driver's error code, when the database reports one) and `orig` (`None`: there
    is no DBAPI exception underneath).
    """

    def __init__(
        self,
        message: str = '',
        statement: Optional[str] = None,
        params: Any = None,
        sqlstate: Optional[str] = None,
    ):
        Exception.__init__(self, message)
        self.message = message
        self.statement = statement
        self.params = params
        self.sqlstate = sqlstate
        self.code = sqlstate
        self.orig = None
        self.detail = []
        self.hide_parameters = False
        self.connection_invalidated = False
        self.ismulti = False

    def __str__(self) -> str:
        if self.statement:
            return f"{self.message}\n[SQL: {self.statement}]"
        return self.message

    def __reduce__(self):
        return (type(self), (self.message, self.statement, self.params, self.sqlstate))


class InterfaceError(DatabaseError):
    """PEP 249 `InterfaceError`."""


class OperationalError(DatabaseError):
    """PEP 249 `OperationalError`: a lost connection, a locked database, a missing SQLite table."""


class ProgrammingError(DatabaseError):
    """PEP 249 `ProgrammingError`: a syntax error, a missing table or column."""


class IntegrityError(DatabaseError):
    """PEP 249 `IntegrityError`: a violated unique, foreign key, not-null or check constraint."""


class DataError(DatabaseError):
    """PEP 249 `DataError`: a value out of range or of the wrong type."""


class InternalError(DatabaseError):
    """PEP 249 `InternalError`."""


class NotSupportedError(DatabaseError):
    """PEP 249 `NotSupportedError`."""


class ResourceClosedError(Exception):
    """A result of a statement that returns no rows was asked for rows (SQLAlchemy's error)."""

    def __init__(self, message: str = (
        "This result object does not return rows. It has been closed automatically."
    )):
        super().__init__(message)


_ERRORS = {
    cls.__name__: cls
    for cls in (
        DatabaseError, InterfaceError, OperationalError, ProgrammingError, IntegrityError,
        DataError, InternalError, NotSupportedError,
    )
}
_MIXED_CLASSES: Dict[Tuple[Any, ...], type] = {}
_MIXED_LOCK = threading.Lock()


def _error_class(name: str, for_read: bool = False) -> type:
    """
    The exception class for a PEP 249 error name: the class above, combined with SQLAlchemy's
    class of the same name when SQLAlchemy is already imported (so `except
    sqlalchemy.exc.OperationalError` keeps catching it), and for `read()` with
    `pandas.errors.DatabaseError` when pandas is imported (`pd.read_sql_query()` raised that).
    """
    base = _ERRORS.get(name, DatabaseError)
    bases = [base]
    sa_exc = sys.modules.get('sqlalchemy.exc', None)
    sa_cls = getattr(sa_exc, base.__name__, None) if sa_exc is not None else None
    if sa_cls is not None:
        bases.append(sa_cls)
    pd_errors = sys.modules.get('pandas.errors', None) if for_read else None
    pd_cls = getattr(pd_errors, 'DatabaseError', None) if pd_errors is not None else None
    if pd_cls is not None:
        bases.append(pd_cls)
    if len(bases) == 1:
        return base
    key = (base.__name__,) + tuple(id(b) for b in bases)
    with _MIXED_LOCK:
        cls = _MIXED_CLASSES.get(key, None)
        if cls is None:
            cls = type(base.__name__, tuple(bases), {
                '__init__': DatabaseError.__init__,
                '__str__': DatabaseError.__str__,
                '__reduce__': DatabaseError.__reduce__,
                '__module__': __name__,
            })
            _MIXED_CLASSES[key] = cls
    return cls


def _resource_closed() -> Exception:
    sa_exc = sys.modules.get('sqlalchemy.exc', None)
    sa_cls = getattr(sa_exc, 'ResourceClosedError', None) if sa_exc is not None else None
    if sa_cls is None:
        return ResourceClosedError()
    with _MIXED_LOCK:
        key = ('ResourceClosedError', id(sa_cls))
        cls = _MIXED_CLASSES.get(key, None)
        if cls is None:
            cls = type('ResourceClosedError', (ResourceClosedError, sa_cls), {
                '__init__': ResourceClosedError.__init__,
                '__module__': __name__,
            })
            _MIXED_CLASSES[key] = cls
    return cls()


def database_error(
    exc: BaseException,
    statement: Optional[str] = None,
    params: Any = None,
    for_read: bool = False,
):
    """
    The PEP 249 exception for an error the Rust connector raised (`_core.SqlDatabaseError` with
    args `(message, kind, sqlstate)`; `for_read`: also a `pandas.errors.DatabaseError`); other
    exceptions are returned unchanged.
    """
    from meerschaum import _core
    if not isinstance(exc, getattr(_core, 'SqlDatabaseError', ())):
        return exc
    args = tuple(exc.args) + (None, None, None)
    message, kind, sqlstate = args[0], args[1], args[2]
    if kind == 'PermissionError':
        return PermissionError(message)
    cls = _error_class(kind or 'DatabaseError', for_read=for_read)
    return cls(str(message), statement, params, sqlstate)
