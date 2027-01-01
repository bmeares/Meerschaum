"""Dispatch single statements and batches and manage SQLAlchemy connections."""

from __future__ import annotations

from meerschaum.utils.debug import dprint
from meerschaum.utils.typing import Any, Callable, List, Optional, Tuple, Union
from ._create_engine import import_sqlalchemy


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
    `meerschaum.connectors.sql._native_query.NATIVE_SQL_FLAVORS` (no SQLAlchemy needed), and the
    result has the parts of SQLAlchemy's `CursorResult` that code written for Meerschaum 4 uses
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

    from meerschaum.connectors.sql import _native_query as _native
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
    from meerschaum.connectors.sql import _native_query as _native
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
