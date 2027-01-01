#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Flavor-specific SQL tools.

Only `sql_item_name` and `build_where` are used by the Rust engine (they delegate to it). The rest
(`get_update_queries`, `get_create_table_queries`, `dateadd_str`, `table_exists`, ...) are SDK helpers
for plugin and custom-connector authors: they keep their v4 implementations and are not used by
`Pipe` syncs. With a `SQLConnector` they run through its Rust connection pool (raw SQL:
`table_exists`, `get_table_cols_types`, `get_table_cols_indices` need no SQLAlchemy); a SQLAlchemy
session, engine or connection keeps working as in v4 (the `sql` extra).
"""

from __future__ import annotations

### Keep legacy imports available to plugins and connectors.sql.tools.
from datetime import datetime, timezone
import meerschaum as mrsm
from meerschaum.utils.typing import Optional, Dict, Any, Union, List, Tuple, Iterable
from meerschaum.utils.dtypes._db_types import PD_TO_DB_DTYPES_FLAVORS
from meerschaum.utils.dtypes.sql import (
    DB_TO_PD_DTYPES,
    get_pd_type_from_db_type as get_pd_type,
    get_db_type_from_pd_type as get_db_type,
    TIMEZONE_NAIVE_FLAVORS,
)
from meerschaum.utils.warnings import warn
from meerschaum.utils.debug import dprint
from meerschaum import _core
from . import (
    _sql_cte, _sql_dateadd, _sql_ddl, _sql_flavors, _sql_identifiers, _sql_reflection, _sql_update,
)


def _public(function):
    """Keep the module path used by pdoc and pickle for the SQL SDK."""
    function.__module__ = __name__
    return function


test_queries = {
    'default'    : 'SELECT 1',
    'oracle'     : 'SELECT 1 FROM DUAL',
    'informix'   : 'SELECT COUNT(*) FROM systables',
    'hsqldb'     : 'SELECT 1 FROM INFORMATION_SCHEMA.SYSTEM_USERS',
}
version_queries = {
    'default': "SELECT VERSION() AS {version_name}",
    'sqlite': "SELECT SQLITE_VERSION() AS {version_name}",
    'geopackage': "SELECT SQLITE_VERSION() AS {version_name}",
    'mssql': "SELECT @@version",
    'oracle': "SELECT version from PRODUCT_COMPONENT_VERSION WHERE rownum = 1",
}
SKIP_IF_EXISTS_FLAVORS = _sql_flavors.SKIP_IF_EXISTS_FLAVORS
DROP_IF_EXISTS_FLAVORS = _sql_flavors.DROP_IF_EXISTS_FLAVORS
SKIP_AUTO_INCREMENT_FLAVORS = _sql_flavors.SKIP_AUTO_INCREMENT_FLAVORS
columns_types_queries = _sql_reflection.columns_types_queries
columns_indices_queries = _sql_reflection.columns_indices_queries
reset_autoincrement_queries: Dict[str, Union[str, List[str]]] = _sql_ddl.reset_autoincrement_queries
max_name_lens = _sql_identifiers.max_name_lens
json_flavors = _sql_flavors.json_flavors
NO_SCHEMA_FLAVORS = _sql_flavors.NO_SCHEMA_FLAVORS
DEFAULT_SCHEMA_FLAVORS = _sql_flavors.DEFAULT_SCHEMA_FLAVORS
NO_CTE_FLAVORS = _sql_flavors.NO_CTE_FLAVORS

clean = _public(_sql_identifiers.clean)
_VALID_DATEPARTS = _sql_dateadd._VALID_DATEPARTS
dateadd_str = _public(_sql_dateadd.dateadd_str)


def test_connection(
    self,
    **kw: Any
) -> Union[bool, None]:
    """
    Test if a successful connection to the database may be made.

    Parameters
    ----------
    **kw:
        The keyword arguments are passed to `meerschaum.connectors.poll.retry_connect`:
        `max_retries` (default `1`), `retry_wait` seconds between attempts (default `0`)
        and `warn` (say why an attempt failed, default `False`).

    Returns
    -------
    `True` if a connection is made, otherwise `False` or `None` in case of failure.

    """
    import warnings
    from meerschaum.connectors.poll import retry_connect, _native_target
    from meerschaum.utils.misc import filter_keywords
    _default_kw = {'max_retries': 1, 'retry_wait': 0, 'warn': False, 'connector': self}
    _default_kw.update(kw)
    ### `SELECT 1` through the Rust connector (no SQLAlchemy engine), in this process: a failed
    ### attempt prints the cause the driver gave (`cannot connect to localhost:5432 (connection
    ### refused)`, `authentication failed for user ...`) as v4's `retry_connect()` did.
    if _native_target(self) is None:
        ### No usable Rust driver here: say why rather than retry in a child process which
        ### could not connect either.
        if _default_kw.get('warn', False):
            from meerschaum.utils.warnings import warn as _warn
            try:
                self._core_connector(discover_schema=False)
            except Exception as e:
                _warn(f"Connection to '{self}' failed: {e}", stack=False)
        return False
    with warnings.catch_warnings():
        warnings.filterwarnings('ignore', 'Could not')
        try:
            return retry_connect(**filter_keywords(retry_connect, **_default_kw))
        except Exception:
            return False


def get_distinct_col_count(
    col: str,
    query: str,
    connector: Optional[mrsm.connectors.sql.SQLConnector] = None,
    debug: bool = False
) -> Optional[int]:
    """
    Returns the number of distinct items in a column of a SQL query.

    Parameters
    ----------
    col: str:
        The column in the query to count.

    query: str:
        The SQL query to count from.

    connector: Optional[mrsm.connectors.sql.SQLConnector], default None:
        The SQLConnector to execute the query.

    debug: bool, default False:
        Verbosity toggle.

    Returns
    -------
    An `int` of the number of columns in the query or `None` if the query fails.

    """
    if connector is None:
        connector = mrsm.get_connector('sql')

    _col_name = sql_item_name(col, connector.flavor, None)

    _meta_query = (
        f"""
        WITH src AS ( {query} ),
        dist AS ( SELECT DISTINCT {_col_name} FROM src )
        SELECT COUNT(*) FROM dist"""
    ) if connector.flavor not in ('mysql', 'mariadb') else (
        f"""
        SELECT COUNT(*)
        FROM (
            SELECT DISTINCT {_col_name}
            FROM ({query}) AS src
        ) AS dist"""
    )

    result = connector.value(_meta_query, debug=debug, silent=True)
    try:
        return int(result)
    except Exception:
        return None


sql_item_name = _public(_sql_identifiers.sql_item_name)
pg_capital = _public(_sql_identifiers.pg_capital)
oracle_capital = _public(_sql_identifiers.oracle_capital)
truncate_item_name = _public(_sql_identifiers.truncate_item_name)


def build_where(
    params: Dict[str, Any],
    connector: Optional[mrsm.connectors.sql.SQLConnector] = None,
    with_where: bool = True,
    flavor: str = 'postgresql',
) -> str:
    """
    Build the `WHERE` clause based on the input criteria.

    Parameters
    ----------
    params: Dict[str, Any]:
        The keywords dictionary to convert into a WHERE clause.
        If a value is a string which begins with an underscore, negate that value
        (e.g. `!=` instead of `=` or `NOT IN` instead of `IN`).
        A value of `_None` will be interpreted as `IS NOT NULL`.

    connector: Optional[meerschaum.connectors.sql.SQLConnector], default None:
        The Meerschaum SQLConnector that will be executing the query.
        The connector is used to extract the SQL dialect.

    with_where: bool, default True:
        If `True`, include the leading `'WHERE'` string.

    flavor: str, default 'postgresql'
        If `connector` is `None`, fall back to this flavor.

    Returns
    -------
    A `str` of the `WHERE` clause from the input `params` dictionary for the connector's flavor.

    Examples
    --------
    ```
    >>> print(build_where({'foo': [1, 2, 3]}))
    
    WHERE
        "foo" IN ('1', '2', '3')
    ```
    """
    _rust = _core.build_where
    _query_flavor = (
        getattr(connector, 'flavor', flavor) if connector is not None else flavor
    )
    return _rust(params, _query_flavor, with_where)


table_exists = _public(_sql_reflection.table_exists)
get_sqlalchemy_table = _public(_sql_reflection.get_sqlalchemy_table)
_read_records = _sql_reflection._read_records
get_table_cols_types = _public(_sql_reflection.get_table_cols_types)
get_table_cols_indices = _public(_sql_reflection.get_table_cols_indices)


def get_db_version(conn: 'SQLConnector', debug: bool = False) -> Union[str, None]:
    """
    Fetch the database version if possible.
    """
    version_name = sql_item_name('version', conn.flavor, None)
    version_query = version_queries.get(
        conn.flavor,
        version_queries['default']
    ).format(version_name=version_name)
    return conn.value(version_query, debug=debug, silent=True)


PG_PARTITION_FLAVORS = _sql_flavors.PG_PARTITION_FLAVORS
MYSQL_PARTITION_FLAVORS = _sql_flavors.MYSQL_PARTITION_FLAVORS

find_top_level_select_index = _public(_sql_cte.find_top_level_select_index)
get_leading_with_index = _public(_sql_cte.get_leading_with_index)
wrap_query_with_cte = _public(_sql_cte.wrap_query_with_cte)
format_cte_subquery = _public(_sql_cte.format_cte_subquery)


def session_execute(
    session: 'sqlalchemy.orm.session.Session',
    queries: Union[List[str], str],
    with_results: bool = False,
    debug: bool = False,
) -> Union[mrsm.SuccessTuple, Tuple[mrsm.SuccessTuple, List['sqlalchemy.sql.ResultProxy']]]:
    """
    Similar to `SQLConnector.exec_queries()`, execute a list of queries
    and roll back when one fails.

    Parameters
    ----------
    session: sqlalchemy.orm.session.Session
        A SQLAlchemy session representing a transaction.

    queries: Union[List[str], str]
        A query or list of queries to be executed.
        If a query fails, roll back the session.

    with_results: bool, default False
        If `True`, return a list of result objects.

    Returns
    -------
    A `SuccessTuple` indicating the queries were successfully executed.
    If `with_results`, return the `SuccessTuple` and a list of results.
    """
    from meerschaum.connectors.sql._create_engine import import_sqlalchemy
    sqlalchemy = import_sqlalchemy()
    if not isinstance(queries, list):
        queries = [queries]
    successes, msgs, results = [], [], []
    for query in queries:
        if debug:
            dprint(query)
        query_text = sqlalchemy.text(query)
        fail_msg = "Failed to execute queries."
        try:
            result = session.execute(query_text)
            query_success = result is not None
            query_msg = "Success" if query_success else fail_msg
        except Exception as e:
            query_success = False
            query_msg = f"{fail_msg}\n{e}"
            result = None
        successes.append(query_success)
        msgs.append(query_msg)
        results.append(result)
        if not query_success:
            if debug:
                dprint("Rolling back session.")
            session.rollback()
            break
    success, msg = all(successes), '\n'.join(msgs)
    if with_results:
        return (success, msg), results
    return success, msg


get_postgis_geo_columns_types = _public(_sql_reflection.get_postgis_geo_columns_types)

UPDATE_QUERIES = _sql_update.UPDATE_QUERIES
get_update_queries = _public(_sql_update.get_update_queries)
get_null_replacement = _public(_sql_update.get_null_replacement)

get_rename_table_queries = _public(_sql_ddl.get_rename_table_queries)
get_create_table_query = _public(_sql_ddl.get_create_table_query)
get_create_table_queries = _public(_sql_ddl.get_create_table_queries)
_get_create_table_query_from_dtypes = _sql_ddl._get_create_table_query_from_dtypes
_get_create_table_query_from_cte = _sql_ddl._get_create_table_query_from_cte
get_reset_autoincrement_queries = _public(_sql_ddl.get_reset_autoincrement_queries)
get_create_schema_if_not_exists_queries = _public(_sql_ddl.get_create_schema_if_not_exists_queries)
NATIVE_PARTITION_FLAVORS = _sql_flavors.NATIVE_PARTITION_FLAVORS

### `table_name` is the escaped name of the table.
### `table` is the unescaped name of the table.
exists_queries = {
    'default': "SELECT COUNT(*) FROM {table_name} WHERE 1 = 0",
}

DROP_INDEX_IF_EXISTS_FLAVORS = _sql_flavors.DROP_INDEX_IF_EXISTS_FLAVORS
COALESCE_UNIQUE_INDEX_FLAVORS = _sql_flavors.COALESCE_UNIQUE_INDEX_FLAVORS

hypertable_queries = {
    'timescaledb': 'SELECT hypertable_size(\'{table_name}\')',
    'timescaledb-ha': 'SELECT hypertable_size(\'{table_name}\')',
    'citus': 'SELECT citus_table_size(\'{table_name}\')',
}

table_wrappers = _sql_identifiers.table_wrappers
OMIT_NULLSFIRST_FLAVORS = _sql_flavors.OMIT_NULLSFIRST_FLAVORS
SINGLE_ALTER_TABLE_FLAVORS = _sql_flavors.SINGLE_ALTER_TABLE_FLAVORS
NO_SELECT_INTO_FLAVORS = _sql_flavors.NO_SELECT_INTO_FLAVORS

del _public, _sql_cte, _sql_dateadd, _sql_ddl, _sql_flavors, _sql_identifiers
del _sql_reflection, _sql_update
