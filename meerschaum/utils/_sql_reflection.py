"""Reflect tables, columns, indices and PostGIS types through SQL connectors or SQLAlchemy."""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum import _core
from meerschaum.utils.debug import dprint
from meerschaum.utils.typing import Any, Dict, List, Optional, Union
from meerschaum.utils.warnings import warn
from ._sql_flavors import DEFAULT_SCHEMA_FLAVORS, NO_SCHEMA_FLAVORS
from ._sql_identifiers import clean, truncate_item_name

columns_types_queries = {
    'default': """
        SELECT
            table_catalog AS database,
            table_schema AS schema,
            table_name AS table,
            column_name AS column,
            data_type AS type,
            numeric_precision,
            numeric_scale
        FROM information_schema.columns
        WHERE table_name IN ('{table}', '{table_trunc}')
    """,
    'sqlite': """
        SELECT
            '' "database",
            '' "schema",
            m.name "table",
            p.name "column",
            p.type "type"
        FROM sqlite_master m
        LEFT OUTER JOIN pragma_table_info(m.name) p
            ON m.name <> p.name
        WHERE m.type = 'table'
            AND m.name IN ('{table}', '{table_trunc}')
    """,
    'geopackage': """
        SELECT
            '' "database",
            '' "schema",
            m.name "table",
            p.name "column",
            p.type "type"
        FROM sqlite_master m
        LEFT OUTER JOIN pragma_table_info(m.name) p
            ON m.name <> p.name
        WHERE m.type = 'table'
            AND m.name IN ('{table}', '{table_trunc}')
    """,
    'mssql': """
        SELECT
            TABLE_CATALOG AS [database],
            TABLE_SCHEMA AS [schema],
            TABLE_NAME AS [table],
            COLUMN_NAME AS [column],
            CASE WHEN CHARACTER_MAXIMUM_LENGTH = -1 THEN DATA_TYPE + '(max)' ELSE DATA_TYPE END AS [type],
            NUMERIC_PRECISION AS [numeric_precision],
            NUMERIC_SCALE AS [numeric_scale]
        FROM {db_prefix}INFORMATION_SCHEMA.COLUMNS WITH (NOLOCK)
        WHERE TABLE_NAME IN (
            '{table}',
            '{table_trunc}'
        )

    """,
    'mysql': """
        SELECT
            TABLE_SCHEMA `database`,
            TABLE_SCHEMA `schema`,
            TABLE_NAME `table`,
            COLUMN_NAME `column`,
            DATA_TYPE `type`,
            NUMERIC_PRECISION `numeric_precision`,
            NUMERIC_SCALE `numeric_scale`
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_NAME IN ('{table}', '{table_trunc}')
    """,
    'mariadb': """
        SELECT
            TABLE_SCHEMA `database`,
            TABLE_SCHEMA `schema`,
            TABLE_NAME `table`,
            COLUMN_NAME `column`,
            DATA_TYPE `type`,
            NUMERIC_PRECISION `numeric_precision`,
            NUMERIC_SCALE `numeric_scale`
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_NAME IN ('{table}', '{table_trunc}')
    """,
    'oracle': """
        SELECT
            NULL AS "database",
            NULL AS "schema",
            TABLE_NAME AS "table",
            COLUMN_NAME AS "column",
            DATA_TYPE AS "type",
            DATA_PRECISION AS "numeric_precision",
            DATA_SCALE AS "numeric_scale"
        FROM all_tab_columns
        WHERE TABLE_NAME IN (
            '{table}',
            '{table_trunc}',
            '{table_lower}',
            '{table_lower_trunc}',
            '{table_upper}',
            '{table_upper_trunc}'
        )
    """,
}
columns_indices_queries = {
    'default': """
        SELECT
            current_database() AS "database",
            n.nspname AS "schema",
            t.relname AS "table",
            c.column_name AS "column",
            i.relname AS "index",
            CASE WHEN con.contype = 'p' THEN 'PRIMARY KEY' ELSE 'INDEX' END AS "index_type"
        FROM pg_class t
        INNER JOIN pg_index AS ix
            ON t.oid = ix.indrelid
        INNER JOIN pg_class AS i
            ON i.oid = ix.indexrelid
        INNER JOIN pg_namespace AS n
            ON n.oid = t.relnamespace
        INNER JOIN pg_attribute AS a
            ON a.attnum = ANY(ix.indkey)
            AND a.attrelid = t.oid
        INNER JOIN information_schema.columns AS c
            ON c.column_name = a.attname
            AND c.table_name = t.relname
            AND c.table_schema = n.nspname
        LEFT JOIN pg_constraint AS con
            ON con.conindid = i.oid
            AND con.contype = 'p'
        WHERE
            t.relname IN ('{table}', '{table_trunc}')
            AND n.nspname = '{schema}'
    """,
    'sqlite': """
        WITH indexed_columns AS (
            SELECT
                '{table}' AS table_name,
                pi.name AS column_name,
                i.name AS index_name,
                'INDEX' AS index_type
            FROM
                sqlite_master AS i,
                pragma_index_info(i.name) AS pi
            WHERE
                i.type = 'index'
                AND i.tbl_name = '{table}'
        ),
        primary_key_columns AS (
            SELECT
                '{table}' AS table_name,
                ti.name AS column_name,
                'PRIMARY_KEY' AS index_name,
                'PRIMARY KEY' AS index_type
            FROM
                pragma_table_info('{table}') AS ti
            WHERE
                ti.pk > 0
        )
        SELECT
            NULL AS "database",
            NULL AS "schema",
            "table_name" AS "table",
            "column_name" AS "column",
            "index_name" AS "index",
            "index_type"
        FROM indexed_columns
        UNION ALL
        SELECT
            NULL AS "database",
            NULL AS "schema",
            table_name AS "table",
            column_name AS "column",
            index_name AS "index",
            index_type
        FROM primary_key_columns
    """,
    'geopackage': """
        WITH indexed_columns AS (
            SELECT
                '{table}' AS table_name,
                pi.name AS column_name,
                i.name AS index_name,
                'INDEX' AS index_type
            FROM
                sqlite_master AS i,
                pragma_index_info(i.name) AS pi
            WHERE
                i.type = 'index'
                AND i.tbl_name = '{table}'
        ),
        primary_key_columns AS (
            SELECT
                '{table}' AS table_name,
                ti.name AS column_name,
                'PRIMARY_KEY' AS index_name,
                'PRIMARY KEY' AS index_type
            FROM
                pragma_table_info('{table}') AS ti
            WHERE
                ti.pk > 0
        )
        SELECT
            NULL AS "database",
            NULL AS "schema",
            "table_name" AS "table",
            "column_name" AS "column",
            "index_name" AS "index",
            "index_type"
        FROM indexed_columns
        UNION ALL
        SELECT
            NULL AS "database",
            NULL AS "schema",
            table_name AS "table",
            column_name AS "column",
            index_name AS "index",
            index_type
        FROM primary_key_columns
    """,
    'mssql': """
        SELECT
            NULL AS [database],
            s.name AS [schema],
            t.name AS [table],
            c.name AS [column],
            i.name AS [index],
            CASE
                WHEN kc.type = 'PK' THEN 'PRIMARY KEY'
                ELSE 'INDEX'
            END AS [index_type],
            CASE
                WHEN i.type = 1 THEN CAST(1 AS BIT)
                ELSE CAST(0 AS BIT)
            END AS [clustered]
        FROM
            sys.schemas s WITH (NOLOCK)
        INNER JOIN sys.tables t WITH (NOLOCK)
            ON s.schema_id = t.schema_id
        INNER JOIN sys.indexes i WITH (NOLOCK)
            ON t.object_id = i.object_id
        INNER JOIN sys.index_columns ic WITH (NOLOCK)
            ON i.object_id = ic.object_id
            AND i.index_id = ic.index_id
        INNER JOIN sys.columns c WITH (NOLOCK)
            ON ic.object_id = c.object_id
            AND ic.column_id = c.column_id
        LEFT JOIN sys.key_constraints kc WITH (NOLOCK)
            ON kc.parent_object_id = i.object_id
            AND kc.type = 'PK'
            AND kc.name = i.name
        WHERE
            t.name IN ('{table}', '{table_trunc}')
            AND s.name = '{schema}'
            AND i.type IN (1, 2)
    """,
    'oracle': """
        SELECT
            NULL AS "database",
            ic.table_owner AS "schema",
            ic.table_name AS "table",
            ic.column_name AS "column",
            i.index_name AS "index",
            CASE
                WHEN c.constraint_type = 'P' THEN 'PRIMARY KEY'
                WHEN i.uniqueness = 'UNIQUE' THEN 'UNIQUE INDEX'
                ELSE 'INDEX'
            END AS index_type
        FROM
            all_ind_columns ic
        INNER JOIN all_indexes i
            ON ic.index_name = i.index_name
            AND ic.table_owner = i.owner
        LEFT JOIN all_constraints c
            ON i.index_name = c.constraint_name
            AND i.table_owner = c.owner
            AND c.constraint_type = 'P'
        WHERE ic.table_name IN (
            '{table}',
            '{table_trunc}',
            '{table_upper}',
            '{table_upper_trunc}'
        )
    """,
    'mysql': """
        SELECT
            TABLE_SCHEMA AS `database`,
            TABLE_SCHEMA AS `schema`,
            TABLE_NAME AS `table`,
            COLUMN_NAME AS `column`,
            INDEX_NAME AS `index`,
            CASE
                WHEN NON_UNIQUE = 0 THEN 'PRIMARY KEY'
                ELSE 'INDEX'
            END AS `index_type`
        FROM
            information_schema.STATISTICS
        WHERE
            TABLE_NAME IN ('{table}', '{table_trunc}')
    """,
    'mariadb': """
        SELECT
            TABLE_SCHEMA AS `database`,
            TABLE_SCHEMA AS `schema`,
            TABLE_NAME AS `table`,
            COLUMN_NAME AS `column`,
            INDEX_NAME AS `index`,
            CASE
                WHEN NON_UNIQUE = 0 THEN 'PRIMARY KEY'
                ELSE 'INDEX'
            END AS `index_type`
        FROM
            information_schema.STATISTICS
        WHERE
            TABLE_NAME IN ('{table}', '{table_trunc}')
    """,
}


def table_exists(
    table: str,
    connector: mrsm.connectors.sql.SQLConnector,
    schema: Optional[str] = None,
    debug: bool = False,
) -> bool:
    """Check if a table exists.

    Parameters
    ----------
    table: str:
        The name of the table in question.

    connector: mrsm.connectors.sql.SQLConnector
        The connector to the database which holds the table.

    schema: Optional[str], default None
        Optionally specify the table schema.
        Defaults to `connector.schema`.

    debug: bool, default False :
        Verbosity toggle.

    Returns
    -------
    A `bool` indicating whether or not the table exists on the database.
    """
    from meerschaum.connectors.sql._create_engine import import_sqlalchemy
    from meerschaum.connectors.sql._native_query import table_exists as native_table_exists
    schema = schema or connector.schema
    truncated_table_name = truncate_item_name(str(table), connector.flavor)
    ### Raw SQL through the Rust connector: no SQLAlchemy.
    exists = native_table_exists(connector, truncated_table_name, schema)
    if exists is not None:
        return exists
    sqlalchemy = import_sqlalchemy()
    insp = sqlalchemy.inspect(connector.engine)
    return insp.has_table(truncated_table_name, schema=schema)


def get_sqlalchemy_table(
    table: str,
    connector: Optional[mrsm.connectors.sql.SQLConnector] = None,
    schema: Optional[str] = None,
    refresh: bool = False,
    debug: bool = False,
) -> Union['sqlalchemy.Table', None]:
    """
    Construct a SQLAlchemy table from its name.

    Parameters
    ----------
    table: str
        The name of the table on the database. Does not need to be escaped.

    connector: Optional[meerschaum.connectors.sql.SQLConnector], default None:
        The connector to the database which holds the table. 

    schema: Optional[str], default None
        Specify on which schema the table resides.
        Defaults to the schema set in `connector`.

    refresh: bool, default False
        If `True`, rebuild the cached table object.

    debug: bool, default False:
        Verbosity toggle.

    Returns
    -------
    A `sqlalchemy.Table` object for the table.

    """
    if connector is None:
        from meerschaum import get_connector
        connector = get_connector('sql')

    if connector.flavor == 'duckdb':
        return None

    from meerschaum.connectors.sql.tables import get_tables
    from meerschaum.utils.packages import attempt_import
    from meerschaum.utils.warnings import warn
    if refresh:
        connector.metadata.clear()
    tables = get_tables(mrsm_instance=connector, debug=debug, create=False)
    from meerschaum.connectors.sql._create_engine import import_sqlalchemy
    sqlalchemy = import_sqlalchemy()
    truncated_table_name = truncate_item_name(str(table), connector.flavor)
    table_kwargs = {
        'autoload_with': connector.engine,
    }
    if schema:
        table_kwargs['schema'] = schema

    if refresh or truncated_table_name not in tables:
        try:
            tables[truncated_table_name] = sqlalchemy.Table(
                truncated_table_name,
                connector.metadata,
                **table_kwargs
            )
        except sqlalchemy.exc.NoSuchTableError:
            warn(f"Table '{truncated_table_name}' does not exist in '{connector}'.")
            return None
    return tables[truncated_table_name]


def _read_records(connectable: Any, query: str, debug: bool = False) -> List[Dict[str, Any]]:
    """The rows of `connectable.read(query)` as dictionaries (a pandas or a Polars result)."""
    df = connectable.read(query, debug=debug)
    if df is None:
        return []
    if hasattr(df, 'to_dicts'):
        return df.to_dicts()
    return df.to_dict(orient='records')


def get_table_cols_types(
    table: str,
    connectable: Union[
        'mrsm.connectors.sql.SQLConnector',
        'sqlalchemy.orm.session.Session',
        'sqlalchemy.engine.base.Engine'
    ],
    flavor: Optional[str] = None,
    schema: Optional[str] = None,
    database: Optional[str] = None,
    debug: bool = False,
) -> Dict[str, str]:
    """
    Return a dictionary mapping a table's columns to data types.
    This is useful for inspecting tables creating during a not-yet-committed session.

    NOTE: This may return incorrect columns if the schema is not explicitly stated.
        Use this function if you are confident the table name is unique or if you have
        and explicit schema.
        To use the configured schema, get the columns from `get_sqlalchemy_table()` instead.

    Parameters
    ----------
    table: str
        The name of the table (unquoted).

    connectable: Union[
        'mrsm.connectors.sql.SQLConnector',
        'sqlalchemy.orm.session.Session',
        'sqlalchemy.engine.base.Engine'
    ]
        The connection object used to fetch the columns and types.

    flavor: Optional[str], default None
        The database dialect flavor to use for the query.
        If omitted, default to `connectable.flavor`.

    schema: Optional[str], default None
        If provided, restrict the query to this schema.

    database: Optional[str]. default None
        If provided, restrict the query to this database.

    Returns
    -------
    A dictionary mapping column names to data types.
    """
    import textwrap
    from meerschaum.connectors import SQLConnector
    from meerschaum.connectors.sql._native_query import sql_text, uses_native
    flavor = flavor or getattr(connectable, 'flavor', None)
    if not flavor:
        raise ValueError("Please provide a database flavor.")
    if flavor == 'duckdb' and not isinstance(connectable, SQLConnector):
        raise ValueError("You must provide a SQLConnector when using DuckDB.")
    native = isinstance(connectable, SQLConnector) and uses_native(connectable)
    if flavor in NO_SCHEMA_FLAVORS:
        schema = None
    if schema is None:
        schema = DEFAULT_SCHEMA_FLAVORS.get(flavor, None)
    if flavor in ('sqlite', 'duckdb', 'oracle', 'geopackage'):
        database = None
    table_trunc = truncate_item_name(table, flavor=flavor)
    table_lower = table.lower()
    table_upper = table.upper()
    table_lower_trunc = truncate_item_name(table_lower, flavor=flavor)
    table_upper_trunc = truncate_item_name(table_upper, flavor=flavor)
    db_prefix = (
        "tempdb."
        if flavor == 'mssql' and table.startswith('#')
        else ""
    )

    def _esc(s: str) -> str:
        return s.replace("'", "''")

    cols_types_query = sql_text(
        connectable,
        textwrap.dedent(columns_types_queries.get(
            flavor,
            columns_types_queries['default']
        ).format(
            table=_esc(table),
            table_trunc=_esc(table_trunc),
            table_lower=_esc(table_lower),
            table_lower_trunc=_esc(table_lower_trunc),
            table_upper=_esc(table_upper),
            table_upper_trunc=_esc(table_upper_trunc),
            db_prefix=db_prefix,
        )).lstrip().rstrip()
    )

    cols = ['database', 'schema', 'table', 'column', 'type', 'numeric_precision', 'numeric_scale']
    result_cols_ix = dict(enumerate(cols))

    debug_kwargs = {'debug': debug} if isinstance(connectable, SQLConnector) else {}
    if not debug_kwargs and debug:
        dprint(cols_types_query)

    try:
        result_rows = (
            [
                row
                for row in connectable.execute(cols_types_query, **debug_kwargs).fetchall()
            ]
            if flavor != 'duckdb' or native
            else [
                tuple([doc[col] for col in cols])
                for doc in _read_records(connectable, cols_types_query, debug=debug)
            ]
        )
        cols_types_docs = [
            {
                result_cols_ix[i]: val
                for i, val in enumerate(row)
            }
            for row in result_rows
        ]
        cols_types_docs_filtered = [
            doc
            for doc in cols_types_docs
            if (
                (
                    not schema
                    or doc['schema'] == schema
                )
                and
                (
                    not database
                    or doc['database'] == database
                )
            )
        ]

        ### NOTE: This may return incorrect columns if the schema is not explicitly stated.
        if cols_types_docs and not cols_types_docs_filtered:
            cols_types_docs_filtered = cols_types_docs

        ### NOTE: Check for PostGIS GEOMETRY columns.
        geometry_cols_types = {}
        user_defined_cols = [
            doc
            for doc in cols_types_docs_filtered
            if str(doc.get('type', None)).upper() == 'USER-DEFINED'
        ]
        if user_defined_cols:
            geometry_cols_types.update(
                get_postgis_geo_columns_types(
                    connectable,
                    table,
                    schema=schema,
                    debug=debug,
                )
            )

        cols_types = {
            (
                doc['column']
                if flavor != 'oracle' else (
                    (
                        doc['column'].lower()
                        if (doc['column'].isupper() and doc['column'].replace('_', '').isalpha())
                        else doc['column']
                    )
                )
            ): doc['type'].upper() + (
                f'({precision},{scale})'
                if (
                    (precision := doc.get('numeric_precision', None))
                     and
                    (scale := doc.get('numeric_scale', None))
                )
                else ''
            )
            for doc in cols_types_docs_filtered
        }
        cols_types.update(geometry_cols_types)
        return cols_types
    except Exception as e:
        warn(f"Failed to fetch columns for table '{table}':\n{e}")
        return {}


def get_table_cols_indices(
    table: str,
    connectable: Union[
        'mrsm.connectors.sql.SQLConnector',
        'sqlalchemy.orm.session.Session',
        'sqlalchemy.engine.base.Engine'
    ],
    flavor: Optional[str] = None,
    schema: Optional[str] = None,
    database: Optional[str] = None,
    debug: bool = False,
) -> Dict[str, List[str]]:
    """
    Return a dictionary mapping a table's columns to lists of indices.
    This is useful for inspecting tables creating during a not-yet-committed session.

    NOTE: This may return incorrect columns if the schema is not explicitly stated.
        Use this function if you are confident the table name is unique or if you have
        and explicit schema.
        To use the configured schema, get the columns from `get_sqlalchemy_table()` instead.

    Parameters
    ----------
    table: str
        The name of the table (unquoted).

    connectable: Union[
        'mrsm.connectors.sql.SQLConnector',
        'sqlalchemy.orm.session.Session',
        'sqlalchemy.engine.base.Engine'
    ]
        The connection object used to fetch the columns and types.

    flavor: Optional[str], default None
        The database dialect flavor to use for the query.
        If omitted, default to `connectable.flavor`.

    schema: Optional[str], default None
        If provided, restrict the query to this schema.

    database: Optional[str]. default None
        If provided, restrict the query to this database.

    Returns
    -------
    A dictionary mapping column names to a list of indices.
    """
    import textwrap
    from collections import defaultdict
    from meerschaum.connectors import SQLConnector
    from meerschaum.connectors.sql._native_query import sql_text, uses_native
    flavor = flavor or getattr(connectable, 'flavor', None)
    if not flavor:
        raise ValueError("Please provide a database flavor.")
    if flavor == 'duckdb' and not isinstance(connectable, SQLConnector):
        raise ValueError("You must provide a SQLConnector when using DuckDB.")
    native = isinstance(connectable, SQLConnector) and uses_native(connectable)
    if flavor in NO_SCHEMA_FLAVORS:
        schema = None
    if schema is None:
        schema = DEFAULT_SCHEMA_FLAVORS.get(flavor, None)
    if flavor in ('sqlite', 'duckdb', 'oracle', 'geopackage'):
        database = None
    table_trunc = truncate_item_name(table, flavor=flavor)
    table_lower = table.lower()
    table_upper = table.upper()
    table_lower_trunc = truncate_item_name(table_lower, flavor=flavor)
    table_upper_trunc = truncate_item_name(table_upper, flavor=flavor)
    db_prefix = (
        "tempdb."
        if flavor == 'mssql' and table.startswith('#')
        else ""
    )

    def _esc(s: str) -> str:
        return s.replace("'", "''")

    cols_indices_query = sql_text(
        connectable,
        textwrap.dedent(columns_indices_queries.get(
            flavor,
            columns_indices_queries['default']
        ).format(
            table=_esc(table),
            table_trunc=_esc(table_trunc),
            table_lower=_esc(table_lower),
            table_lower_trunc=_esc(table_lower_trunc),
            table_upper=_esc(table_upper),
            table_upper_trunc=_esc(table_upper_trunc),
            db_prefix=db_prefix,
            schema=_esc(schema) if schema else schema,
        )).lstrip().rstrip()
    )

    cols = ['database', 'schema', 'table', 'column', 'index', 'index_type']
    if flavor == 'mssql':
        cols.append('clustered')
    result_cols_ix = dict(enumerate(cols))

    debug_kwargs = {'debug': debug} if isinstance(connectable, SQLConnector) else {}
    if not debug_kwargs and debug:
        dprint(cols_indices_query)

    try:
        result_rows = (
            [
                row
                for row in connectable.execute(cols_indices_query, **debug_kwargs).fetchall()
            ]
            if flavor != 'duckdb' or native
            else [
                tuple([doc[col] for col in cols])
                for doc in _read_records(connectable, cols_indices_query, debug=debug)
            ]
        )
        cols_types_docs = [
            {
                result_cols_ix[i]: val
                for i, val in enumerate(row)
            }
            for row in result_rows
        ]
        cols_types_docs_filtered = [
            doc
            for doc in cols_types_docs
            if (
                (
                    not schema
                    or doc['schema'] == schema
                )
                and
                (
                    not database
                    or doc['database'] == database
                )
            )
        ]
        ### NOTE: This may return incorrect columns if the schema is not explicitly stated.
        if cols_types_docs and not cols_types_docs_filtered:
            cols_types_docs_filtered = cols_types_docs

        cols_indices = defaultdict(lambda: [])
        for doc in cols_types_docs_filtered:
            col = (
                doc['column']
                if flavor != 'oracle'
                else (
                    doc['column'].lower()
                    if (doc['column'].isupper() and doc['column'].replace('_', '').isalpha())
                    else doc['column']
                )
            )
            index_doc = {
                'name': doc.get('index', None),
                'type': doc.get('index_type', None)
            }
            if flavor == 'mssql':
                index_doc['clustered'] = doc.get('clustered', None)
            cols_indices[col].append(index_doc)

        return dict(cols_indices)
    except Exception as e:
        warn(f"Failed to fetch columns for table '{table}':\n{e}")
        return {}


def get_postgis_geo_columns_types(
    connectable: Union[
        'mrsm.connectors.sql.SQLConnector',
        'sqlalchemy.orm.session.Session',
        'sqlalchemy.engine.base.Engine'
    ],
    table: str,
    schema: Optional[str] = 'public',
    debug: bool = False,
) -> Dict[str, str]:
    """
    Return a dictionary mapping PostGIS geometry column names to geometry types.

    Parameters
    ----------
    connectable: Union[SQLConnector, sqlalchemy.orm.session.Session, sqlalchemy.engine.base.Engine]
        The SQLConnector, Session, or Engine.

    table: str
        The table's name.

    schema: Optional[str], default 'public'
        The schema to use for the fully qualified table name.

    Returns
    -------
    A dictionary mapping column names to geometry types.
    """
    from meerschaum.connectors.sql._native_query import sql_text

    clean(table)
    clean(str(schema))
    query = sql_text(connectable, _core.postgis_geo_columns_types_query(table, schema))
    debug_kwargs = {'debug': debug} if isinstance(connectable, mrsm.connectors.SQLConnector) else {}
    result_rows = [
        row
        for row in connectable.execute(query, **debug_kwargs).fetchall()
    ]
    cols_type_tuples = {
        row[0]: (
            row[1], # func
            row[2], # type
            (
                row[3]
                if row[3]
                else 0
            ) # srid
        )
        for row in result_rows
    }

    geometry_cols_types = {
        col: (
            f"{func}({typ.upper()}, {srid})"
            if srid
            else (
                func
                + (
                    f'({typ.upper()})'
                    if typ.upper() not in ('GEOMETRY', 'GEOGRAPHY')
                    else ''
                )
            )
        )
        for col, (func, typ, srid) in cols_type_tuples.items()
    }
    return geometry_cols_types
