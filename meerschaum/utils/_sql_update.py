"""Build flavor-specific updates and upserts, including replacements for null index values."""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.utils.dtypes._db_types import PD_TO_DB_DTYPES_FLAVORS
from meerschaum.utils.dtypes.sql import TIMEZONE_NAIVE_FLAVORS
from meerschaum.utils.typing import Dict, Iterable, List, Optional, Union
from ._sql_dateadd import dateadd_str
from ._sql_identifiers import sql_item_name
from ._sql_reflection import get_table_cols_types

UPDATE_QUERIES = {
    'default': """
        UPDATE {target_table_name} AS f
        {sets_subquery_none}
        FROM {target_table_name} AS t
        INNER JOIN (SELECT {patch_cols_str} FROM {patch_table_name}) AS p
            ON
                {and_subquery_t}
        WHERE
            {and_subquery_f}
            AND
            {date_bounds_subquery}
    """,
    'timescaledb-upsert': """
        INSERT INTO {target_table_name} ({patch_cols_str})
        SELECT {patch_cols_str}
        FROM {patch_table_name}
        ON CONFLICT ({join_cols_str}) DO {update_or_nothing} {sets_subquery_none_excluded}
    """,
    'timescaledb-ha-upsert': """
        INSERT INTO {target_table_name} ({patch_cols_str})
        SELECT {patch_cols_str}
        FROM {patch_table_name}
        ON CONFLICT ({join_cols_str}) DO {update_or_nothing} {sets_subquery_none_excluded}
    """,
    'postgresql-upsert': """
        INSERT INTO {target_table_name} ({patch_cols_str})
        SELECT {patch_cols_str}
        FROM {patch_table_name}
        ON CONFLICT ({join_cols_str}) DO {update_or_nothing} {sets_subquery_none_excluded}
    """,
    'postgis-upsert': """
        INSERT INTO {target_table_name} ({patch_cols_str})
        SELECT {patch_cols_str}
        FROM {patch_table_name}
        ON CONFLICT ({join_cols_str}) DO {update_or_nothing} {sets_subquery_none_excluded}
    """,
    'citus-upsert': """
        INSERT INTO {target_table_name} ({patch_cols_str})
        SELECT {patch_cols_str}
        FROM {patch_table_name}
        ON CONFLICT ({join_cols_str}) DO {update_or_nothing} {sets_subquery_none_excluded}
    """,
    'cockroachdb-upsert': """
        INSERT INTO {target_table_name} ({patch_cols_str})
        SELECT {patch_cols_str}
        FROM {patch_table_name}
        ON CONFLICT ({join_cols_str}) DO {update_or_nothing} {sets_subquery_none_excluded}
    """,
    'mysql': """
        UPDATE {target_table_name} AS f
        JOIN (SELECT {patch_cols_str} FROM {patch_table_name}) AS p
        ON
            {and_subquery_f}
        {sets_subquery_f}
        WHERE
            {date_bounds_subquery}
    """,
    'mysql-upsert': """
        INSERT {ignore}INTO {target_table_name} ({patch_cols_str})
        SELECT {patch_cols_str}
        FROM {patch_table_name}
        {on_duplicate_key_update}
            {cols_equal_values}
    """,
    'mariadb': """
        UPDATE {target_table_name} AS f
        JOIN (SELECT {patch_cols_str} FROM {patch_table_name}) AS p
        ON
            {and_subquery_f}
        {sets_subquery_f}
        WHERE
            {date_bounds_subquery}
    """,
    'mariadb-upsert': """
        INSERT {ignore}INTO {target_table_name} ({patch_cols_str})
        SELECT {patch_cols_str}
        FROM {patch_table_name}
        {on_duplicate_key_update}
            {cols_equal_values}
    """,
    'mssql': """
        {with_temp_date_bounds}
        MERGE {target_table_name} f
            USING (SELECT {patch_cols_str} FROM {patch_table_name}) p
            ON
                {and_subquery_f}
            AND
                {date_bounds_subquery}
        WHEN MATCHED THEN
            UPDATE
            {sets_subquery_none};
    """,
    'mssql-upsert': [
        "{identity_insert_on}",
        """
        {with_temp_date_bounds}
        MERGE {target_table_name} f
            USING (SELECT {patch_cols_str} FROM {patch_table_name}) p
            ON
                {and_subquery_f}
            AND
                {date_bounds_subquery}{when_matched_update_sets_subquery_none}
        WHEN NOT MATCHED THEN
            INSERT ({patch_cols_str})
            VALUES ({patch_cols_prefixed_str});
        """,
        "{identity_insert_off}",
    ],
    'oracle': """
        MERGE INTO {target_table_name} f
            USING (SELECT {patch_cols_str} FROM {patch_table_name}) p
            ON (
                {and_subquery_f}
                AND
                {date_bounds_subquery}
            )
            WHEN MATCHED THEN
                UPDATE
                {sets_subquery_none}
    """,
    'oracle-upsert': """
        MERGE INTO {target_table_name} f
            USING (SELECT {patch_cols_str} FROM {patch_table_name}) p
            ON (
                {and_subquery_f}
                AND
                {date_bounds_subquery}
            ){when_matched_update_sets_subquery_none}
            WHEN NOT MATCHED THEN
                INSERT ({patch_cols_str})
                VALUES ({patch_cols_prefixed_str})
    """,
    'sqlite-upsert': """
        INSERT INTO {target_table_name} ({patch_cols_str})
        SELECT {patch_cols_str}
        FROM {patch_table_name}
        WHERE true
        ON CONFLICT ({join_cols_str}) DO {update_or_nothing} {sets_subquery_none_excluded}
    """,
    'sqlite_delete_insert': [
        """
        DELETE FROM {target_table_name} AS f
        WHERE ROWID IN (
            SELECT t.ROWID
            FROM {target_table_name} AS t
            INNER JOIN (SELECT * FROM {patch_table_name}) AS p
                ON {and_subquery_t}
        );
        """,
        """
        INSERT INTO {target_table_name} AS f
        SELECT {patch_cols_str} FROM {patch_table_name} AS p
        """,
    ],
    'geopackage-upsert': """
        INSERT INTO {target_table_name} ({patch_cols_str})
        SELECT {patch_cols_str}
        FROM {patch_table_name}
        WHERE true
        ON CONFLICT ({join_cols_str}) DO {update_or_nothing} {sets_subquery_none_excluded}
    """,
}



def get_update_queries(
    target: str,
    patch: str,
    connectable: Union[
        mrsm.connectors.sql.SQLConnector,
        'sqlalchemy.orm.session.Session'
    ],
    join_cols: Iterable[str],
    flavor: Optional[str] = None,
    upsert: bool = False,
    datetime_col: Optional[str] = None,
    schema: Optional[str] = None,
    patch_schema: Optional[str] = None,
    target_cols_types: Optional[Dict[str, str]] = None,
    patch_cols_types: Optional[Dict[str, str]] = None,
    identity_insert: bool = False,
    null_indices: bool = True,
    cast_columns: bool = True,
    debug: bool = False,
) -> List[str]:
    """
    Build a list of `MERGE`, `UPDATE`, `DELETE`/`INSERT` queries to apply a patch to target table.

    Parameters
    ----------
    target: str
        The name of the target table.

    patch: str
        The name of the patch table. This should have the same shape as the target.

    connectable: Union[meerschaum.connectors.sql.SQLConnector, sqlalchemy.orm.session.Session]
        The `SQLConnector` or SQLAlchemy session which will later execute the queries.

    join_cols: List[str]
        The columns to use to join the patch to the target.

    flavor: Optional[str], default None
        If using a SQLAlchemy session, provide the expected database flavor.

    upsert: bool, default False
        If `True`, return an upsert query rather than an update.

    datetime_col: Optional[str], default None
        If provided, bound the join query using this column as the datetime index.
        This must be present on both tables.

    schema: Optional[str], default None
        If provided, use this schema when quoting the target table.
        Defaults to `connector.schema`.

    patch_schema: Optional[str], default None
        If provided, use this schema when quoting the patch table.
        Defaults to `schema`.

    target_cols_types: Optional[Dict[str, Any]], default None
        If provided, use these as the columns-types dictionary for the target table.
        Default will infer from the database context.

    patch_cols_types: Optional[Dict[str, Any]], default None
        If provided, use these as the columns-types dictionary for the target table.
        Default will infer from the database context.

    identity_insert: bool, default False
        If `True`, include `SET IDENTITY_INSERT` queries before and after the update queries.
        Only applies for MSSQL upserts.

    null_indices: bool, default True
        If `False`, do not coalesce index columns before joining.

    cast_columns: bool, default True
        If `False`, do not cast update columns to the target table types.

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    A list of query strings to perform the update operation.
    """
    import textwrap
    from meerschaum.connectors import SQLConnector
    from meerschaum.utils.debug import dprint
    from meerschaum.utils.dtypes import are_dtypes_equal
    from meerschaum.utils.dtypes.sql import DB_FLAVORS_CAST_DTYPES, get_pd_type_from_db_type
    flavor = flavor or getattr(connectable, 'flavor', None)
    if not flavor:
        raise ValueError("Provide a flavor if using a SQLAlchemy session.")
    if (
        flavor in ('sqlite', 'geopackage')
        and isinstance(connectable, SQLConnector)
        and connectable.db_version < '3.33.0'
    ):
        flavor = 'sqlite_delete_insert'
    flavor_key = (f'{flavor}-upsert' if upsert else flavor)
    base_queries = UPDATE_QUERIES.get(
        flavor_key,
        UPDATE_QUERIES['default']
    )
    if not isinstance(base_queries, list):
        base_queries = [base_queries]
    schema = schema or (connectable.schema if isinstance(connectable, SQLConnector) else None)
    patch_schema = patch_schema or schema
    target_table_columns = get_table_cols_types(
        target,
        connectable,
        flavor=flavor,
        schema=schema,
        debug=debug,
    ) if not target_cols_types else target_cols_types
    patch_table_columns = get_table_cols_types(
        patch,
        connectable,
        flavor=flavor,
        schema=patch_schema,
        debug=debug,
    ) if not patch_cols_types else patch_cols_types

    patch_cols_str = ', '.join(
        [
            sql_item_name(col, flavor)
            for col in patch_table_columns
        ]
    )
    patch_cols_prefixed_str = ', '.join(
        [
            'p.' + sql_item_name(col, flavor)
            for col in patch_table_columns
        ]
    )

    join_cols_str = ', '.join(
        [
            sql_item_name(col, flavor)
            for col in join_cols
        ]
    )

    value_cols = []
    join_cols_types = []
    if debug:
        dprint("target_table_columns:")
        mrsm.pprint(target_table_columns)
    for c_name, c_type in target_table_columns.items():
        if c_name not in patch_table_columns:
            continue
        if flavor in DB_FLAVORS_CAST_DTYPES:
            c_type = DB_FLAVORS_CAST_DTYPES[flavor].get(c_type.upper(), c_type)
        (
            join_cols_types
            if c_name in join_cols
            else value_cols
        ).append((c_name, c_type))
    if debug:
        dprint(f"value_cols: {value_cols}")

    if not join_cols_types:
        return []
    if not value_cols and not upsert:
        return []

    coalesce_join_cols_str = ', '.join(
        [
            (
                (
                    'COALESCE('
                    + sql_item_name(c_name, flavor)
                    + ', '
                    + get_null_replacement(c_type, flavor)
                    + ')'
                )
                if null_indices
                else sql_item_name(c_name, flavor)
            )
            for c_name, c_type in join_cols_types
        ]
    )

    update_or_nothing = ('UPDATE' if value_cols else 'NOTHING')

    def sets_subquery(l_prefix: str, r_prefix: str):
        if not value_cols:
            return ''

        utc_value_cols = {
            c_name
            for c_name, c_type in value_cols
            if ('utc' in get_pd_type_from_db_type(c_type).lower())
        } if flavor not in TIMEZONE_NAIVE_FLAVORS else set()

        cast_func_cols = {
            c_name: (
                ('', '', '')
                if not cast_columns or (
                    flavor == 'oracle'
                    and are_dtypes_equal(get_pd_type_from_db_type(c_type), 'bytes')
                )
                else (
                    ('CAST(', f" AS {c_type.replace('_', ' ')}", ')' + (
                        " AT TIME ZONE 'UTC'"
                        if c_name in utc_value_cols
                        else ''
                    ))
                    if flavor not in ('sqlite', 'geopackage')
                    else ('', '', '')
                )
            )
            for c_name, c_type in value_cols
        }
        return 'SET ' + ',\n'.join([
            (
                l_prefix + sql_item_name(c_name, flavor, None)
                + ' = '
                + cast_func_cols[c_name][0]
                + r_prefix + sql_item_name(c_name, flavor, None)
                + cast_func_cols[c_name][1]
                + cast_func_cols[c_name][2]
            ) for c_name, c_type in value_cols
        ])

    def and_subquery(l_prefix: str, r_prefix: str):
        return '\n            AND\n                '.join([
            (
                (
                    "COALESCE("
                    + l_prefix
                    + sql_item_name(c_name, flavor, None)
                    + ", "
                    + get_null_replacement(c_type, flavor)
                    + ")"
                    + '\n                =\n                '
                    + "COALESCE("
                    + r_prefix
                    + sql_item_name(c_name, flavor, None)
                    + ", "
                    + get_null_replacement(c_type, flavor)
                    + ")"
                )
                if null_indices
                else (
                    l_prefix
                    + sql_item_name(c_name, flavor, None)
                    + ' = '
                    + r_prefix
                    + sql_item_name(c_name, flavor, None)
                )
            ) for c_name, c_type in join_cols_types
        ])

    skip_query_val = ""
    target_table_name = sql_item_name(target, flavor, schema)
    patch_table_name = sql_item_name(patch, flavor, patch_schema)
    dt_col_name = sql_item_name(datetime_col, flavor, None) if datetime_col else None
    date_bounds_table = patch_table_name if flavor != 'mssql' else '[date_bounds]'
    min_dt_col_name = f"MIN({dt_col_name})" if flavor != 'mssql' else '[Min_dt]'
    max_dt_col_name = f"MAX({dt_col_name})" if flavor != 'mssql' else '[Max_dt]'
    date_bounds_subquery = (
        f"""f.{dt_col_name} >= (SELECT {min_dt_col_name} FROM {date_bounds_table})
            AND
                f.{dt_col_name} <= (SELECT {max_dt_col_name} FROM {date_bounds_table})"""
        if datetime_col
        else "1 = 1"
    )
    with_temp_date_bounds = f"""WITH [date_bounds] AS (
        SELECT MIN({dt_col_name}) AS {min_dt_col_name}, MAX({dt_col_name}) AS {max_dt_col_name}
        FROM {patch_table_name}
    )""" if datetime_col else ""
    identity_insert_on = (
        f"SET IDENTITY_INSERT {target_table_name} ON"
        if identity_insert
        else skip_query_val
    )
    identity_insert_off = (
        f"SET IDENTITY_INSERT {target_table_name} OFF"
        if identity_insert
        else skip_query_val
    )

    ### NOTE: MSSQL upserts must exclude the update portion if only upserting indices.
    when_matched_update_sets_subquery_none = "" if not value_cols else (
        "\n        WHEN MATCHED THEN\n"
        f"            UPDATE {sets_subquery('', 'p.')}"
    )

    cols_equal_values = '\n,'.join(
        [
            f"{sql_item_name(c_name, flavor)} = VALUES({sql_item_name(c_name, flavor)})"
            for c_name, c_type in value_cols
        ]
    )
    on_duplicate_key_update = (
        "ON DUPLICATE KEY UPDATE"
        if value_cols
        else ""
    )
    ignore = "IGNORE " if not value_cols else ""

    formatted_queries = [
        textwrap.dedent(base_query.format(
            sets_subquery_none=sets_subquery('', 'p.'),
            sets_subquery_none_excluded=sets_subquery('', 'EXCLUDED.'),
            sets_subquery_f=sets_subquery('f.', 'p.'),
            and_subquery_f=and_subquery('p.', 'f.'),
            and_subquery_t=and_subquery('p.', 't.'),
            target_table_name=target_table_name,
            patch_table_name=patch_table_name,
            patch_cols_str=patch_cols_str,
            patch_cols_prefixed_str=patch_cols_prefixed_str,
            date_bounds_subquery=date_bounds_subquery,
            join_cols_str=join_cols_str,
            coalesce_join_cols_str=coalesce_join_cols_str,
            update_or_nothing=update_or_nothing,
            when_matched_update_sets_subquery_none=when_matched_update_sets_subquery_none,
            cols_equal_values=cols_equal_values,
            on_duplicate_key_update=on_duplicate_key_update,
            ignore=ignore,
            with_temp_date_bounds=with_temp_date_bounds,
            identity_insert_on=identity_insert_on,
            identity_insert_off=identity_insert_off,
        )).lstrip().rstrip()
        for base_query in base_queries
    ]

    ### NOTE: Allow for skipping some queries.
    return [query for query in formatted_queries if query]



def get_null_replacement(typ: str, flavor: str) -> str:
    """
    Return a value that may temporarily be used in place of NULL for this type.

    Parameters
    ----------
    typ: str
        The typ to be converted to NULL.

    flavor: str
        The database flavor for which this value will be used.

    Returns
    -------
    A value which may stand in place of NULL for this type.
    `'None'` is returned if a value cannot be determined.
    """
    from meerschaum.utils.dtypes.sql import DB_FLAVORS_CAST_DTYPES
    if 'geometry' in typ.lower():
        return "'010100000000008058346FCDC100008058346FCDC1'"
    if 'int' in typ.lower() or typ.lower() in ('numeric', 'number'):
        return '-987654321'
    if 'bool' in typ.lower() or typ.lower() == 'bit':
        bool_typ = (
            PD_TO_DB_DTYPES_FLAVORS
            .get('bool', {})
            .get(flavor, PD_TO_DB_DTYPES_FLAVORS['bool']['default'])
        )
        if flavor in DB_FLAVORS_CAST_DTYPES:
            bool_typ = DB_FLAVORS_CAST_DTYPES[flavor].get(bool_typ, bool_typ)
        val_to_cast = (
            -987654321
            if flavor in ('mysql', 'mariadb')
            else 0
        )
        return f'CAST({val_to_cast} AS {bool_typ})'
    if 'time' in typ.lower() or 'date' in typ.lower():
        db_type = typ if typ.isupper() else None
        return dateadd_str(flavor=flavor, begin='1900-01-01', db_type=db_type)
    if 'float' in typ.lower() or 'double' in typ.lower() or typ.lower() in ('decimal',):
        return '-987654321.0'
    if flavor == 'oracle' and typ.lower().split('(', maxsplit=1)[0] == 'char':
        return "'-987654321'"
    if flavor == 'oracle' and typ.lower() in ('blob', 'bytes'):
        return '00'
    if typ.lower() in ('uniqueidentifier', 'guid', 'uuid'):
        magic_val = 'DEADBEEF-ABBA-BABE-CAFE-DECAFC0FFEE5'
        if flavor == 'mssql':
            return f"CAST('{magic_val}' AS UNIQUEIDENTIFIER)"
        return f"'{magic_val}'"
    return ('n' if flavor == 'oracle' else '') + "'-987654321'"
