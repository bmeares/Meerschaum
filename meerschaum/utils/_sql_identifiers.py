"""Validate, quote and truncate SQL identifiers for each database flavor."""

from __future__ import annotations

from meerschaum import _core
from meerschaum.utils.typing import Optional

max_name_lens = {
    'default'       : 64,
    'mssql'         : 128,
    'oracle'        : 30,
    'postgresql'    : 64,
    'postgis'       : 64,
    'timescaledb'   : 64,
    'timescaledb-ha': 64,
    'citus'         : 64,
    'cockroachdb'   : 64,
    'sqlite'        : 1024,
    'geopackage'    : 1024,
    'mysql'         : 64,
    'mariadb'       : 64,
}


table_wrappers = {
    'default'       : ('"', '"'),
    'timescaledb'   : ('"', '"'),
    'timescaledb-ha': ('"', '"'),
    'citus'         : ('"', '"'),
    'duckdb'        : ('"', '"'),
    'postgresql'    : ('"', '"'),
    'postgis'       : ('"', '"'),
    'sqlite'        : ('"', '"'),
    'geopackage'    : ('"', '"'),
    'mysql'         : ('`', '`'),
    'mariadb'       : ('`', '`'),
    'mssql'         : ('[', ']'),
    'cockroachdb'   : ('"', '"'),
    'oracle'        : ('"', '"'),
}


def clean(substring: str) -> None:
    """
    Ensure a substring is clean enough to be inserted into a SQL query.
    Raises an exception when banned words are used.
    """
    from meerschaum.utils.warnings import error
    banned_symbols = [
        ';', '--', 'drop ', '/*', '*/',
        'union ', 'exec ', 'execute ',
        'insert ', 'update ', 'delete ',
        'create ', 'alter ', 'truncate ',
    ]
    for symbol in banned_symbols:
        if symbol in str(substring).lower():
            error(f"Invalid string: '{substring}'")


def sql_item_name(item: str, flavor: str, schema: Optional[str] = None) -> str:
    """
    Parse SQL items depending on the flavor.

    Parameters
    ----------
    item: str
        The database item (table, view, etc.) in need of quotes.
        
    flavor: str
        The database flavor (`'postgresql'`, `'mssql'`, `'sqllite'`, etc.).

    schema: Optional[str], default None
        If provided, prefix the table name with the schema.

    Returns
    -------
    A `str` which contains the input `item` wrapped in the corresponding escape characters.
    
    Examples
    --------
    >>> sql_item_name('table', 'sqlite')
    '"table"'
    >>> sql_item_name('table', 'mssql')
    "[table]"
    >>> sql_item_name('table', 'postgresql', schema='abc')
    '"abc"."table"'

    """
    _rust = _core.sql_item_name
    return _rust(item, flavor, schema)


def pg_capital(s: str, quote_capitals: bool = True) -> str:
    """
    If string contains a capital letter, wrap it in double quotes.
    
    Parameters
    ----------
    s: str
        The string to be escaped.

    quote_capitals: bool, default True
        If `False`, do not quote strings with contain only a mix of capital and lower-case letters.

    Returns
    -------
    The input string wrapped in quotes only if it needs them.

    Examples
    --------
    >>> pg_capital("My Table")
    '"My Table"'
    >>> pg_capital('my_table')
    'my_table'

    """
    if s.startswith('"') and s.endswith('"'):
        return s

    s = s.replace('"', '')

    needs_quotes = s.startswith('_')
    if not needs_quotes:
        for c in s:
            if c == '_':
                continue

            if not c.isalnum() or (quote_capitals and c.isupper()):
                needs_quotes = True
                break

    if needs_quotes:
        return '"' + s + '"'

    return s


def oracle_capital(s: str) -> str:
    """
    Capitalize the string of an item on an Oracle database.
    """
    return s


def truncate_item_name(item: str, flavor: str) -> str:
    """
    Truncate item names to stay within the database flavor's character limit.

    Parameters
    ----------
    item: str
        The database item being referenced. This string is the "canonical" name internally.

    flavor: str
        The flavor of the database on which `item` resides.

    Returns
    -------
    The truncated string.
    """
    from meerschaum.utils.misc import truncate_string_sections
    return truncate_string_sections(
        item, max_len=max_name_lens.get(flavor, max_name_lens['default'])
    )
