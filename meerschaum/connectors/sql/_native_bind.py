"""Compile SQLAlchemy statements and bind named, positional and container parameters for Rust."""

from __future__ import annotations

import re
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

from ._native_errors import ProgrammingError

_PG_FAMILY = {'postgresql', 'postgis', 'timescaledb', 'timescaledb-ha', 'citus', 'cockroachdb'}
_QMARK_FLAVORS = {'sqlite', 'geopackage', 'mysql', 'mariadb'}


#: SQLAlchemy `text()`'s bind parameters (`TextClause._bind_params_regex`).
_BIND_RE = re.compile(r"(?<![:\w\x5c]):(\w+)(?!:)", re.UNICODE)
#: SQLAlchemy `text()`'s escaped colons (`\:name` is the literal `:name`).
_ESCAPED_COLON_RE = re.compile(r"\x5c(:[\w\$]*)(?![:\w\$])", re.UNICODE)
#: psycopg / PyMySQL named markers (`%(name)s`).
_PYFORMAT_RE = re.compile(r"%\((\w+)\)s")


def _placeholder(flavor: str, n: int) -> str:
    """The flavor's `n`-th (1-based) positional placeholder."""
    if flavor in _QMARK_FLAVORS:
        return '?'
    if flavor == 'mssql':
        return f'@P{n}'
    if flavor == 'oracle':
        return f':{n}'
    return f'${n}'


def _pg_literal(value: str, flavor: str) -> str:
    """
    An untyped PostgreSQL string literal for `value`: psycopg sends `str` parameters without a
    type, so PostgreSQL casts them to what the statement needs (`ts > :begin` with
    `'2024-01-01'`); the Rust driver binds typed values, so text inlines as a dollar-quoted
    literal (whose tag never occurs in the value) instead.
    """
    if flavor == 'cockroachdb':
        return "'" + value.replace("'", "''") + "'"
    tag = 'mrsm'
    while f'${tag}$' in value:
        tag += '_'
    return f'${tag}${value}${tag}$'


def _inline_as_literal(value: Any, flavor: str) -> bool:
    """Whether a parameter value inlines as an untyped literal (PostgreSQL text-like values)."""
    if flavor not in _PG_FAMILY:
        return False
    if isinstance(value, str):
        return True
    import decimal
    import uuid
    return isinstance(value, (decimal.Decimal, uuid.UUID))


def _pg_item(value: Any, flavor: str) -> Optional[str]:
    """
    One element of a list or tuple parameter as psycopg2 renders it (the driver of 4.x), or
    `None` for a value psycopg2 does not adapt (a dict, a set, ...).
    """
    import datetime
    import decimal
    import math
    import uuid
    if value is None:
        return 'NULL'
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, int):
        text = str(value)
        return ' ' + text if text.startswith('-') else text
    if isinstance(value, float):
        if math.isnan(value):
            return "'NaN'::float"
        if math.isinf(value):
            return "'Infinity'::float" if value > 0 else "'-Infinity'::float"
        text = repr(value)
        return ' ' + text if text.startswith('-') else text
    if isinstance(value, decimal.Decimal):
        if not value.is_finite():
            return "'NaN'::numeric"
        text = str(value)
        return ' ' + text if text.startswith('-') else text
    if isinstance(value, str):
        return _pg_literal(value, flavor)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "'\\x" + bytes(value).hex() + "'::bytea"
    if isinstance(value, datetime.datetime):
        aware = value.tzinfo is not None and value.utcoffset() is not None
        return f"'{value.isoformat()}'::" + ('timestamptz' if aware else 'timestamp')
    if isinstance(value, datetime.date):
        return f"'{value.isoformat()}'::date"
    if isinstance(value, datetime.time):
        aware = value.tzinfo is not None and value.utcoffset() is not None
        return f"'{value.isoformat()}'::" + ('timetz' if aware else 'time')
    if isinstance(value, datetime.timedelta):
        return "'%d days %d.%06d seconds'::interval" % (
            value.days, value.seconds, value.microseconds,
        )
    if isinstance(value, uuid.UUID):
        return f"'{value}'::uuid"
    if isinstance(value, tuple):
        return _pg_sequence(value, flavor)
    if isinstance(value, list):
        return _pg_list(value, flavor, top=False)
    if type(value).__module__.startswith('numpy') and hasattr(value, 'item'):
        item = value.item()
        if item is not value and not type(item).__module__.startswith('numpy'):
            return _pg_item(item, flavor)
    return None


def _pg_list(value: List[Any], flavor: str, top: bool = True) -> Optional[str]:
    """
    A list parameter as psycopg2 renders it: `ARRAY[...]` (a nested list is `[...]` inside it),
    `'{}'` when empty and `'{NULL,...}'` when every element is `None` (both untyped, so they take
    the type the statement needs, `= ANY(:ids)` against any column).
    """
    if not value:
        return "'{}'"
    items = []
    for element in value:
        item = _pg_item(element, flavor)
        if item is None:
            return None
        items.append(item)
    if all(element is None for element in value):
        return "'{" + ','.join('NULL' for _ in value) + "}'"
    body = '[' + ','.join(items) + ']'
    return 'ARRAY' + body if top else body


def _pg_sequence(value: Tuple[Any, ...], flavor: str) -> Optional[str]:
    """A tuple parameter as psycopg2 renders it: `(a, b)` (a row, or the list of `IN :x`)."""
    items = []
    for element in value:
        item = _pg_item(element, flavor)
        if item is None:
            return None
        items.append(item)
    return '(' + ', '.join(items) + ')'


def _container_sql(value: Any, flavor: str, out: List[Any]) -> Optional[str]:
    """
    The SQL standing for a list or tuple parameter where the 4.x driver expanded it, or `None`
    to bind it as one value:

    - PostgreSQL family: psycopg2's text (`ARRAY[1,2]`, `'{}'`, `(1, 2)`), so that a list of
      scalars is an array of the element type psycopg2 gave it (`id = ANY(:ids)`, an insert into
      an array column) and a tuple a row (`id IN :ids`). A list holding a dict (or another value
      psycopg2 does not adapt) binds as before (JSON).
    - MySQL / MariaDB: `(?, ?)` with each element bound, as PyMySQL / mysqlclient expanded a list
      or tuple (`id IN :ids`).
    - DuckDB: a list or tuple is a `[...]` list and a dict a `{'key': ...}` struct, each element
      bound, as the `duckdb` package bound them (`id IN :ids`, a `LIST` / `STRUCT` value).
    """
    if flavor == 'duckdb':
        return _duckdb_container(value, flavor, out)
    if not isinstance(value, (list, tuple)):
        return None
    if flavor in _PG_FAMILY:
        if isinstance(value, list):
            return _pg_list(value, flavor)
        return _pg_sequence(value, flavor)
    if flavor in ('mysql', 'mariadb'):
        if any(isinstance(element, (list, tuple, dict, set)) for element in value):
            return None
        pieces = []
        for element in value:
            out.append(element)
            pieces.append(_placeholder(flavor, len(out)))
        return '(' + ','.join(pieces) + ')'
    return None


def _duckdb_container(value: Any, flavor: str, out: List[Any]) -> Optional[str]:
    """
    A DuckDB list (`[$1, $2]`) for a list or tuple, a struct (`{'a': $1}`) for a dict with text
    keys (nested ones too), binding the elements into `out`; `None` for anything else (or a
    container holding a set or an empty dict), which binds as one value. `out` is only extended
    when the whole value expands.
    """
    if not isinstance(value, (list, tuple, dict)):
        return None
    staged: List[Any] = []

    def render(item: Any) -> Optional[str]:
        if isinstance(item, (list, tuple)):
            parts = [render(element) for element in item]
            if any(part is None for part in parts):
                return None
            return '[' + ', '.join(parts) + ']'
        if isinstance(item, dict):
            if not item or not all(isinstance(key, str) for key in item):
                return None
            parts = []
            for key, element in item.items():
                part = render(element)
                if part is None:
                    return None
                parts.append("'" + key.replace("'", "''") + "': " + part)
            return '{' + ', '.join(parts) + '}'
        if isinstance(item, set):
            return None
        staged.append(item)
        return _placeholder(flavor, len(out) + len(staged))

    sql = render(value)
    if sql is None:
        return None
    out.extend(staged)
    return sql


def _expands(value: Any, flavor: str) -> bool:
    """Whether a parameter value is written into the statement rather than bound as one value."""
    return _inline_as_literal(value, flavor) or _container_sql(value, flavor, []) is not None


def _value_sql(value: Any, flavor: str, out: List[Any]) -> str:
    """The SQL standing for one parameter value; the values it binds are appended to `out`."""
    if _inline_as_literal(value, flavor):
        return _pg_literal(str(value), flavor)
    container = _container_sql(value, flavor, out)
    if container is not None:
        return container
    out.append(value)
    return _placeholder(flavor, len(out))


def _scan(sql: str) -> Iterator[Tuple[int, str]]:
    """
    Yield `(position, character)` for each character of `sql` outside string literals, quoted
    identifiers and comments.
    """
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ''
        if c == '-' and nxt == '-':
            j = sql.find('\n', i)
            i = n if j < 0 else j
            continue
        if c == '/' and nxt == '*':
            j = sql.find('*/', i + 2)
            i = n if j < 0 else j + 2
            continue
        if c in ("'", '"', '`'):
            j = i + 1
            while j < n:
                if sql[j] == c:
                    if j + 1 < n and sql[j + 1] == c:
                        j += 2
                        continue
                    break
                j += 1
            i = j + 1
            continue
        yield i, c
        i += 1


def _positional_markers(sql: str) -> Dict[str, List[int]]:
    """The positions of `?` and `%s` markers outside literals and comments."""
    found: Dict[str, List[int]] = {'?': [], '%s': []}
    for i, c in _scan(sql):
        if c == '?':
            found['?'].append(i)
        elif c == '%' and sql[i + 1:i + 2] == 's' and (i == 0 or sql[i - 1] != '%'):
            found['%s'].append(i)
    return found


class PreparedStatement:
    """A statement ready for the Rust connector: SQL text and its positional values."""

    __slots__ = ('sql', 'params', 'many', 'original')

    def __init__(self, sql: str, params: Any, many: bool, original: str):
        self.sql = sql
        self.params = params
        self.many = many
        self.original = original


def _bind_named(
    sql: str,
    values: Dict[str, Any],
    flavor: str,
    compiled: bool = False,
) -> Tuple[str, List[Any]]:
    """
    Replace SQLAlchemy `:name` binds (or `%(name)s` markers) with positional placeholders.
    `compiled`: the text of a compiled SQLAlchemy construct (`%(name)s` markers, `%%` for `%`).
    With `%(name)s` markers, `%%` in the statement's own text is a literal `%` (inlined values
    are never unescaped).
    """
    if compiled:
        regex = _PYFORMAT_RE
    else:
        regex = _BIND_RE
        if not _BIND_RE.search(sql) and _PYFORMAT_RE.search(sql):
            regex = _PYFORMAT_RE
    pyformat = regex is _PYFORMAT_RE
    names = [m.group(1) for m in regex.finditer(sql)]
    missing = [name for name in names if name not in values]
    if missing:
        raise ProgrammingError(
            f"A value is required for bind parameter '{missing[0]}'", statement=sql,
        )

    def text_of(segment: str) -> str:
        if pyformat:
            return segment.replace('%%', '%')
        return _ESCAPED_COLON_RE.sub(lambda m: m.group(1), segment)

    out: List[Any] = []
    pieces: List[str] = []
    last = 0
    for match in regex.finditer(sql):
        pieces.append(text_of(sql[last:match.start()]))
        pieces.append(_value_sql(values[match.group(1)], flavor, out))
        last = match.end()
    pieces.append(text_of(sql[last:]))
    return ''.join(pieces), out


def _bind_positional(sql: str, values: Sequence[Any], flavor: str) -> Tuple[str, List[Any]]:
    """Replace `?` (or `%s`) markers with the flavor's placeholders, in order."""
    values = list(values)
    markers = _positional_markers(sql)
    order = ('%s', '?') if flavor in _PG_FAMILY or flavor in ('mysql', 'mariadb') else ('?', '%s')
    chosen = None
    for style in order:
        if len(markers[style]) == len(values):
            chosen = style
            break
    if chosen is None:
        ### The statement already uses the flavor's own placeholders (`$1`, `:1`, `@P1`).
        return sql, values
    out: List[Any] = []
    pieces: List[str] = []
    last = 0
    width = 1 if chosen == '?' else 2
    ### psycopg's convention: with `%s` markers, `%%` is a literal `%`.
    unescape = (lambda text: text.replace('%%', '%')) if chosen == '%s' else (lambda text: text)
    for pos, value in zip(markers[chosen], values):
        pieces.append(unescape(sql[last:pos]))
        pieces.append(_value_sql(value, flavor, out))
        last = pos + width
    pieces.append(unescape(sql[last:]))
    return ''.join(pieces), out


def _dialect(connector: Any):
    """
    A SQLAlchemy dialect for the connector's flavor, with `pyformat` parameters (`%(name)s`:
    unambiguous next to casts such as `::INTEGER`, every literal `%` doubled).
    """
    from meerschaum.connectors.sql._create_engine import import_sqlalchemy
    sqlalchemy = import_sqlalchemy()
    flavor = connector.flavor
    modules = {
        'sqlite': 'sqlite', 'geopackage': 'sqlite',
        'mysql': 'mysql', 'mariadb': 'mysql',
        'mssql': 'mssql', 'oracle': 'oracle',
    }
    import importlib
    name = modules.get(flavor, 'postgresql')
    if flavor == 'duckdb':
        try:
            import duckdb_engine
            return duckdb_engine.Dialect(paramstyle='pyformat')
        except Exception:
            pass
    module = importlib.import_module(f'sqlalchemy.dialects.{name}')
    _ = sqlalchemy
    return module.dialect(paramstyle='pyformat')


def _compile(connector: Any, query: Any) -> Tuple[str, Dict[str, Any]]:
    """
    A SQLAlchemy construct (`text()`, `select()`, `insert()`, DDL, ...) as SQL text with
    `%(name)s` binds and the values it carries (expanding `IN` parameters rendered).
    """
    compiled = query.compile(
        dialect=_dialect(connector),
        compile_kwargs={'render_postcompile': True},
    )
    return str(compiled), dict(compiled.params or {})


def prepare(connector: Any, query: Any, params: Any = None) -> PreparedStatement:
    """
    The statement `query` (text, or a SQLAlchemy construct) with `params` (a dict for `:name`
    binds or `%(name)s` markers, a list / tuple of values for `?` / `%s` markers, a list of
    dicts for `executemany`) as text with the flavor's positional placeholders.
    """
    flavor = connector.flavor
    compiled_params: Dict[str, Any] = {}
    compiled = False
    if isinstance(query, str):
        sql = query
    elif hasattr(query, 'compile'):
        sql, compiled_params = _compile(connector, query)
        compiled = True
    else:
        sql = str(query)

    if isinstance(params, (list, tuple)) and params and all(isinstance(p, dict) for p in params):
        sets = []
        text = sql
        for values in params:
            merged = {**compiled_params, **values}
            text, ordered = _bind_named(sql, merged, flavor, compiled)
            sets.append(ordered)
        if any(_expands(v, flavor) for p in params for v in p.values()):
            ### Inlined text differs per row: one statement per parameter set.
            statements = []
            for values in params:
                merged = {**compiled_params, **values}
                statements.append(_bind_named(sql, merged, flavor, compiled))
            return PreparedStatement(statements, None, True, sql)
        return PreparedStatement(text, sets, True, sql)

    if isinstance(params, dict) or compiled:
        merged = {**compiled_params, **(params or {})}
        text, ordered = _bind_named(sql, merged, flavor, compiled)
        return PreparedStatement(text, ordered, False, sql)

    if isinstance(params, (list, tuple)) and params:
        text, ordered = _bind_positional(sql, params, flavor)
        return PreparedStatement(text, ordered, False, sql)

    return PreparedStatement(_ESCAPED_COLON_RE.sub(lambda m: m.group(1), sql), [], False, sql)
