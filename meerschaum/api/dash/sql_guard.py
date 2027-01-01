#! /usr/bin/env python3
# -*- coding: utf-8 -*-

"""The console's SQL access guard, delegated to the API server's Rust implementation.

Resolving templates, identifier parsing, database clipping, internal-table/config restrictions
and catalog checks have one implementation. Nothing here knows a viewer: `access.hidden_tables()`
says which pipes are hidden from one, and `pipe_writes.check_parameters()` checks what one saves.
"""

from __future__ import annotations

from meerschaum.utils.typing import Any, Dict, Iterable, List, Optional, Tuple

DEFINITION_KEYS: Tuple[Tuple[str, ...], ...] = (
    ('fetch', 'definition'), ('definition',), ('query',), ('sql',),
)
TARGET_KEYS: Tuple[str, ...] = ('target', 'target_name', 'target_table', 'target_table_name')


class HiddenTables(list):
    """
    Hidden target aliases with the connector's identifier clipping rule and SQL flavor, and the
    keys (`connector|metric|location`) of the pipes that have one of these tables.
    """

    def __init__(self, names=(), identifier_byte_limit=None, flavor=None, pipes=()):
        super().__init__(names)
        self.pipes = frozenset(pipes)
        self.identifier_byte_limit = identifier_byte_limit
        self.flavor = flavor


def _context(pipe: Any) -> Dict[str, Any]:
    """What the core needs to reach the pipe's instance, without database discovery."""
    instance = pipe.instance_connector
    if getattr(instance, 'type', None) == 'sql':
        return {'connector': instance._core_connector(discover_schema=False)}
    from meerschaum.core.Pipe._status import _status_context
    return _status_context(pipe)


def pipe_metadata(pipe: Any) -> Dict[str, Any]:
    """The core's configured, default and physical targets."""
    from meerschaum import _core
    return dict(_core.access_pipe_targets(pipe, _context(pipe)))


def check_definition(sql: str, hidden: Iterable[str]) -> Optional[str]:
    """The server's refusal for one raw or resolved SQL definition, or `None`."""
    from meerschaum import _core
    return _core.access_sql_guard(
        str(sql or ''), list(hidden), getattr(hidden, 'identifier_byte_limit', None),
        flavor=getattr(hidden, 'flavor', None),
    )


def check_target(target: str, hidden: Iterable[str]) -> Optional[str]:
    """The server's refusal for a target, including internal tables and config references."""
    from meerschaum import _core
    return _core.access_sql_guard(
        str(target or ''), list(hidden), getattr(hidden, 'identifier_byte_limit', None), target=True,
        flavor=getattr(hidden, 'flavor', None),
    )


def definitions(parameters: Dict[str, Any]) -> List[str]:
    """Nonempty SQL definition strings, in their normal precedence order."""
    out = []
    for path in DEFINITION_KEYS:
        value: Any = parameters
        for key in path:
            value = value.get(key) if isinstance(value, dict) else None
        if value is not None and str(value).strip():
            out.append(str(value))
    return out


def hidden_tables_of(
    instance: Any, rows: Iterable[Tuple[str, str, Optional[str], Any, bool]],
) -> HiddenTables:
    """
    The configured, default and physical targets of the hidden pipes among `rows` (every registered
    pipe of `instance`: its keys, its parameters and whether the viewer may see it), and the
    backend's clipping rule. `rows` are read once the instance's context is there.
    """
    import meerschaum as mrsm
    from meerschaum import _core
    carrier = mrsm.Pipe('mrsm', 'access', instance=instance, temporary=True)
    (names, limit, flavor), pipes = _core.access_hidden_tables(carrier, _context(carrier), list(rows))
    return HiddenTables(names, limit, flavor, pipes)


def check_saved(
    pipe: Any, hidden: HiddenTables, source_hidden: Optional[HiddenTables], old: Optional[Dict[str, Any]],
) -> Optional[str]:
    """
    The server's refusal to save `pipe` with its parameters: the target against `hidden` (an
    unchanged target of `old` keeps its name) and the definitions, unless `source_hidden` is `None`.
    """
    from meerschaum import _core

    def tables(names: HiddenTables) -> Tuple[List[str], Optional[int], Optional[str]]:
        return list(names), names.identifier_byte_limit, names.flavor

    return _core.access_check_saved(
        pipe, _context(pipe), tables(hidden),
        None if source_hidden is None else tables(source_hidden),
        old or None,
    )
