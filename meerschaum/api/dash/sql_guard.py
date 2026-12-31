#! /usr/bin/env python3
# -*- coding: utf-8 -*-

"""The console's SQL access guard, delegated to the API server's Rust implementation.

Python only collects the hidden pipes and their connector-provided physical table aliases.
Resolving templates, identifier parsing, database clipping, internal-table/config restrictions
and catalog checks have one implementation.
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


def hidden_tables(viewer: Any, instance: Any) -> HiddenTables:
    """Hidden configured/default/physical targets and the backend's clipping rule."""
    import meerschaum as mrsm
    from meerschaum import _core
    from meerschaum.api.dash import access
    if viewer.no_auth or viewer.is_admin:
        return HiddenTables()
    conn = instance if not isinstance(instance, str) else mrsm.get_connector(instance)
    carrier = mrsm.Pipe('mrsm', 'access', instance=conn, temporary=True)
    visible = access.pipe_visibility(viewer, conn)
    (names, limit, flavor), pipes = _core.access_hidden_tables(carrier, _context(carrier), [
        (ck, mk, lk, parameters, visible(parameters))
        for ck, mk, lk, parameters in access.registered_pipes(conn)
    ])
    return HiddenTables(names, limit, flavor, pipes)


def check_pipe_targets(viewer: Any, pipe: Any, parameters: Dict[str, Any]) -> Optional[str]:
    """The refusal of a pipe's configured, default or physical table for this viewer, or `None`."""
    if viewer.no_auth or viewer.is_admin:
        return None
    import meerschaum as mrsm
    candidate = mrsm.Pipe(
        pipe.connector_keys, pipe.metric_key, pipe.location_key,
        instance=pipe.instance_connector, parameters=parameters, temporary=True,
    )
    hidden = hidden_tables(viewer, pipe.instance_connector)
    if f'{pipe.connector_keys}|{pipe.metric_key}|{pipe.location_key}' in hidden.pipes:
        return 'This is the table of a pipe you cannot see.'
    for target in pipe_metadata(candidate)['targets']:
        refusal = check_target(target, hidden)
        if refusal:
            return refusal
    return None


def check_parameters(
    viewer: Any, pipe: Any, parameters: Dict[str, Any], *, check_definitions: bool = True,
    old: Optional[Dict[str, Any]] = None,
) -> Optional[str]:
    """
    Check the target plus raw and resolved definitions with the shared Rust guard. `old` is what
    an edit replaces: an unchanged target keeps its name.
    """
    texts = definitions(parameters) if check_definitions else []
    if texts and not viewer.can('pipes:define_sql'):
        return 'Your account may not set SQL definitions.'
    import meerschaum as mrsm
    admin = viewer.no_auth or viewer.is_admin
    candidate = mrsm.Pipe(
        pipe.connector_keys, pipe.metric_key, pipe.location_key,
        instance=pipe.instance_connector, parameters=(parameters or {}), temporary=True,
    )
    hidden = hidden_tables(viewer, pipe.instance_connector)
    source_hidden = hidden if check_definitions else None
    if texts:
        from meerschaum.api.dash import access, engine, pipe_writes
        source_keys = pipe_metadata(candidate)['definition_instance_keys']
        try:
            source = engine.get_instance(source_keys, strict=True, viewer=viewer)
            if not admin and not any(
                pipe_writes.connector_allows(viewer, str(source), team)[0]
                for team in access.assignable_teams(viewer)
            ):
                return f"The connector '{source_keys}' is not available to your teams."
            source_hidden = hidden_tables(viewer, source)
        except Exception as e:
            return str(e)
    if admin:
        return None
    from meerschaum import _core

    def tables(names: HiddenTables) -> Tuple[List[str], Optional[int], Optional[str]]:
        return list(names), names.identifier_byte_limit, names.flavor

    return _core.access_check_saved(
        candidate, _context(candidate), tables(hidden),
        None if source_hidden is None else tables(source_hidden),
        old or None,
    )


def check_query(viewer: Any, query: str, pipe: Any) -> Optional[str]:
    """New pipe Preview uses the same checks as saving a definition."""
    return check_parameters(viewer, pipe, {'fetch': {'definition': str(query or '')}})
