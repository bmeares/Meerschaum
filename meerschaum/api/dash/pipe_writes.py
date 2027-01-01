#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Every change the console makes to a pipe's registration, with the access model's checks run on
the server side of the callback (`meerschaum.api.dash.access`, `meerschaum.api.dash.sql_guard`):

- `save_parameters`: a pipe's parameters (the Parameters and Definition tabs, `fetch`, its
  parents and children): edit rights, the right to change `access` and `locks`, the
  `pipes:define_sql` permission and the SQL guard for a SQL definition, and its locks;
- `replace_parameters`: what an editor of all the parameters saves: only what its user changed,
  so that a tag or a query saved elsewhere meanwhile stays;
- `register_pipe`: a new pipe (New pipe, Copy): `pipes:register`, the connector's `teams`, the
  same SQL checks, and its `access` (the viewer owns it, in their primary team by default);
- `set_access` / `set_locks`: Manage > Access… and Locks…;
- `check_parameters` / `check_query`: the SQL guard for what a viewer saves or previews;
- `connector_allows`: a connector's `teams` attribute (which teams may use it for pipes).

Locks are enforced again by the core on every write, whoever writes.
"""

from __future__ import annotations

import functools
import threading
from copy import deepcopy

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Callable, Dict, List, Optional, SuccessTuple, Tuple
from meerschaum.api.dash import access, connector_listing, instances, sql_guard, team_setup
from meerschaum.api.dash.pipe_refs import pipe_ref, split_ref


def _viewer(viewer: Any = None) -> Any:
    return viewer if viewer is not None else access.current_viewer()


def connector_allows(viewer: Any, connector_keys: str, team: Optional[str]) -> SuccessTuple:
    """
    Whether a pipe of `team` (`None`: Everyone) may use the connector `connector_keys` through
    the console: its `teams` attribute lists the teams that may (every team when it has none).
    Administrators may use every connector.
    """
    if viewer.no_auth or viewer.is_admin:
        return True, ''
    connector_keys = str(connector_keys)
    ### A walled-off viewer may use only what their teams hold or were granted.
    ### (A plugin needs a grant; a label that names no connector of the server's is anyone's.)
    if viewer.is_isolated:
        if connector_keys.startswith('plugin:'):
            plugin = connector_keys.split(':', 1)[1]
            if not viewer.can_use_plugin(plugin):
                return False, f"The plugin '{plugin}' is not available to your teams."
        elif (team_setup.connector_attributes(connector_keys)
              and not connector_listing.connector_team_allows(connector_keys, viewer)):
            return False, f"The connector '{connector_keys}' is not available to your teams."
    if connector_keys in set((viewer.grants or {}).get('connectors', None) or []):
        return True, ''
    try:
        connector = mrsm.get_connector(connector_keys)
    except Exception:
        return True, ''
    teams = getattr(connector, 'teams', None)
    if teams is None and hasattr(connector, '__dict__'):
        teams = connector.__dict__.get('teams', None)
    if not teams:
        return True, ''
    if isinstance(teams, str):
        teams = [part.strip() for part in teams.split(',') if part.strip()]
    allowed = {str(name).strip().lower() for name in teams}
    name = (team or access.EVERYONE)
    if str(name).lower() in allowed:
        return True, ''
    return False, f"The connector '{connector_keys}' is not available to the team '{name}'."


def check_parameters(
    viewer: Any, pipe: Any, parameters: Dict[str, Any], *, check_definitions: bool = True,
    old: Optional[Dict[str, Any]] = None,
) -> Optional[str]:
    """
    Check the target plus raw and resolved definitions with the shared Rust guard. `old` is what
    an edit replaces: an unchanged target keeps its name.
    """
    texts = sql_guard.definitions(parameters) if check_definitions else []
    if texts and not viewer.can('pipes:define_sql'):
        return 'Your account may not set SQL definitions.'
    admin = viewer.no_auth or viewer.is_admin
    candidate = mrsm.Pipe(
        pipe.connector_keys, pipe.metric_key, pipe.location_key,
        instance=pipe.instance_connector, parameters=(parameters or {}), temporary=True,
    )
    hidden = access.hidden_tables(viewer, pipe.instance_connector)
    source_hidden = hidden if check_definitions else None
    if texts:
        source_keys = sql_guard.pipe_metadata(candidate)['definition_instance_keys']
        try:
            source = instances.get_instance(source_keys, strict=True, viewer=viewer)
            if not admin and not any(
                connector_allows(viewer, str(source), team)[0]
                for team in access.assignable_teams(viewer)
            ):
                return f"The connector '{source_keys}' is not available to your teams."
            source_hidden = access.hidden_tables(viewer, source)
        except Exception as e:
            return str(e)
    if admin:
        return None
    return sql_guard.check_saved(candidate, hidden, source_hidden, old)


def check_query(viewer: Any, query: str, pipe: Any) -> Optional[str]:
    """New pipe Preview uses the same checks as saving a definition."""
    return check_parameters(viewer, pipe, {'fetch': {'definition': str(query or '')}})


def _check_sql(viewer: Any, pipe: mrsm.Pipe, old: Dict[str, Any], new: Dict[str, Any]) -> SuccessTuple:
    """`pipes:define_sql` and the SQL guard for a changed definition or target (non-admins)."""
    changed = access.sql_definition_changed(str(pipe.connector_keys), old or {}, new or {})
    if changed and not viewer.can('pipes:define_sql'):
        return False, "Your account may not set SQL definitions."
    refusal = check_parameters(
        viewer, pipe, new or {}, check_definitions=changed, old=old,
    )
    return not refusal, refusal or ''


def referenced_refs(pipe: mrsm.Pipe, parameters: Dict[str, Any]) -> List[str]:
    """
    The `pipe_ref`s of the pipes a parameters tree references: its `{{ Pipe(...) }}` templates
    (in any string, attribute chains included), its `reference` / `references`, its parents and
    its children.
    """
    from meerschaum import _core
    from meerschaum.utils.pipes import get_pipe_from_value
    refs: List[str] = []

    def _texts(value: Any):
        if isinstance(value, str):
            if '{{' in value:
                yield value
        elif isinstance(value, dict):
            for item in value.values():
                yield from _texts(item)
        elif isinstance(value, (list, tuple)):
            for item in value:
                yield from _texts(item)

    for text in _texts(parameters or {}):
        try:
            refs.extend(_core.extract_pipe_references(
                text, str(pipe.instance_keys), str(pipe.connector_keys), str(pipe.metric_key),
                (None if pipe.location_key is None else str(pipe.location_key)),
            ))
        except Exception:
            continue
    values = []
    for keys in (('references', 'reference'), ('parents', 'parent'), ('children', 'child')):
        value = next((parameters[key] for key in keys if key in (parameters or {})), None) or []
        values.extend(value if isinstance(value, list) else [value])
    for value in values:
        if isinstance(value, dict):
            ### The options of a dependency, which are not about the pipe.
            options = ('lookback', 'lookahead', 'axis', 'role')
            value = {key: item for key, item in value.items() if not str(key).startswith(options)}
        try:
            other = get_pipe_from_value(value, _pipe=pipe)
        except Exception:
            continue
        if other is not None:
            refs.append(pipe_ref(other.instance_keys, other.connector_keys, other.metric_key, other.location_key))
    return list(dict.fromkeys(refs))


def _check_references(viewer: Any, pipe: mrsm.Pipe, old: Dict[str, Any], new: Dict[str, Any]) -> SuccessTuple:
    """
    The pipes the new parameters reference that the old ones did not (`{{ Pipe() }}` templates,
    `reference(s)`) must be pipes the viewer may see, as the API server requires: a template's
    attribute chain or an inherited definition would read a hidden pipe's parameters.
    """
    if viewer.no_auth or viewer.is_admin:
        return True, ''
    before = set(referenced_refs(pipe, old or {}))
    for ref in referenced_refs(pipe, new or {}):
        if ref in before:
            continue
        instance_keys, connector_keys, metric_key, location_key = split_ref(ref)
        if access.visible_pipe(connector_keys, metric_key, location_key, instance_keys, viewer=viewer) is None:
            return False, f"Refusing to reference Pipe('{connector_keys}', '{metric_key}'): it is a pipe you cannot see."
    return True, ''


#: One lock for each group of pipes: saves of one pipe from this console take turns.
_SAVE_LOCKS = [threading.RLock() for _ in range(64)]
#: How often a patch is made again because another process saved the pipe meanwhile.
PATCH_ATTEMPTS: int = 5
CHANGED_MEANWHILE: str = "Another change to this pipe was saved at the same time. Try again."


def _save_lock(pipe: mrsm.Pipe) -> Any:
    keys = (str(pipe.instance_keys), str(pipe.connector_keys), str(pipe.metric_key), str(pipe.location_key))
    return _SAVE_LOCKS[hash(keys) % len(_SAVE_LOCKS)]


def _taking_turns(save: Callable[..., SuccessTuple]) -> Callable[..., SuccessTuple]:
    """A function which reads a pipe's parameters and saves them, one at a time for each pipe."""
    @functools.wraps(save)
    def wrapper(pipe: mrsm.Pipe, *args: Any, **kwargs: Any) -> SuccessTuple:
        with _save_lock(pipe):
            return save(pipe, *args, **kwargs)
    return wrapper


def save_parameters(
    pipe: mrsm.Pipe,
    parameters: Dict[str, Any],
    viewer: Any = None,
    base: Optional[Dict[str, Any]] = None,
) -> SuccessTuple:
    """
    Replace a pipe's parameters with `parameters` after the console's checks. With `base`, the
    parameters these were made from, nothing is saved once the pipe has others.
    """
    with _save_lock(pipe):
        return _save_parameters(pipe, parameters, viewer, base)


def _save_parameters(
    pipe: mrsm.Pipe, parameters: Dict[str, Any], viewer: Any, base: Optional[Dict[str, Any]],
) -> SuccessTuple:
    viewer = _viewer(viewer)
    if not isinstance(parameters, dict):
        return False, "The parameters must be a dictionary."
    try:
        old = deepcopy(access.read_pipe_parameters(pipe, refresh=True))
    except Exception as e:
        return False, f"Could not read {pipe}: {e}"
    if base is not None and not same(old, base):
        return False, CHANGED_MEANWHILE
    new = deepcopy(parameters)
    allowed, message = access.check_parameters_change(viewer, pipe, old, new)
    if not allowed:
        return False, message
    allowed, message = _check_sql(viewer, pipe, old, new)
    if not allowed:
        return False, message
    allowed, message = _check_references(viewer, pipe, old, new)
    if not allowed:
        return False, message
    if (old.get('access') or None) != (new.get('access') or None):
        team = access.access_fields(new).get('team')
        allowed, message = connector_allows(viewer, str(pipe.connector_keys), team)
        if not allowed:
            return False, message
    pipe.parameters = new
    return pipe.edit()


def _change_parameters(
    pipe: mrsm.Pipe,
    change: Callable[[Dict[str, Any]], Optional[Dict[str, Any]]],
    viewer: Any,
) -> SuccessTuple:
    """Save what `change` makes of a pipe's current parameters (`None`: nothing to save)."""
    with _save_lock(pipe):
        for _ in range(PATCH_ATTEMPTS):
            try:
                base = deepcopy(access.read_pipe_parameters(pipe, refresh=True))
            except Exception as e:
                return False, f"Could not read {pipe}: {e}"
            parameters = change(deepcopy(base))
            if parameters is None:
                return True, "Nothing to change."
            success, message = save_parameters(pipe, parameters, viewer=viewer, base=base)
            if message != CHANGED_MEANWHILE:
                break
        return success, message


def update_parameters(pipe: mrsm.Pipe, patch: Any, viewer: Any = None) -> SuccessTuple:
    """
    Merge `patch` into a pipe's parameters (one level deep for `fetch`) and save them. A function
    is given the pipe's current parameters and returns the patch (`None`: nothing to save).
    """
    def change(parameters):
        changes = patch(deepcopy(parameters)) if callable(patch) else (patch or {})
        if changes is None:
            return None
        for key, value in changes.items():
            if isinstance(value, dict) and isinstance(parameters.get(key), dict):
                parameters[key] = {**parameters[key], **value}
            else:
                parameters[key] = value
        return parameters

    return _change_parameters(pipe, change, viewer)


def same(a: Any, b: Any) -> bool:
    """Whether two parameters' values are saved the same: `0`, `0.0` and `false` are three."""
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(same(value, b[key]) for key, value in a.items())
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return len(a) == len(b) and all(map(same, a, b))
    if any(isinstance(a, kind) != isinstance(b, kind) for kind in (bool, float)):
        return False
    return a == b or (a != a and b != b)


def _merge_changes(base: Dict[str, Any], mine: Dict[str, Any], theirs: Dict[str, Any], path: str = '') -> Dict[str, Any]:
    """
    `theirs` with what `mine` changed of `base`. A `ValueError` names a key both of them changed,
    each in its own way.
    """
    absent = object()
    merged = {}
    for key in dict.fromkeys((*theirs, *mine)):
        old, my, their = (values.get(key, absent) for values in (base, mine, theirs))
        if same(my, old) or same(my, their):
            value = their
        elif same(their, old):
            value = my
        elif isinstance(my, dict) and isinstance(their, dict):
            value = _merge_changes(old if isinstance(old, dict) else {}, my, their, f'{path}{key}:')
        else:
            raise ValueError(f"`{path}{key}` was also changed elsewhere since this page was opened. Reload it to see the change.")
        if value is not absent:
            merged[key] = value
    return merged


def replace_parameters(
    pipe: mrsm.Pipe, parameters: Dict[str, Any], base: Dict[str, Any], viewer: Any = None,
) -> SuccessTuple:
    """
    Save an edited copy of a pipe's parameters: `base` is what the editor showed at first. Only
    the differences are saved, and none when one of them was changed elsewhere since.
    """
    from meerschaum.utils.yaml import yaml
    try:
        ### The current parameters as the editor would show them, to compare the same types.
        return _change_parameters(
            pipe, lambda current: _merge_changes(base, parameters, yaml.load(yaml.dump(current)) or {}), viewer,
        )
    except ValueError as e:
        return False, str(e)


def new_access(
    viewer: Any,
    team: Optional[str] = None,
    visibility: Optional[str] = None,
    owner: Optional[str] = None,
) -> Dict[str, Any]:
    """
    The `access` of a pipe the viewer registers: they own it (an administrator may name another
    owner), in `team` (default: their primary team), visible as `visibility` (default `team`).
    """
    team = str(team).strip() if team else None
    if team and team != access.EVERYONE and team not in access.assignable_teams(viewer):
        raise ValueError(f"You are not a member of the team '{team}'.")
    return access.new_pipe_access(viewer, team=team, visibility=visibility, owner=owner)


def register_pipe(
    pipe: mrsm.Pipe,
    parameters: Dict[str, Any],
    viewer: Any = None,
    team: Optional[str] = None,
    visibility: Optional[str] = None,
    owner: Optional[str] = None,
) -> SuccessTuple:
    """
    Register `pipe` with `parameters` (its `access` set by `new_access`) after the console's
    checks: `pipes:register` (and `api:permissions:registration:pipes`), a team the viewer may
    give it, the connector's `teams`, and the SQL checks for a definition or a target.
    """
    from meerschaum.config import get_config
    viewer = _viewer(viewer)
    if not get_config('api', 'permissions', 'registration', 'pipes', warn=False):
        return False, "This server does not allow registering pipes (`api:permissions:registration:pipes`)."
    if not viewer.can('pipes:register'):
        return False, "Your account may not register pipes."
    ### As the API server: no internal (`mrsm`) pipes, and only instances the viewer may use.
    if not (viewer.no_auth or viewer.is_admin) and access.visible_pipe(
        pipe.connector_keys, pipe.metric_key, pipe.location_key, pipe.instance_keys, viewer=viewer,
    ) is None:
        return False, f"You may not register {pipe} on '{pipe.instance_keys}'."
    team = str(team).strip() if team else None
    if team and team != access.EVERYONE and team not in access.assignable_teams(viewer):
        return False, f"You are not a member of the team '{team}'."
    parameters = deepcopy(parameters or {})
    parameters['access'] = new_access(viewer, team=team, visibility=visibility, owner=owner)
    allowed, message = connector_allows(
        viewer, str(pipe.connector_keys), access.access_fields(parameters).get('team'),
    )
    if not allowed:
        return False, message
    allowed, message = _check_sql(viewer, pipe, {}, parameters)
    if not allowed:
        return False, message
    allowed, message = _check_references(viewer, pipe, {}, parameters)
    if not allowed:
        return False, message
    new_pipe = mrsm.Pipe(
        pipe.connector_keys, pipe.metric_key, pipe.location_key,
        instance=pipe.instance_keys, parameters=parameters,
    )
    try:
        return new_pipe.register()
    except Exception as e:
        return False, f"Failed to register {new_pipe}: {e}"


@_taking_turns
def set_access(
    pipe: mrsm.Pipe,
    owner: Optional[str],
    team: Optional[str],
    visibility: Optional[str],
    edit: Optional[str],
    viewer: Any = None,
) -> SuccessTuple:
    """Manage > Access…: the owner, team, visibility and edit mode of a pipe."""
    viewer = _viewer(viewer)
    try:
        parameters = deepcopy(access.read_pipe_parameters(pipe, refresh=True))
    except Exception as e:
        return False, f"Could not read {pipe}: {e}"
    if not access.can_manage_access(viewer, parameters, instance=pipe.instance_keys):
        return False, "Only the pipe's owner, its team's managers and administrators may change its access."
    visibility = visibility if visibility in {value for value, _ in access.VISIBILITIES} else 'team'
    edit = edit if edit in {value for value, _ in access.EDIT_MODES} else 'team'
    team = None if (not team or team == access.EVERYONE) else str(team)
    owner = (str(owner).strip() or None) if owner else None
    if owner is not None:
        if '{' in owner:
            return False, "An owner may not contain `{`."
        from meerschaum.api import get_api_connector
        if owner not in set(str(name) for name in (get_api_connector().get_users() or [])):
            return False, f"User '{owner}' does not exist."
    parameters['access'] = {'owner': owner, 'team': team, 'visibility': visibility, 'edit': edit}
    setter = getattr(pipe, 'set_access', None)
    allowed, message = access.check_parameters_change(
        viewer, pipe, access.read_pipe_parameters(pipe), parameters,
    )
    if not allowed:
        return False, message
    allowed, message = connector_allows(viewer, str(pipe.connector_keys), team)
    if not allowed:
        return False, message
    if callable(setter):
        try:
            return setter(team=team, visibility=visibility, edit=edit, owner=owner)
        except TypeError:
            pass
    pipe.parameters = parameters
    return pipe.edit()


@_taking_turns
def set_locks(pipe: mrsm.Pipe, locks: List[str], viewer: Any = None) -> SuccessTuple:
    """Manage > Locks…: lock and unlock a pipe (its owner, team managers and admins)."""
    viewer = _viewer(viewer)
    try:
        parameters = access.read_pipe_parameters(pipe, refresh=True)
    except Exception as e:
        return False, f"Could not read {pipe}: {e}"
    if not access.can_lock(viewer, parameters, instance=pipe.instance_keys):
        return False, "Only the pipe's owner, its team's managers and administrators may lock or unlock it."
    known = [lock for lock, _ in access.LOCKS]
    wanted = [lock for lock in known if lock in set(locks or [])]
    current = access.pipe_locks(parameters)
    added = [lock for lock in wanted if lock not in current]
    removed = [lock for lock in current if lock not in wanted]
    if not added and not removed:
        return True, f"{pipe} is unchanged."
    if removed and hasattr(pipe, 'unlock'):
        success, message = pipe.unlock(*removed)
        if not success:
            return False, message
    if added and hasattr(pipe, 'lock'):
        success, message = pipe.lock(*added)
        if not success:
            return False, message
    if not hasattr(pipe, 'lock'):
        new_parameters = deepcopy(parameters)
        new_parameters['locks'] = wanted
        pipe.parameters = new_parameters
        return pipe.edit()
    if not wanted:
        return True, f"Unlocked {pipe}."
    return True, f"Locked {pipe} against {', '.join(wanted)}."


def claim_new_pipe(
    pipe: mrsm.Pipe,
    viewer: Any = None,
    team: Optional[str] = None,
    visibility: Optional[str] = None,
) -> SuccessTuple:
    """
    Give a pipe the console just registered for the viewer (a saved Pipeline's registry pipe:
    New Pipeline, Copy) the access of a new pipe: the viewer owns it, in `team` (default: their
    primary team), visible as `visibility`. Only for a pipe registered by this request.
    """
    viewer = _viewer(viewer)
    if viewer.no_auth:
        return True, ''
    team = str(team).strip() if team else None
    if team and team != access.EVERYONE and team not in access.assignable_teams(viewer):
        return False, f"You are not a member of the team '{team}'."
    try:
        parameters = deepcopy(access.read_pipe_parameters(pipe, refresh=True))
    except Exception as e:
        return False, f"Could not read {pipe}: {e}"
    parameters['access'] = new_access(viewer, team=team, visibility=visibility)
    pipe.parameters = parameters
    return pipe.edit()
