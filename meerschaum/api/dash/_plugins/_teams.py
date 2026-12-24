#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Team plugin ownership helpers (`_team_attributes`, `writing_team`, `claim_plugin`,
`release_plugin`) shared by the console's plugin lifecycle and run reconciliation modules.
"""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, Optional, SuccessTuple, Tuple
from meerschaum.utils.warnings import warn
from meerschaum.api import get_api_connector
from meerschaum.api.dash import viewer as viewer_model
from meerschaum.api.dash._plugins._fs import is_safe_plugin_name
from meerschaum.api.dash._plugins._policy import (
    MANAGE_REFUSAL,
    NO_WRITING_TEAM,
    manages_everything,
    may_manage_plugins,
)

ACTION_WORDS: Dict[str, Tuple[str, str, str]] = {
    'install': ('Installing', 'Installed', 'install'),
    'reinstall': ('Reinstalling', 'Reinstalled', 'reinstall'),
    'update': ('Updating', 'Updated', 'update'),
    'uninstall': ('Uninstalling', 'Uninstalled', 'uninstall'),
    'packages': ('Installing packages for', 'Installed packages for', 'install packages for'),
}


def _team_attributes(team: str, conn: Any = None) -> Tuple[Any, Optional[Dict[str, Any]]]:
    """A team and its attributes read now (`None` when the team does not exist)."""
    team_object = mrsm.Team(str(team), instance=(conn if conn is not None else get_api_connector()))
    if not team_object.exists():
        return team_object, None
    return team_object, team_object.attributes


def writing_team(viewer: Any, conn: Any = None) -> Optional[str]:
    """
    The team a non-administrator's new plugins are recorded for: their primary team if it may
    manage plugins (`plugins_write`, read now), else the first of their teams that may.
    """
    teams = list(getattr(viewer, 'own_teams', None) or [])
    primary = getattr(viewer, 'primary_team', None)
    if primary in teams:
        teams = [primary] + [team for team in teams if team != primary]
    for team in teams:
        try:
            _, attributes = _team_attributes(team, conn)
        except Exception:
            continue
        if attributes is not None and attributes.get('plugins_write', False) is True:
            return str(team)
    return None


def _forget_viewers() -> None:
    try:
        viewer_model.forget()
    except Exception:
        pass


def runs_in_isolated_team(viewer: Any, conn: Any = None) -> bool:
    """
    Whether `viewer` is a non-administrator whose console runs belong to an isolated team (their
    primary team). Their installs only unpack (ADR 0015): the run is outside that team's sandbox,
    so it may run none of the plugin's code. A team whose settings cannot be read counts as
    isolated.
    """
    if viewer is None or manages_everything(viewer):
        return False
    if getattr(viewer, 'real_is_isolated', False):
        return True
    team = getattr(viewer, 'primary_team', None)
    if not team or team == viewer_model.EVERYONE:
        return False
    try:
        _, attributes = _team_attributes(team, conn)
    except Exception as e:
        warn(f"Could not read the settings of team '{team}', so plugins install by unpacking: {e}")
        return True
    return attributes is not None and attributes.get('isolated', False) is True


def _plugin_grant_lock():
    """Serialize console grant edits across requests and API-host processes sharing this root."""
    import meerschaum.config.paths as paths
    from meerschaum.utils.locks import InterProcessLock
    return InterProcessLock(paths.API_CONFIG_RESOURCES_PATH / '.plugin-grants.lock')


def claim_plugin(
    viewer: Any, name: Any, conn: Any = None, *, refresh_scope: bool = False,
    expected_target=None, rights=None, existing=False,
) -> SuccessTuple:
    """
    Record the plugin `name`, which `viewer` just installed, created or uploaded, as their
    team's (`writing_team`: its `plugins` attribute, read fresh), so its plugin managers manage
    it. Administrators record nothing.
    """
    if manages_everything(viewer):
        return True, ''
    name = str(name)
    if not is_safe_plugin_name(name):
        return False, f"Invalid plugin name '{name}'."
    if not may_manage_plugins(viewer):
        return False, MANAGE_REFUSAL
    try:
        with _plugin_grant_lock():
            expected_record = None
            if expected_target is not None:
                from ._placement import authoring_target
                current = rights.for_mutation()
                teams = mrsm.get_teams(instance=conn if conn is not None else get_api_connector())
                catalog = [item.to_dict() for item in teams]
                target = authoring_target(current, conn, name=name, existing=existing, records=catalog)
                if target != expected_target:
                    return False, 'The writing team or its plugin directory changed. Reopen the plugin form.'
                team, team_id = target[1]
                team_object = next(item for item in teams if item.id == team_id)
                expected_record = team_object.to_dict()
                attributes = team_object.attributes
            else:
                team = writing_team(viewer, conn)
                if team is None:
                    return False, NO_WRITING_TEAM
                team_object, attributes = _team_attributes(team, conn)
                if attributes is None:
                    return False, NO_WRITING_TEAM
            from meerschaum.core.access import team_grants
            normalized = team_grants([(team, 'member')], [team_object], team)['plugins']
            if existing and name not in normalized:
                return False, 'The plugin grant changed. Reopen the plugin form.'
            listed = attributes.get('plugins')
            if not isinstance(listed, list):
                listed = normalized
            if name not in normalized:
                attributes['plugins'] = listed + [name]
                success, message = team_object.edit(expected_record=expected_record)
                if not success:
                    return False, f"Plugin '{name}' could not be recorded for team '{team}': {message}"
    except Exception as e:
        return False, f"Plugin '{name}' could not be recorded for your team: {e}"
    finally:
        _forget_viewers()
    if refresh_scope:
        return refresh_plugin_scope(team)
    return True, f"Plugin '{name}' belongs to team '{team}'."


def refresh_plugin_scope(team):
    """Acknowledge a recorded grant once the supervising API has published it."""
    from meerschaum.api.host._server_client import InternalHostAuth, get_client
    client = get_client()
    if not client.available:
        from flask import current_app, has_app_context
        if has_app_context() and current_app.config.get('MRSM_SUPERVISED_HOST', True):
            return False, f"The grant for team '{team}' was saved but the supervising API is unavailable."
    else:
        try:
            response = client.request(
                'POST', '/_mrsm/team-scopes/refresh', auth=InternalHostAuth(), max_bytes=4096,
            )
            if response.status != 204:
                raise RuntimeError(f"HTTP {response.status}")
        except Exception as e:
            return False, f"The grant for team '{team}' was saved but its scope refresh failed: {e}"
    return True, ''


def release_plugin(viewer: Any, name: Any, conn: Any = None) -> SuccessTuple:
    """
    Take the plugin `name`, which `viewer` just uninstalled, off the `plugins` lists of their
    teams that may manage plugins. Administrators change nothing.
    """
    if manages_everything(viewer):
        return True, ''
    name = str(name)
    if not may_manage_plugins(viewer):
        return False, MANAGE_REFUSAL
    try:
        with _plugin_grant_lock():
            for team in list(getattr(viewer, 'own_teams', None) or []):
                team_object, attributes = _team_attributes(team, conn)
                if attributes is None or attributes.get('plugins_write', False) is not True:
                    continue
                listed = [str(item) for item in (attributes.get('plugins', None) or [])]
                if name not in listed:
                    continue
                attributes['plugins'] = [item for item in listed if item != name]
                success, message = team_object.edit()
                if not success:
                    return False, f"Plugin '{name}' is still listed for team '{team}': {message}"
    except Exception as e:
        return False, f"Plugin '{name}' is still listed for your team: {e}"
    finally:
        _forget_viewers()
    return True, ''
