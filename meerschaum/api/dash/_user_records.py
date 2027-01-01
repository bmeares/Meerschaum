"""Read, validate and update users and teams and select records visible to the viewer."""

from __future__ import annotations

import json
import re

import meerschaum as mrsm
from meerschaum.utils.typing import List, Tuple, SuccessTuple, Optional, Dict, Any
from meerschaum.api import get_api_connector, debug
from meerschaum.core import Plugin, User
from meerschaum.api.dash import access, teams as team_records
from meerschaum.api.dash.passwords import validate_password

EMAIL_REGEX = re.compile(r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$")


########################################################################################
# Reading users.
########################################################################################

def _users_table_pipe(conn) -> Optional[mrsm.Pipe]:
    """
    A read-only view of the instance's users table (`mrsm_users`), or `None` when the instance
    keeps its users elsewhere (an API instance answers through its routes).
    """
    if getattr(conn, 'type', None) == 'sql':
        return mrsm.Pipe(
            'mrsm', 'users',
            instance=conn,
            target='mrsm_users',
            temporary=True,
            static=True,
        )
    get_users_pipe = getattr(conn, 'get_users_pipe', None)
    if not callable(get_users_pipe) or getattr(conn, 'type', None) == 'api':
        return None
    try:
        return get_users_pipe()
    except Exception:
        return None


def normalize_user_type(user_type: Optional[str]) -> str:
    """`admin`, or `user` for every other type (`None` included)."""
    return 'admin' if str(user_type or '').strip().lower() == 'admin' else 'user'


def _attributes_of(value: Any) -> Dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


def get_user_rows(conn=None, teams: Optional[List[Dict[str, Any]]] = None) -> List[Dict[str, Any]]:
    """
    The instance's users, sorted by username: `[{'username', 'type', 'email', 'role',
    'permissions', 'explicit', 'teams', 'primary_team'}]` (`type` is `admin` or `user`; `role` a
    preset name, `custom` or `admin`; `teams` is `{team: 'member' | 'manager'}` without
    Everyone; `email` is `None` when the instance does not say).
    """
    conn = conn if conn is not None else get_api_connector()
    names = sorted(str(name) for name in (conn.get_users(debug=debug) or []))
    details: Dict[str, Dict[str, Any]] = {}
    pipe = _users_table_pipe(conn)
    if pipe is not None:
        try:
            docs = pipe.get_docs(
                select_columns=['username', 'email', 'user_type', 'attributes'], debug=debug,
            ) or []
            details = {str(doc.get('username')): doc for doc in docs if doc.get('username') is not None}
        except Exception:
            details = {}
    if teams is None:
        try:
            teams = team_records.list_teams(conn)
        except Exception:
            teams = []
    memberships = team_records.teams_by_user(teams)
    rows = []
    for name in names:
        doc = details.get(name)
        user = User(name, instance=conn)
        if doc is not None and 'user_type' in doc:
            user_type = doc.get('user_type')
        else:
            try:
                user_type = conn.get_user_type(user, debug=debug)
            except Exception:
                user_type = None
        if doc is not None and 'attributes' in doc:
            attributes = _attributes_of(doc.get('attributes'))
        else:
            try:
                attributes = conn.get_user_attributes(user, debug=debug) or {}
            except Exception:
                attributes = {}
        email = (doc or {}).get('email', None)
        try:
            rights = access.user_rights(user_type, attributes)
        except Exception:
            rights = {'role': 'admin' if normalize_user_type(user_type) == 'admin' else 'custom',
                      'permissions': set(), 'explicit': False}
        user_teams = memberships.get(name, {})
        primary = attributes.get('primary_team', None)
        if primary and access.core().is_everyone(primary):
            primary = access.EVERYONE
        elif not primary or primary not in user_teams:
            primary = sorted(user_teams)[0] if user_teams else access.EVERYONE
        rows.append({
            'username': name,
            'type': normalize_user_type(user_type),
            'email': (str(email) if email not in (None, '') else None),
            'role': rights['role'],
            'permissions': sorted(rights['permissions']),
            'explicit': bool(rights['explicit']),
            'teams': dict(sorted(user_teams.items())),
            'primary_team': primary,
            'attributes': attributes,
        })
    return rows


def admin_usernames(rows: List[Dict[str, Any]]) -> List[str]:
    """The administrators among `rows`."""
    return [row['username'] for row in rows if row.get('type') == 'admin']


def check_last_admin(
    rows: List[Dict[str, Any]],
    username: str,
    new_type: Optional[str] = None,
    deleting: bool = False,
) -> SuccessTuple:
    """
    Refuse to delete or demote the instance's only administrator (whoever asks, the
    administrator included): it would leave nobody able to manage users and jobs.
    """
    admins = admin_usernames(rows)
    removes_admin = deleting or normalize_user_type(new_type) != 'admin'
    if username in admins and len(admins) <= 1 and removes_admin:
        verb = 'delete' if deleting else 'demote'
        return False, (
            f"Cannot {verb} '{username}': it is the only admin. Make another user an admin first."
        )
    return True, "Success"


########################################################################################
# Who is asking.
########################################################################################

def _viewer_fields(who: Optional[access.Viewer]) -> Tuple[access.Viewer, Optional[str], bool]:
    """Return the effective viewer, username, and administrator status."""
    viewer = who if isinstance(who, access.Viewer) else access.ANONYMOUS
    return viewer, viewer.username, bool(viewer.no_auth or (viewer.signed_in and viewer.is_admin))


def visible_user_rows(
    rows: List[Dict[str, Any]],
    who: Optional[access.Viewer],
    teams: Optional[List[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    """
    The users a viewer may see: every user for administrators and managers of Everyone
    in the full view, else themselves and the members of their effective teams.
    """
    viewer_obj, username, is_admin = _viewer_fields(who)
    if is_admin:
        return list(rows)
    if not username:
        return []
    if viewer_obj.acting_team is None and username in team_records.everyone_managers(teams or []):
        return list(rows)
    viewer_teams = set(viewer_obj.own_teams)
    return [
        row for row in rows
        if row['username'] == username or (set(row['teams']) & viewer_teams)
    ]


def email_visible(who: Optional[access.Viewer], row: Dict[str, Any]) -> bool:
    """Whether the viewer may see this user's email address."""
    viewer_obj, _, _ = _viewer_fields(who)
    return access.can_see_email(viewer_obj, row['username'], list(row.get('teams', {})))


def sees_any_email(who: Optional[access.Viewer], teams: Optional[List[Dict[str, Any]]] = None) -> bool:
    """Whether the Email column has anything for this viewer: administrators and managers."""
    viewer_obj, username, is_admin = _viewer_fields(who)
    if is_admin:
        return True
    if viewer_obj.managed_teams:
        return True
    return (
        viewer_obj.acting_team is None
        and bool(username)
        and username in team_records.everyone_managers(teams or [])
    )


########################################################################################
# Changing users.
########################################################################################

def validate_new_user(username: str, password: str, confirm: Optional[str], email: Optional[str]) -> SuccessTuple:
    """Check the Add user form before asking the instance."""
    username = str(username or '').strip()
    if not username:
        return False, "Enter a username."
    try:
        from meerschaum.connectors.sql._users import valid_username
        valid, message = valid_username(username)
    except Exception:
        valid, message = True, ''
    if not valid:
        return False, message.strip()
    password_valid, password_message = validate_password(password, confirm)
    if not password_valid:
        return False, password_message
    if email and not EMAIL_REGEX.match(str(email).strip()):
        return False, f"'{email}' is not a valid email address."
    return True, "Success"


def add_user(
    username: str,
    password: str,
    user_type: str,
    email: Optional[str],
    conn=None,
    role: Optional[str] = None,
    permissions: Optional[List[str]] = None,
    teams: Optional[List[str]] = None,
) -> SuccessTuple:
    """
    Register a user with the instance's `register_user`: the default role unless `role` names a
    preset (or `custom` with `permissions`), and a member of `teams`.
    """
    conn = conn if conn is not None else get_api_connector()
    attributes: Dict[str, Any] = {}
    if normalize_user_type(user_type) != 'admin' and role not in (None, '', 'default'):
        try:
            attributes = access.attributes_with_rights({}, role, permissions)
        except Exception as e:
            return False, f"Invalid role: {e}"
    attributes = {key: value for key, value in attributes.items() if value is not None}
    user = User(
        str(username).strip(),
        password,
        type=('admin' if normalize_user_type(user_type) == 'admin' else None),
        email=(str(email).strip() or None) if email else None,
        attributes=(attributes or None),
        instance=conn,
    )
    success, message = conn.register_user(user, debug=debug)
    if not success:
        return success, message
    for team in (teams or []):
        if not team or team == access.EVERYONE:
            continue
        team_success, team_message = team_records.set_team_member(team, str(username).strip(), 'member', conn=conn)
        if not team_success:
            return False, f"Added '{username}', but not to team '{team}': {team_message}"
    return success, message


def change_user_type(username: str, user_type: str, conn=None) -> SuccessTuple:
    """Make a user an admin or a regular user (`edit_user` with only the type set)."""
    conn = conn if conn is not None else get_api_connector()
    ### An empty password, email and attributes leave them as they are.
    user = User(username, '', type=normalize_user_type(user_type), email='', instance=conn)
    return conn.edit_user(user, debug=debug)


def set_user_rights(
    username: str,
    role: Optional[str],
    permissions: Optional[List[str]] = None,
    primary_team: Optional[str] = None,
    conn=None,
) -> SuccessTuple:
    """
    Store a user's role (a preset, `custom` with `permissions`, or `default`) and primary team,
    keeping their other attributes.
    """
    conn = conn if conn is not None else get_api_connector()
    user = User(username, instance=conn)
    try:
        current = conn.get_user_attributes(user, debug=debug) or {}
    except Exception as e:
        return False, f"Could not read '{username}': {e}"
    attributes = access.attributes_with_rights(current, role, permissions)
    if primary_team is not None:
        attributes['primary_team'] = primary_team
    user = User(username, '', type='', email='', attributes=attributes, instance=conn)
    setter = getattr(conn, 'set_user_attributes', None)
    if callable(setter):
        return setter(user, attributes, debug=debug)
    return conn.edit_user(user, debug=debug)


def set_user_teams(
    username: str,
    member_of: List[str],
    manager_of: List[str],
    current: Dict[str, str],
    conn=None,
) -> SuccessTuple:
    """Make the user's teams (other than Everyone) `member_of`, managing `manager_of`."""
    conn = conn if conn is not None else get_api_connector()
    wanted = {team: ('manager' if team in manager_of else 'member') for team in member_of if team != access.EVERYONE}
    for team in sorted(set(manager_of) - set(wanted) - {access.EVERYONE}):
        wanted[team] = 'manager'
    for team, role in sorted(wanted.items()):
        if current.get(team) == role:
            continue
        success, message = team_records.set_team_member(team, username, role, conn=conn)
        if not success:
            return False, message
    for team in sorted(set(current) - set(wanted)):
        success, message = team_records.set_team_member(team, username, None, conn=conn)
        if not success:
            return False, message
    return True, "Success"


def reset_user_password(username: str, password: str, conn=None) -> SuccessTuple:
    """Set a user's password (`edit_user` with only the password set)."""
    conn = conn if conn is not None else get_api_connector()
    user = User(username, password, type='', email='', instance=conn)
    return conn.edit_user(user, debug=debug)


def remove_user(username: str, conn=None) -> SuccessTuple:
    """Delete a user with the instance's `delete_user` (their pipes stay with their teams)."""
    conn = conn if conn is not None else get_api_connector()
    return conn.delete_user(User(username, instance=conn), debug=debug)


def end_user_sessions(
    username: str,
    keep_session_id: Optional[str] = None,
    refresh_only: bool = False,
) -> int:
    """
    Sign a user out of the console everywhere (a deleted, demoted or reset user must not keep a
    session that still carries the old rights), except `keep_session_id`. With `refresh_only`
    (a promotion, or new rights), every session is kept and only its rights are read again.
    Returns how many sessions ended.
    """
    from meerschaum.api.dash import sessions
    access.forget(username)
    ended = 0
    session_ids = sessions.user_session_ids(username)

    for session_id in session_ids:
        try:
            if refresh_only or (keep_session_id and session_id == str(keep_session_id)):
                data = sessions.get_session_data(session_id, use_cache=False) or {}
                for key in ('admin', 'authenticated'):
                    data.pop(key, None)
                sessions.set_session(session_id, data)
                continue
            sessions.delete_session(session_id)
            ended += 1
        except Exception:
            continue
    access.forget(username)
    return ended


########################################################################################
# Teams.
########################################################################################

def team_pipe_counts(conn=None) -> Dict[str, int]:
    """How many of the API instance's pipes each team has (`None` key: Everyone's)."""
    conn = conn if conn is not None else get_api_connector()
    counts: Dict[Optional[str], int] = {}
    try:
        for _, _, _, parameters in access.registered_pipes(conn):
            team = access.access_fields(parameters).get('team')
            counts[team] = counts.get(team, 0) + 1
    except Exception:
        return {}
    return counts


def team_job_count(team: str) -> int:
    """How many of this root's jobs belong to `team` (`meerschaum.jobs.get_team_jobs`)."""
    try:
        from meerschaum.jobs import get_team_jobs
        return len(get_team_jobs(str(team)) or [])
    except Exception:
        return 0


def visible_teams(teams: List[Dict[str, Any]], who: access.Viewer) -> List[Dict[str, Any]]:
    """List the acting team, or the teams visible to the viewer in the full view."""
    viewer_obj, username, is_admin = _viewer_fields(who)
    if viewer_obj.acting_team is not None:
        return [team for team in teams if team['name'] == viewer_obj.acting_team]
    if is_admin:
        return list(teams)
    ### A walled-off viewer is not in Everyone: they see their own teams only.
    isolated = bool(viewer_obj.is_isolated)
    return [
        team for team in teams
        if (team['builtin'] and not isolated) or username in team['members']
    ]


def may_manage_team(who: access.Viewer, team: Dict[str, Any]) -> bool:
    """Whether the viewer may change the team's members: administrators and its managers."""
    viewer_obj, username, is_admin = _viewer_fields(who)
    if viewer_obj.acting_team is not None:
        return viewer_obj.manages(team['name'])
    if is_admin:
        return True
    return team['members'].get(username or '') == 'manager'


def validate_team_name(name: Optional[str], existing: List[str]) -> SuccessTuple:
    """The username rules, not Everyone, and not taken (names compare without case)."""
    name = str(name or '').strip()
    if not name:
        return False, "Enter the team's name."
    if name.lower() == access.EVERYONE.lower():
        return False, f"'{access.EVERYONE}' is the built-in team of every user."
    if name.lower() in {str(team).lower() for team in existing}:
        return False, f"A team named '{name}' exists."
    try:
        from meerschaum.connectors.sql._users import valid_username
        valid, message = valid_username(name)
    except Exception:
        valid, message = True, ''
    if not valid:
        return False, message.replace('Username', 'Team name').replace('Usernames', 'Team names').strip()
    return True, "Success"


def _get_user_plugins(username: str) -> List[str]:
    """
    Return the names of plugins owned by ``username``.

    ponytail: O(plugins) username lookups — fine at typical instance scale.
    Add a connector-side `get_plugins(user=...)` filter if plugin counts grow large.
    """
    conn = get_api_connector()
    return sorted(
        name
        for name in (conn.get_plugins() or [])
        if conn.get_plugin_username(Plugin(name), debug=debug) == username
    )
