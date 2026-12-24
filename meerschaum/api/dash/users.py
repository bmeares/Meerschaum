#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The console's **Users & Teams** page (`/dash/users`, `/dash/teams`):

- **Users**: the users of the API's user store as a table (User, Role, Teams, Email) and,
  for administrators, Add user, Edit (type, role preset and permissions grid, teams, primary
  team), Reset password and Delete;
- **Teams**: the teams (Everyone first), with New team, Rename and Delete for administrators and
  Members for administrators and the team's managers.

Who sees what (`meerschaum.api.dash.access`): administrators see every user; other users see
themselves and the members of their teams (a manager of Everyone sees every user). An email
address is shown to administrators and to the managers of a team the user is in.

The instance connector's own user and team methods do the work (`register_user`, `edit_user`,
`delete_user`, `get_users`, `mrsm.Team`); nothing here writes the stores directly.
"""

from __future__ import annotations

import json
import re

import meerschaum as mrsm
from meerschaum.utils.typing import List, Tuple, SuccessTuple, Optional, Dict, Any
from meerschaum.utils.packages import import_dcc, import_html
from meerschaum.api import get_api_connector, CHECK_UPDATE
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc
from meerschaum.core import Plugin, User
from meerschaum.api.dash import debug
from meerschaum.api.dash import access, ui, teams as team_records
from meerschaum.api.dash import team_setup
from meerschaum.api.dash.passwords import validate_password
from meerschaum.api.dash.team_widgets import team_secrets_button

USERS_PER_PAGE: int = 50

#: The user types the console offers (`None` in the users table reads as `user`).
USER_TYPES: Tuple[str, str] = ('user', 'admin')

#: The role choices of the Add user and Edit dialogs: `(value, label)` (`default` is no role of
#: the user's own).
ROLE_CHOICES: Tuple[Tuple[str, str], ...] = (
    ('default', 'Default'),
    ('viewer', 'Viewer'),
    ('editor', 'Editor'),
    ('operator', 'Operator'),
    ('custom', 'Custom'),
)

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


########################################################################################
# The page.
########################################################################################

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


def role_label(row: Dict[str, Any]) -> str:
    """`Admin`, `Editor`, `Custom`, ...: the row's role in words."""
    if row.get('type') == 'admin' or row.get('role') == 'admin':
        return 'Admin'
    return dict(ROLE_CHOICES).get(row.get('role') or 'custom', str(row.get('role')).capitalize())


def build_role_cell(row: Dict[str, Any]) -> Any:
    """The Role cell: the role, and whether it is the default role (the user has none of their own)."""
    label = role_label(row)
    if row.get('type') != 'admin' and not row.get('explicit') and label != 'Default':
        return f"{label} (default)"
    return label


def build_teams_cell(teams: Dict[str, str]) -> Any:
    """The user's teams (a manager's marked), or Everyone."""
    return ', '.join(
        team + (' (manager)' if role == 'manager' else '') for team, role in teams.items()
    ) or access.EVERYONE


def build_user_row_menu(username: str) -> Any:
    """The `⋮` menu of a user's row (administrators only)."""
    item = lambda label, action, **kw: dbc.DropdownMenuItem(
        label, id={'type': 'user-action', 'action': action, 'index': username}, **kw,
    )
    return ui.row_menu([
        item('Edit', 'edit'),
        item('Reset password', 'password'),
        dbc.DropdownMenuItem(divider=True),
        item('Delete', 'delete', class_name='text-danger'),
    ], label=f'Actions for {username}')


def build_users_table(
    rows: List[Dict[str, Any]],
    who: access.Viewer,
    show_email: bool,
) -> Any:
    """
    The users as a table: User, then for administrators Role; Teams; Email (for administrators
    and team managers, each address only where they may see it); and the administrators' menu.
    """
    who, me, admin = _viewer_fields(who)
    header = (
        ['User'] + (['Role'] if admin else []) + ['Teams'] + (['Email'] if show_email else [])
        + ([html.Span('Actions', className='visually-hidden')] if admin else [])
    )
    body = []
    for row in rows:
        name = row['username']
        cells = [html.Td(
            [html.A(name, href='/dash/users/' + name, className='console-name-link')]
            + ([html.Span(' (you)', className='text-muted')] if me and name == me else [])
        )]
        if admin:
            cells.append(ui.cell('Role', build_role_cell(row)))
        cells.append(ui.cell('Teams', build_teams_cell(row.get('teams') or {})))
        if show_email:
            email = row['email'] if (admin or email_visible(who, row)) else None
            cells.append(ui.cell('Email', email or None))
        if admin:
            cells.append(html.Td(build_user_row_menu(name), className='mrsm-cell-actions'))
        body.append(html.Tr(cells, id={'type': 'user-row', 'index': name}))
    return ui.table(header, body, className='mrsm-table-list', id='users-table')


def build_users_listing(
    search_term: Optional[str],
    page: int = 1,
    viewer_info: Optional[access.Viewer] = None,
) -> Tuple[Any, int, int]:
    """
    Build the users table for a viewer (everyone, or the users they may see) and return it
    along with the total page count and total user count.
    """
    viewer, _, _ = _viewer_fields(viewer_info)
    try:
        teams = team_records.list_teams()
    except Exception:
        teams = []
    rows = visible_user_rows(get_user_rows(teams=teams), viewer_info, teams)
    show_email = sees_any_email(viewer_info, teams)
    if search_term:
        term = search_term.lower()
        rows = [
            row for row in rows
            if term in row['username'].lower()
            or (show_email and email_visible(viewer_info, row) and term in str(row['email'] or '').lower())
            or any(term in team.lower() for team in (row.get('teams') or {}))
        ]
    total = len(rows)
    total_pages = max(1, (total + USERS_PER_PAGE - 1) // USERS_PER_PAGE)
    page = max(1, min(page, total_pages))
    page_rows = rows[(page - 1) * USERS_PER_PAGE:page * USERS_PER_PAGE]
    if not page_rows:
        title = f"No users match '{search_term}'." if search_term else 'No users'
        return ui.empty_state(title), total_pages, total
    return (
        build_users_table(
            page_rows,
            who=viewer,
            show_email=show_email,
        ),
        total_pages,
        total,
    )


def build_user_detail(username: str, viewer_info: Optional[access.Viewer] = None) -> Any:
    """
    Build the detail view for a single user (shareable URL): only a user the viewer may see.
    """
    _, viewer_username, is_admin = _viewer_fields(viewer_info)
    back = ('Users', '/dash/users')
    try:
        teams = team_records.list_teams()
    except Exception:
        teams = []
    rows = {row['username']: row for row in visible_user_rows(get_user_rows(teams=teams), viewer_info, teams)}
    if username not in rows:
        return ui.page_header(f"404: User '{username}' not found.", back=back)

    row = rows[username]
    is_self = username == viewer_username
    facts = []
    if is_admin or is_self:
        facts.append(('Role', build_role_cell(row)))
    facts.append(('Teams', build_teams_cell(row.get('teams') or {})))
    if row.get('email') and (is_admin or is_self or email_visible(viewer_info, row)):
        facts.append(('Email', row['email']))
    plugin_names = _get_user_plugins(username)
    links: List[Any] = []
    for name in plugin_names:
        links += ([', '] if links else []) + [dcc.Link(name, href='/dash/plugins/' + name)]
    facts.append(('Plugins', links or 'None'))
    return html.Div([
        ui.page_header(username, back=back),
        html.Dl(
            [item for label, value in facts for item in (html.Dt(label), html.Dd(value))],
            className='mrsm-panel user-facts',
        ),
    ])


def build_teams_table(
    teams: List[Dict[str, Any]],
    who: access.Viewer,
    pipe_counts: Optional[Dict[Optional[str], int]] = None,
    users_count: Optional[int] = None,
) -> Any:
    """
    The teams: Team, Members, Managers and Pipes, with each team's `⋮` menu (Members for its
    managers and administrators; Rename and Delete for administrators, never for Everyone).
    """
    _, username, is_admin = _viewer_fields(who)
    pipe_counts = pipe_counts or {}
    header = [
        'Team', html.Th('Members', className='mrsm-num'), 'Managers',
        html.Th('Pipes', className='mrsm-num'), 'Isolated', 'Default instance',
        html.Th(html.Span('Actions', className='visually-hidden')),
    ]
    body = []
    for team in teams:
        name = team['name']
        members = team['members']
        attributes = team.get('attributes', None) or {}
        managers = sorted(username for username, role in members.items() if role == 'manager')
        count = users_count if team['builtin'] else len(members)
        items = []
        if may_manage_team(who, team):
            items.append(dbc.DropdownMenuItem(
                'Members', id={'type': 'team-action', 'action': 'members', 'index': name},
            ))
        if (secret_button := team_secrets_button(team, username)) is not None:
            items.append(secret_button)
        if is_admin and not team['builtin']:
            items += [
                dbc.DropdownMenuItem(
                    'Settings', id={'type': 'team-action', 'action': 'settings', 'index': name},
                ),
                dbc.DropdownMenuItem(
                    'Rename', id={'type': 'team-action', 'action': 'rename', 'index': name},
                ),
                dbc.DropdownMenuItem(divider=True),
                dbc.DropdownMenuItem(
                    'Delete', id={'type': 'team-action', 'action': 'delete', 'index': name},
                    class_name='text-danger',
                ),
            ]
        pipes_count = pipe_counts.get(None if team['builtin'] else name, 0)
        body.append(html.Tr(
            [
                html.Td(html.Span(name, className='team-name')),
                ui.cell('Members', f'{count:,}' if count is not None else 'Every user', className='mrsm-num'),
                ui.cell('Managers', ', '.join(managers) or None),
                ui.cell('Pipes', f'{pipes_count:,}', className='mrsm-num'),
                ui.cell('Isolated', 'Yes' if attributes.get('isolated') and not team['builtin'] else None),
                ui.cell('Default instance', attributes.get('instance') or None),
                html.Td(
                    ui.row_menu(items, label=f'Actions for {name}') if items else None,
                    className='mrsm-cell-actions',
                ),
            ],
            id={'type': 'team-row', 'index': name},
        ))
    return ui.table(header, body, className='mrsm-table-list', id='teams-table')


def build_team_settings_fields(prefix: str) -> List[Any]:
    """
    The settings a team is created with and edited to (`prefix`: `teams-new` or
    `teams-settings`): isolation, the connectors and plugins it may use, and whether its members
    may install plugins. Their options are filled when the dialog opens.
    """
    return [
        dbc.Switch(id=f'{prefix}-isolated', label="Hide Everyone's pipes, jobs, connectors and plugins",
                   value=True, class_name='team-setting-switch'),
        ui.field('Connectors', dcc.Dropdown(
            id=f'{prefix}-connectors', multi=True, options=[], value=[],
            placeholder='None',
        ), f'{prefix}-connectors'),
        ui.field('Plugins', dcc.Dropdown(
            id=f'{prefix}-plugins', multi=True, options=[], value=[],
            placeholder='None',
        ), f'{prefix}-plugins'),
        dbc.Switch(id=f'{prefix}-plugins-write', label='Members install, edit and upload plugins',
                   value=False, class_name='team-setting-switch'),
    ]


def build_team_members_editor(team: Dict[str, Any], user_names: List[str]) -> Any:
    """
    A team's members in the Members dialog: each with Member / Manager and Remove, then Add (a
    user and a role). Everyone lists only its managers (every user is a member).
    """
    rows = []
    for username, role in sorted(team['members'].items()):
        if team['builtin'] and role != 'manager':
            continue
        rows.append(html.Tr([
            html.Td(username),
            html.Td(dbc.Select(
                id={'type': 'team-member-role', 'index': username},
                options=[{'label': 'Member', 'value': 'member'}, {'label': 'Manager', 'value': 'manager'}]
                if not team['builtin'] else [{'label': 'Manager', 'value': 'manager'},
                                               {'label': 'Member', 'value': 'member'}],
                value=role,
                class_name='custom-select',
            )),
            html.Td(dbc.Button(
                'Remove', id={'type': 'team-member-remove', 'index': username},
                color='link', size='sm', class_name='text-danger',
            ), className='mrsm-cell-actions'),
        ], id={'type': 'team-member-row', 'index': username}))
    listed = set(team['members'])
    candidates = [name for name in user_names if name not in listed]
    table = ui.table(['Member', 'Role', ''], rows, id='team-members-table') if rows else None
    if not candidates:
        return html.Div([table])
    add_row = html.Div(
        [
            dcc.Dropdown(
                id='team-add-member',
                options=[{'label': name, 'value': name} for name in candidates],
                value=None,
                placeholder='User',
                searchable=True,
                clearable=True,
                className='team-add-member',
            ),
            dbc.Select(
                id='team-add-role',
                options=(
                    [{'label': 'Manager', 'value': 'manager'}] if team['builtin']
                    else [{'label': 'Member', 'value': 'member'}, {'label': 'Manager', 'value': 'manager'}]
                ),
                value=('manager' if team['builtin'] else 'member'),
                class_name='custom-select team-add-role',
            ),
            dbc.Button('Add', id='team-add-button', color='primary', n_clicks=0),
        ],
        className='team-add-row',
    )
    return html.Div([table, add_row])


########################################################################################
# The dialogs (one of each per page, aimed at a user or a team by a store).
########################################################################################

def _modal(modal_id: str, title_id: str, body: List[Any], footer: List[Any], size: Optional[str] = None) -> dbc.Modal:
    return dbc.Modal(
        [
            dbc.ModalHeader(dbc.ModalTitle(id=title_id)),
            dbc.ModalBody(body),
            dbc.ModalFooter(footer),
        ],
        id=modal_id,
        is_open=False,
        fullscreen='sm-down',
        size=size,
        class_name='users-modal',
    )


def build_permissions_grid(grid_id: Any, values: Optional[List[str]] = None) -> Any:
    """The permissions as checklists by group (the Edit dialog's grid)."""
    values = list(values or [])
    groups = []
    for group, items in access.PERMISSION_GROUPS:
        groups.append(html.Fieldset(
            [
                html.Legend(group, className='users-permissions-legend'),
                dbc.Checklist(
                    id={'type': grid_id, 'index': group},
                    options=[{'label': label, 'value': permission} for permission, label in items],
                    value=[permission for permission, _ in items if permission in values],
                    class_name='users-permissions-checklist',
                ),
            ],
            className='users-permissions-group',
        ))
    return html.Div(groups, className='users-permissions-grid', id=f'{grid_id}-div')


def build_users_modals() -> List[Any]:
    """The Add user, Edit, Reset password and Delete dialogs, and the teams' dialogs."""
    type_options = [{'label': 'User', 'value': 'user'}, {'label': 'Admin', 'value': 'admin'}]
    role_options = [{'label': label, 'value': value} for value, label in ROLE_CHOICES]
    return [
        dcc.Store(id='users-target', data=None),
        dcc.Store(id='teams-target', data=None),
        _modal(
            'users-add-modal', 'users-add-title',
            [
                html.Div(id='users-add-alert'),
                ui.field('Username', dbc.Input(id='users-add-username', autoComplete='off'), 'users-add-username'),
                ui.field('Password', dbc.Input(id='users-add-password', type='password', autoComplete='new-password'), 'users-add-password'),
                ui.field('Confirm password', dbc.Input(id='users-add-confirm', type='password', autoComplete='new-password'), 'users-add-confirm'),
                ui.field('Type', dbc.RadioItems(id='users-add-type', options=type_options, value='user', inline=True)),
                ui.field('Role', dbc.Select(id='users-add-role', options=[
                    option for option in role_options if option['value'] != 'custom'
                ], value='default', class_name='custom-select'), 'users-add-role'),
                ui.field('Teams', dcc.Dropdown(id='users-add-teams', options=[], value=[], multi=True,
                                             placeholder=access.EVERYONE)),
                ui.field('Email', dbc.Input(id='users-add-email', type='email', placeholder='name@example.com', autoComplete='off'), 'users-add-email'),
            ],
            [
                dbc.Button('Cancel', id='users-add-cancel', color='secondary'),
                dbc.Button('Add user', id='users-add-submit', color='primary'),
            ],
        ),
        _modal(
            'users-edit-modal', 'users-edit-title',
            [
                html.Div(id='users-edit-alert'),
                ui.field('Type', dbc.RadioItems(id='users-edit-type', options=type_options, value='user', inline=True)),
                html.Div(
                    [
                        ui.field('Role', dbc.Select(id='users-edit-role', options=role_options, value='default',
                                                  class_name='custom-select'), 'users-edit-role'),
                        build_permissions_grid('users-edit-permissions'),
                    ],
                    id='users-edit-rights',
                ),
                ui.field('Teams', dcc.Dropdown(id='users-edit-teams', options=[], value=[], multi=True,
                                             placeholder=access.EVERYONE)),
                ui.field('Manages', dcc.Dropdown(id='users-edit-manages', options=[], value=[], multi=True,
                                               placeholder='No teams')),
                ui.field('Primary team', dbc.Select(id='users-edit-primary', options=[], value=access.EVERYONE,
                                                  class_name='custom-select'), 'users-edit-primary'),
            ],
            [
                dbc.Button('Cancel', id='users-edit-cancel', color='secondary'),
                dbc.Button('Save', id='users-edit-submit', color='primary'),
            ],
            size='lg',
        ),
        _modal(
            'users-password-modal', 'users-password-title',
            [
                html.Div(id='users-password-alert'),
                ui.field('New password', dbc.Input(id='users-password-value', type='password', autoComplete='new-password'), 'users-password-value'),
                ui.field('Confirm password', dbc.Input(id='users-password-confirm', type='password', autoComplete='new-password'), 'users-password-confirm'),
            ],
            [
                dbc.Button('Cancel', id='users-password-cancel', color='secondary'),
                dbc.Button('Reset password', id='users-password-submit', color='primary'),
            ],
        ),
        _modal(
            'users-delete-modal', 'users-delete-title',
            [
                html.Div(id='users-delete-alert'),
                ui.field(['Type ', html.Code(id='users-delete-name'), ' to confirm'],
                         dbc.Input(id='users-delete-input', autoComplete='off'), 'users-delete-input'),
            ],
            [
                dbc.Button('Cancel', id='users-delete-cancel', color='secondary'),
                dbc.Button('Delete', id='users-delete-submit', color='danger', disabled=True),
            ],
        ),
        _modal(
            'teams-new-modal', 'teams-new-title',
            [
                html.Div(id='teams-new-alert'),
                ui.field('Name', dbc.Input(id='teams-new-name', autoComplete='off'), 'teams-new-name'),
                ui.field('Storage', dbc.RadioItems(
                    id='teams-new-storage',
                    options=[{'label': label, 'value': value}
                             for value, label in team_setup.STORAGE_CHOICES],
                    value='instance',
                    inline=True,
                    class_name='team-storage-choices',
                ), 'teams-new-storage'),
                html.Div(
                    [
                        ui.field('Branch from', dbc.Select(id='teams-new-base', options=[], class_name='custom-select'),
                               'teams-new-base'),
                        ui.field(html.Span('Database name', id='teams-new-database-label'),
                               dbc.Input(id='teams-new-database', autoComplete='off'),
                               'teams-new-database'),
                    ],
                    id='teams-new-database-fields',
                    hidden=True,
                ),
                html.Div(
                    ui.field('Default instance', dbc.Select(id='teams-new-instance', options=[], class_name='custom-select'),
                           'teams-new-instance'),
                    id='teams-new-instance-fields',
                ),
                *build_team_settings_fields('teams-new'),
            ],
            [
                dbc.Button('Cancel', id='teams-new-cancel', color='secondary'),
                dbc.Button('Create team', id='teams-new-submit', color='primary'),
            ],
        ),
        _modal(
            'teams-settings-modal', 'teams-settings-title',
            [
                html.Div(id='teams-settings-alert'),
                html.Div(id='teams-settings-database', className='team-settings-database'),
                ui.field('Default instance', dbc.Select(id='teams-settings-instance', options=[], class_name='custom-select'),
                       'teams-settings-instance'),
                *build_team_settings_fields('teams-settings'),
                dcc.Store(id='teams-settings-target'),
            ],
            [
                dbc.Button('Cancel', id='teams-settings-cancel', color='secondary'),
                dbc.Button('Save', id='teams-settings-submit', color='primary'),
            ],
        ),
        _modal(
            'teams-rename-modal', 'teams-rename-title',
            [
                html.Div(id='teams-rename-alert'),
                ui.field('New name', dbc.Input(id='teams-rename-name', autoComplete='off'), 'teams-rename-name'),
            ],
            [
                dbc.Button('Cancel', id='teams-rename-cancel', color='secondary'),
                dbc.Button('Rename', id='teams-rename-submit', color='primary'),
            ],
        ),
        _modal(
            'teams-delete-modal', 'teams-delete-title',
            [
                html.Div(id='teams-delete-alert'),
                html.P(id='teams-delete-consequence'),
                ui.field(['Type ', html.Code(id='teams-delete-name'), ' to confirm'],
                         dbc.Input(id='teams-delete-input', autoComplete='off'), 'teams-delete-input'),
            ],
            [
                dbc.Button('Cancel', id='teams-delete-cancel', color='secondary'),
                dbc.Button('Delete', id='teams-delete-submit', color='danger', disabled=True),
            ],
        ),
        _modal(
            'teams-members-modal', 'teams-members-title',
            [
                html.Div(id='teams-members-alert'),
                html.Div(id='teams-members-body'),
            ],
            [
                dbc.Button('Done', id='teams-members-close', color='secondary'),
            ],
        ),
    ]
