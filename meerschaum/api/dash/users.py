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

`_user_records` reads and updates users and teams through the instance connector.
"""

from __future__ import annotations

from meerschaum.utils.typing import List, Tuple, Optional, Dict, Any
from meerschaum.utils.packages import import_dcc, import_html
from meerschaum.api import CHECK_UPDATE
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc
from meerschaum.api.dash import access, ui, teams as team_records
from meerschaum.api.dash import team_setup
from meerschaum.api.dash.team_widgets import team_secrets_button
from . import _user_records
from ._user_records import (
    normalize_user_type, get_user_rows, admin_usernames, check_last_admin, visible_user_rows,
    email_visible, sees_any_email, validate_new_user, add_user, change_user_type,
    set_user_rights, set_user_teams, reset_user_password, remove_user, end_user_sessions,
    team_pipe_counts, team_job_count, visible_teams, may_manage_team, validate_team_name,
    _viewer_fields, _get_user_plugins,
)

EMAIL_REGEX = _user_records.EMAIL_REGEX
validate_password = _user_records.validate_password

### Keep the published module path for API documentation and pickling.
for _function in (
    normalize_user_type, get_user_rows, admin_usernames, check_last_admin, visible_user_rows,
    email_visible, sees_any_email, validate_new_user, add_user, change_user_type,
    set_user_rights, set_user_teams, reset_user_password, remove_user, end_user_sessions,
    team_pipe_counts, team_job_count, visible_teams, may_manage_team, validate_team_name,
):
    _function.__module__ = __name__
del _function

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

########################################################################################
# The page.
########################################################################################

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
