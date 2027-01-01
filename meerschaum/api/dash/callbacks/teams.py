"""Create, configure, rename and delete teams and edit team membership."""

from __future__ import annotations

import dash_bootstrap_components as dbc
from dash import no_update
from dash.dependencies import Input, Output, State, ALL
from dash.exceptions import PreventUpdate

from meerschaum.api import CHECK_UPDATE, get_api_connector
from meerschaum.api.dash import access, account_access, team_setup
from meerschaum.api.dash import teams as team_records, users as user_records
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.users import (
    build_team_members_editor, validate_team_name, team_pipe_counts,
    team_job_count,
)
from meerschaum.utils.packages import attempt_import, import_html
from meerschaum.utils.typing import Optional, Any, Dict, List

dash = attempt_import('dash', lazy=False, check_update=CHECK_UPDATE)
html = import_html(check_update=CHECK_UPDATE)

group = CallbackGroup()


NO_INSTANCE = 'None'


def _done_alert(message: str, note: Optional[str] = None) -> Any:
    """A success alert, or a warning that names what did not follow (e.g. Grafana)."""
    if not note:
        return alert_from_success_tuple((True, message))
    return dbc.Alert(
        [html.Div(message), html.Div(str(note))],
        id='success-alert',
        dismissable=True,
        fade=True,
        is_open=True,
        color='warning',
    )


def _team_by_name(name: Optional[str]) -> Optional[Dict[str, Any]]:
    if not name:
        return None
    try:
        return next((team for team in team_records.list_teams() if team['name'] == name), None)
    except Exception:
        return None


TEAM_DIALOG_OUTPUTS = (
    Output('teams-new-modal', 'is_open'),
    Output('teams-rename-modal', 'is_open'),
    Output('teams-delete-modal', 'is_open'),
    Output('teams-members-modal', 'is_open'),
    Output('teams-target', 'data'),
    Output('teams-new-title', 'children'),
    Output('teams-rename-title', 'children'),
    Output('teams-delete-title', 'children'),
    Output('teams-members-title', 'children'),
    Output('teams-delete-name', 'children'),
    Output('teams-delete-consequence', 'children'),
    Output('teams-members-body', 'children'),
    Output('teams-new-name', 'value'),
    Output('teams-rename-name', 'value'),
    Output('teams-delete-input', 'value'),
    Output('teams-new-alert', 'children'),
    Output('teams-rename-alert', 'children'),
    Output('teams-delete-alert', 'children'),
    Output('teams-members-alert', 'children'),
)


def _team_dialog(which: Optional[str] = None, team: Optional[Dict[str, Any]] = None,
                 consequence: str = '', members_body: Any = None):
    name = (team or {}).get('name', '')
    target = {'team': name, 'action': which} if which and which != 'new' else None
    return (
        which == 'new',
        which == 'rename',
        which == 'delete',
        which == 'members',
        target,
        'New team',
        ['Rename team ', html.B(name)],
        ['Delete team ', html.B(name), '?'],
        ['Members of ', html.B(name)],
        name,
        consequence,
        members_body if members_body is not None else [],
        '', name, '',
        [], [], [], [],
    )


def delete_consequence(name: str) -> str:
    """`3 pipes and 1 job move to Everyone.`: what deleting a team does."""
    pipes = team_pipe_counts().get(name, 0)
    jobs = team_job_count(name)
    parts = []
    if pipes:
        parts.append(f"{pipes} pipe{'s' if pipes != 1 else ''}")
    if jobs:
        parts.append(f"{jobs} job{'s' if jobs != 1 else ''}")
    if not parts:
        return "The team has no pipes or jobs."
    return f"{' and '.join(parts)} move to {access.EVERYONE}."


@group.callback(
    *TEAM_DIALOG_OUTPUTS,
    Input('teams-new-button', 'n_clicks'),
    Input({'type': 'team-action', 'action': ALL, 'index': ALL}, 'n_clicks'),
    Input('teams-new-cancel', 'n_clicks'),
    Input('teams-rename-cancel', 'n_clicks'),
    Input('teams-delete-cancel', 'n_clicks'),
    Input('teams-members-close', 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def open_teams_dialog(new_clicks, action_clicks, *cancel_clicks_and_session):
    """New team, or a team's Rename / Delete (administrators) or Members (and its managers)."""
    session_store_data = cancel_clicks_and_session[-1]
    ctx = dash.callback_context
    if not ctx.triggered or not ctx.triggered[0]['value']:
        raise PreventUpdate
    trigger = ctx.triggered_id
    if trigger in ('teams-new-cancel', 'teams-rename-cancel', 'teams-delete-cancel', 'teams-members-close'):
        return _team_dialog()
    who = account_access.fresh_viewer(session_store_data)
    if trigger == 'teams-new-button':
        if not account_access.is_admin(who):
            raise PreventUpdate
        return _team_dialog('new')
    if not isinstance(trigger, dict) or trigger.get('type') != 'team-action':
        raise PreventUpdate
    team = _team_by_name(trigger.get('index'))
    action = trigger.get('action')
    if team is None or action not in ('rename', 'delete', 'members'):
        raise PreventUpdate
    if action in ('rename', 'delete') and (not account_access.is_admin(who) or team['builtin']):
        raise PreventUpdate
    if action == 'members':
        if not user_records.may_manage_team(who, team):
            raise PreventUpdate
        return _team_dialog('members', team, members_body=_members_body(team, who))
    if action == 'delete':
        return _team_dialog('delete', team, consequence=delete_consequence(team['name']))
    return _team_dialog('rename', team)


def _members_body(team: Dict[str, Any], who: access.Viewer) -> Any:
    if who.acting_team is not None or who.is_isolated:
        return build_team_members_editor(team, [])
    try:
        user_names = sorted(str(name) for name in (get_api_connector().get_users() or []))
    except Exception:
        user_names = []
    return build_team_members_editor(team, user_names)


def _options(values: List[str]) -> List[Dict[str, str]]:
    return [{'label': value, 'value': value} for value in values]


@group.callback(
    Output('teams-new-base', 'options'),
    Output('teams-new-base', 'value'),
    Output('teams-new-instance', 'options'),
    Output('teams-new-instance', 'value'),
    Output('teams-new-connectors', 'options'),
    Output('teams-new-connectors', 'value'),
    Output('teams-new-plugins', 'options'),
    Output('teams-new-plugins', 'value'),
    Output('teams-new-storage', 'options'),
    Output('teams-new-storage', 'value'),
    Output('teams-new-isolated', 'value'),
    Output('teams-new-plugins-write', 'value'),
    Output('teams-new-database', 'value'),
    Input('teams-new-modal', 'is_open'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def fill_new_team(is_open, session_store_data):
    """When New team opens: the connectors and plugins to choose from, and a blank form."""
    if not is_open or not account_access.is_admin(account_access.fresh_viewer(session_store_data)):
        raise PreventUpdate
    bases = team_setup.database_bases()
    storage = [
        {'label': label, 'value': value, 'disabled': (value != 'instance' and not bases)}
        for value, label in team_setup.STORAGE_CHOICES
    ]
    return (
        _options(bases), (team_setup.default_base() or ''),
        _options([NO_INSTANCE, *team_setup.instance_choices()]), NO_INSTANCE,
        _options(team_setup.connector_choices()), [],
        _options(team_setup.plugin_choices()), [],
        storage, ('database' if bases else 'instance'),
        True, False, '',
    )


@group.callback(
    Output('teams-new-database-fields', 'hidden'),
    Output('teams-new-instance-fields', 'hidden'),
    Output('teams-new-database-label', 'children'),
    Output('teams-new-database', 'placeholder'),
    Input('teams-new-storage', 'value'),
    Input('teams-new-name', 'value'),
)
def show_new_team_storage(storage, name):
    """The fields of the chosen storage; the database (or schema) is named after the team."""
    own = storage in ('database', 'schema')
    return (
        not own,
        own,
        ('Schema name' if storage == 'schema' else 'Database name'),
        team_setup.slug(name),
    )


@group.callback(
    Output('teams-new-modal', 'is_open', allow_duplicate=True),
    Output('teams-new-alert', 'children', allow_duplicate=True),
    Output('users-alert-div', 'children', allow_duplicate=True),
    Output('users-refresh', 'data', allow_duplicate=True),
    Input('teams-new-submit', 'n_clicks'),
    State('teams-new-name', 'value'),
    State('teams-new-storage', 'value'),
    State('teams-new-base', 'value'),
    State('teams-new-database', 'value'),
    State('teams-new-instance', 'value'),
    State('teams-new-isolated', 'value'),
    State('teams-new-connectors', 'value'),
    State('teams-new-plugins', 'value'),
    State('teams-new-plugins-write', 'value'),
    State('users-refresh', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def submit_new_team(
    n_clicks, name, storage, base, database_name, instance, isolated, connectors, plugins,
    plugins_write, refresh, session_store_data,
):
    """Create a team with its storage and settings (administrators)."""
    if not n_clicks:
        raise PreventUpdate
    if not account_access.is_admin(account_access.fresh_viewer(session_store_data)):
        return no_update, alert_from_success_tuple((False, "Only administrators can create teams.")), no_update, no_update
    try:
        existing = team_records.team_names()
    except Exception as e:
        return no_update, alert_from_success_tuple((False, str(e))), no_update, no_update
    valid, message = validate_team_name(name, existing)
    if not valid:
        return no_update, alert_from_success_tuple((False, message)), no_update, no_update
    name = str(name).strip()
    success, message = team_setup.create_team(
        name,
        isolated=bool(isolated),
        storage=str(storage or 'instance'),
        base=(base or None),
        database_name=(database_name or None),
        instance=None if instance in ('', NO_INSTANCE) else instance,
        connectors=(connectors or []),
        plugins=(plugins or []),
        plugins_write=bool(plugins_write),
    )
    if not success:
        return no_update, alert_from_success_tuple((False, message)), no_update, no_update
    access.forget()
    head, _, note = str(message).partition('\n')
    return False, [], _done_alert(head, note or None), (refresh or 0) + 1


@group.callback(
    Output('teams-settings-modal', 'is_open'),
    Output('teams-settings-title', 'children'),
    Output('teams-settings-target', 'data'),
    Output('teams-settings-alert', 'children'),
    Output('teams-settings-database', 'children'),
    Output('teams-settings-instance', 'options'),
    Output('teams-settings-instance', 'value'),
    Output('teams-settings-isolated', 'value'),
    Output('teams-settings-connectors', 'options'),
    Output('teams-settings-connectors', 'value'),
    Output('teams-settings-plugins', 'options'),
    Output('teams-settings-plugins', 'value'),
    Output('teams-settings-plugins-write', 'value'),
    Input({'type': 'team-action', 'action': ALL, 'index': ALL}, 'n_clicks'),
    Input('teams-settings-cancel', 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def open_team_settings(action_clicks, cancel_clicks, session_store_data):
    """A team's Settings (administrators): what it is isolated from and what it may use."""
    ctx = dash.callback_context
    if not ctx.triggered or not ctx.triggered[0]['value']:
        raise PreventUpdate
    trigger = ctx.triggered_id
    keep = [no_update] * 11
    if trigger == 'teams-settings-cancel':
        return [False, no_update] + keep
    if not isinstance(trigger, dict) or trigger.get('action') != 'settings':
        raise PreventUpdate
    if not account_access.is_admin(account_access.fresh_viewer(session_store_data)):
        raise PreventUpdate
    team = _team_by_name(trigger.get('index'))
    if team is None or team['builtin']:
        raise PreventUpdate
    settings = team_setup.team_settings(team.get('attributes'))
    database = settings['database']
    described = []
    if database:
        kind = str(database.get('kind', 'database'))
        named = database.get('schema') if kind == 'schema' else database.get('database')
        described = [
            html.Span(f"{kind.capitalize()} "), html.B(str(named)),
            html.Span(f" ({database.get('connector', '')})"),
        ]
    ### Options keep what is stored, even a connector or plugin that no longer exists.
    instances = list(dict.fromkeys(
        team_setup.instance_choices() + ([settings['instance']] if settings['instance'] else [])
    ))
    connectors = list(dict.fromkeys(team_setup.connector_choices() + settings['connectors']))
    plugins = list(dict.fromkeys(team_setup.plugin_choices() + settings['plugins']))
    return (
        True,
        ['Settings of ', html.B(team['name'])],
        {'team': team['name']},
        [],
        described,
        _options([NO_INSTANCE, *instances]), (settings['instance'] or NO_INSTANCE),
        settings['isolated'],
        _options(connectors), settings['connectors'],
        _options(plugins), settings['plugins'],
        settings['plugins_write'],
    )


@group.callback(
    Output('teams-settings-modal', 'is_open', allow_duplicate=True),
    Output('teams-settings-alert', 'children', allow_duplicate=True),
    Output('users-alert-div', 'children', allow_duplicate=True),
    Output('users-refresh', 'data', allow_duplicate=True),
    Input('teams-settings-submit', 'n_clicks'),
    State('teams-settings-target', 'data'),
    State('teams-settings-instance', 'value'),
    State('teams-settings-isolated', 'value'),
    State('teams-settings-connectors', 'value'),
    State('teams-settings-plugins', 'value'),
    State('teams-settings-plugins-write', 'value'),
    State('users-refresh', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def submit_team_settings(
    n_clicks, target, instance, isolated, connectors, plugins, plugins_write, refresh,
    session_store_data,
):
    """Save a team's settings (administrators)."""
    if not n_clicks or not target or not target.get('team'):
        raise PreventUpdate
    if not account_access.is_admin(account_access.fresh_viewer(session_store_data)):
        return no_update, alert_from_success_tuple((False, "Only administrators can change a team's settings.")), no_update, no_update
    team = _team_by_name(target['team'])
    if team is None or team['builtin']:
        return no_update, alert_from_success_tuple((False, "This team no longer exists.")), no_update, no_update
    success, message = team_setup.edit_team_settings(
        team['name'],
        isolated=bool(isolated),
        instance=None if instance in ('', NO_INSTANCE) else instance,
        connectors=(connectors or []),
        plugins=(plugins or []),
        plugins_write=bool(plugins_write),
    )
    if not success:
        return no_update, alert_from_success_tuple((False, message)), no_update, no_update
    ### A team set up before Grafana was enabled gets its organization here.
    grafana_note = team_setup.ensure_grafana_team(team['name'])
    access.forget()
    head, _, settings_note = str(message).partition('\n')
    notes = '\n'.join(part for part in (settings_note, grafana_note) if part)
    return False, [], _done_alert(head, notes or None), (refresh or 0) + 1


@group.callback(
    Output('teams-rename-modal', 'is_open', allow_duplicate=True),
    Output('teams-rename-alert', 'children', allow_duplicate=True),
    Output('users-alert-div', 'children', allow_duplicate=True),
    Output('users-refresh', 'data', allow_duplicate=True),
    Input('teams-rename-submit', 'n_clicks'),
    State('teams-target', 'data'),
    State('teams-rename-name', 'value'),
    State('users-refresh', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def submit_rename_team(n_clicks, target, new_name, refresh, session_store_data):
    """Rename a team (administrators; never Everyone). Its pipes and jobs follow the new name."""
    if not n_clicks or not target or target.get('action') != 'rename':
        raise PreventUpdate
    if not account_access.is_admin(account_access.fresh_viewer(session_store_data)):
        return no_update, alert_from_success_tuple((False, "Only administrators can rename teams.")), no_update, no_update
    team = _team_by_name(target.get('team'))
    if team is None or team['builtin']:
        return no_update, alert_from_success_tuple((False, "This team cannot be renamed.")), no_update, no_update
    new_name = str(new_name or '').strip()
    if new_name == team['name']:
        return False, [], no_update, no_update
    others = [name for name in team_records.team_names() if name != team['name']]
    valid, message = validate_team_name(new_name, others)
    if not valid:
        return no_update, alert_from_success_tuple((False, message)), no_update, no_update
    attributes = team_setup.get_team_attributes(team['name'])
    success, message = team_records.rename_team(team['name'], new_name)
    if not success:
        return no_update, alert_from_success_tuple((False, message)), no_update, no_update
    ### The team's Grafana organization (its saved id) keeps its dashboards under the new name.
    grafana_note = team_setup.rename_grafana_team(new_name, attributes)
    access.forget()
    message = f"Renamed team '{team['name']}' to '{new_name}'."
    return (
        False, [],
        _done_alert(message, grafana_note),
        (refresh or 0) + 1,
    )


@group.callback(
    Output('teams-delete-submit', 'disabled'),
    Input('teams-delete-input', 'value'),
    State('teams-target', 'data'),
)
def enable_delete_team(typed_name, target):
    """Delete is enabled once the team's name has been typed."""
    return not target or (typed_name or '').strip() != target.get('team')


@group.callback(
    Output('teams-delete-modal', 'is_open', allow_duplicate=True),
    Output('teams-delete-alert', 'children', allow_duplicate=True),
    Output('users-alert-div', 'children', allow_duplicate=True),
    Output('users-refresh', 'data', allow_duplicate=True),
    Input('teams-delete-submit', 'n_clicks'),
    State('teams-target', 'data'),
    State('teams-delete-input', 'value'),
    State('users-refresh', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def submit_delete_team(n_clicks, target, typed_name, refresh, session_store_data):
    """Delete a team (administrators; never Everyone): its pipes and jobs move to Everyone."""
    if not n_clicks or not target or target.get('action') != 'delete':
        raise PreventUpdate
    if not account_access.is_admin(account_access.fresh_viewer(session_store_data)):
        return no_update, alert_from_success_tuple((False, "Only administrators can delete teams.")), no_update, no_update
    team = _team_by_name(target.get('team'))
    if team is None or team['builtin']:
        return no_update, alert_from_success_tuple((False, "This team cannot be deleted.")), no_update, no_update
    if (typed_name or '').strip() != team['name']:
        return no_update, alert_from_success_tuple((False, "Type the team's name to delete it.")), no_update, no_update
    attributes = team_setup.get_team_attributes(team['name'])
    success, message = team_records.delete_team(team['name'])
    if not success:
        return no_update, alert_from_success_tuple((False, message)), no_update, no_update
    ### The team's Grafana organization is retired (its dashboards stay).
    grafana_note = team_setup.retire_grafana_team(team['name'], attributes)
    access.forget()
    return (
        False, [],
        _done_alert(f"Deleted team '{team['name']}'.", grafana_note),
        (refresh or 0) + 1,
    )


@group.callback(
    Output('teams-members-body', 'children', allow_duplicate=True),
    Output('teams-members-alert', 'children', allow_duplicate=True),
    Output('users-refresh', 'data', allow_duplicate=True),
    Input('team-add-button', 'n_clicks', allow_optional=True),
    Input({'type': 'team-member-role', 'index': ALL}, 'value'),
    Input({'type': 'team-member-remove', 'index': ALL}, 'n_clicks'),
    State('team-add-member', 'value', allow_optional=True),
    State('team-add-role', 'value', allow_optional=True),
    State('teams-target', 'data'),
    State('users-refresh', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def edit_team_members(add_clicks, roles, remove_clicks, new_member, new_role, target, refresh, session_store_data):
    """Add a member, change a member's role, or remove a member (the team's managers and admins)."""
    ctx = dash.callback_context
    if not target or target.get('action') != 'members' or not ctx.triggered:
        raise PreventUpdate
    trigger = ctx.triggered_id
    who = account_access.fresh_viewer(session_store_data)
    team = _team_by_name(target.get('team'))
    if team is None or not user_records.may_manage_team(who, team):
        return no_update, alert_from_success_tuple((False, "You may not change this team's members.")), no_update
    if trigger == 'team-add-button':
        if not add_clicks or not new_member:
            raise PreventUpdate
        if who.acting_team is not None:
            full_view = 'All teams (Admin)' if who.is_real_admin else 'All teams'
            return no_update, alert_from_success_tuple((
                False, f"Switch to {full_view} to add members.",
            )), no_update
        users = set(str(name) for name in (get_api_connector().get_users() or []))
        if new_member not in users:
            return no_update, alert_from_success_tuple((False, f"User '{new_member}' does not exist.")), no_update
        role = 'manager' if new_role == 'manager' else 'member'
        if team['builtin'] and role != 'manager':
            raise PreventUpdate
        success, message = team_records.set_team_member(team['name'], new_member, role)
    elif isinstance(trigger, dict) and trigger.get('type') == 'team-member-role':
        username = trigger.get('index')
        value = next((item['value'] for item in ctx.triggered if item.get('value')), None)
        if username not in team['members'] or value not in ('member', 'manager'):
            raise PreventUpdate
        if team['members'].get(username) == value:
            raise PreventUpdate
        ### Everyone's members are every user: a manager made a member is just removed.
        if team['builtin'] and value == 'member':
            success, message = team_records.set_team_member(team['name'], username, None)
        else:
            success, message = team_records.set_team_member(team['name'], username, value)
    elif isinstance(trigger, dict) and trigger.get('type') == 'team-member-remove':
        if not any(remove_clicks or []):
            raise PreventUpdate
        username = trigger.get('index')
        if username not in team['members']:
            raise PreventUpdate
        success, message = team_records.set_team_member(team['name'], username, None)
    else:
        raise PreventUpdate
    access.forget()
    updated = _team_by_name(team['name']) or team
    return (
        _members_body(updated, who),
        (alert_from_success_tuple((False, message)) if not success else []),
        (refresh or 0) + 1,
    )
