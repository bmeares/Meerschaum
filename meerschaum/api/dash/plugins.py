#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The console's Plugins page views: the tables of the Installed and Repository tabs and the pages of
one published and one installed plugin. Dash-free domain policy, discovery, source editing,
uploading, template creation, version checking, and team ownership reconciliation live
under `meerschaum.api.dash._plugins`.
"""

from __future__ import annotations

from meerschaum.utils.typing import List, Tuple, Optional, Dict, Any
from meerschaum.utils.packages import import_dcc, import_html
from meerschaum.api import debug, get_api_connector, endpoints, CHECK_UPDATE
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc
from meerschaum.core import Plugin
from meerschaum.api.dash import ui
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.plugin_sources import build_source_browser, language_label
from meerschaum.api.dash.plugin_publish import build_publish_dialog
from meerschaum.api.dash._plugins import _fs, _lifecycle
from meerschaum.api.dash._plugins._policy import PluginRights

PLUGINS_PER_PAGE: int = 20

REPOSITORY_HREF: str = '/dash/plugins?tab=repository'


def _action_id(action: str, name: str) -> Dict[str, str]:
    """The ID of a button of `callbacks/plugins.py::plugin_action_click`."""
    return {'type': 'plugin-action', 'action': action, 'index': name}


########################################################################################
# Installed plugins.
########################################################################################

def build_installed_plugins_table(
    plugins: List[Dict[str, Any]],
    admin: bool = False,
    manageable: Optional[Any] = None,
) -> Any:
    """
    The Installed tab's table. A plugin's page link and its actions are shown for every plugin to
    administrators (`admin`), else for the plugins named in `manageable`.
    """
    manageable = {plugin['name'] for plugin in plugins} if admin else set(manageable or [])
    rows = []
    for plugin in plugins:
        name = plugin['name']
        managed = name in manageable
        packages_text, packages_missing = _lifecycle.packages_label(plugin)
        cells = [
            html.Td(
                dcc.Link(
                    name,
                    href='/dash/plugins/installed/' + name,
                    className='console-name-link',
                ) if managed else name,
                className='plugin-name',
            ),
            ui.cell('Version', plugin['version'] or '—'),
            ui.cell('Language', language_label(plugin['kind'])),
            ui.cell('Provides', html.Div(
                [_load_state(plugin)] + [ui.tag(item) for item in plugin['provides']]
                if plugin['provides'] or _load_state(plugin) else '—',
                className='plugin-tags',
            )),
            ui.cell('Packages', (
                ui.status('warning', packages_text) if packages_missing else packages_text
            )),
        ]
        if manageable:
            cells.append(html.Td(
                html.Div(
                    installed_plugin_actions(plugin, may_install_packages=admin),
                    className='plugin-row-actions',
                ) if managed else None,
                className='mrsm-cell-actions',
            ))
        rows.append(html.Tr(cells, id={'type': 'installed-plugin-row', 'index': name}))
    header = ['Plugin', 'Version', 'Language', 'Provides', 'Packages']
    if manageable:
        header.append(html.Th(html.Span('Actions', className='visually-hidden')))
    return html.Div(
        [ui.table(
            header, rows, id='installed-plugins-table', className='mrsm-table-list plugins-table',
        )]
        + ([update_check_store([p for p in plugins if p['name'] in manageable])] if manageable else [])
    )


def _load_state(plugin: Dict[str, Any]) -> Any:
    """`Failed to load` or `Not loaded`, or `None` for a plugin that works."""
    if plugin.get('import_error'):
        return ui.status('failed', 'Failed to load')
    if plugin.get('not_loaded'):
        return ui.status('warning', 'Not loaded')
    return None


def installed_plugin_actions(
    plugin: Dict[str, Any],
    may_install_packages: bool = False,
    page: bool = False,
) -> List[Any]:
    """
    An installed plugin's actions, in its row or (`page`) in its page's header: Install packages
    when some are missing, else Update once the update check found one, as a button; the rest in
    its `⋮` menu.
    """
    name = plugin['name']
    install = bool(may_install_packages and plugin.get('missing'))
    size = {} if page else {'size': 'sm'}
    menu, buttons = [], []
    if plugin.get('origin'):
        update = html.Button(
            'Update',
            type='button',
            title=f"Update {name}",
            id=_action_id('update', name),
            className=(
                'dropdown-item' if install
                else 'btn btn-secondary' + ('' if page else ' btn-sm')
            ),
            **{'aria-label': f"Update {name}"},
        )
        (menu if install else buttons).append(html.Span(
            update,
            id={'type': 'plugin-update-slot', 'index': name},
            className='plugin-update-slot',
            hidden=True,
        ))
    if install:
        buttons.append(dbc.Button(
            'Install packages', id=_action_id('packages', name), color='secondary', **size,
        ))
    menu.append(dbc.DropdownMenuItem(
        'Uninstall', id=_action_id('uninstall', name), class_name='text-danger',
    ))
    more = ui.row_menu(menu, f"More actions for {name}")
    return [more] + buttons if page else buttons + [more]


def update_check_store(plugins: List[Dict[str, Any]]) -> Any:
    """The installed plugins with an origin, which the update check reads after the page shows."""
    return dcc.Store(
        id='plugins-update-check',
        data=[plugin['name'] for plugin in plugins if plugin.get('origin')],
    )


def build_installed_plugins_tab(rights: PluginRights) -> Any:
    """The Installed tab: the table, or a short empty state."""
    try:
        plugins = [
            plugin for plugin in _lifecycle.get_installed_plugins()
            if rights.can_see(plugin['name'])
        ]
        manageable = rights.manageable_names([plugin['name'] for plugin in plugins])
    except Exception as e:
        return alert_from_success_tuple((False, f"Failed to read the installed plugins: {e}"))
    if not plugins:
        return ui.empty_state('No plugins installed', dbc.Button(
            'Browse the repository', id='plugins-browse-repository-button', color='secondary',
        ))
    return build_installed_plugins_table(
        plugins, admin=rights.manages_everything, manageable=manageable,
    )


########################################################################################
# Repository.
########################################################################################

def _repository_record(name: str) -> Dict[str, Any]:
    """A published plugin's `name`, `version`, `publisher` and `description`."""
    conn = get_api_connector()
    plugin = Plugin(name)
    publisher = conn.get_plugin_username(plugin, debug=debug)
    return {
        'name': name,
        'version': (conn.get_plugin_version(plugin, debug=debug) or '').strip(),
        'publisher': str(publisher) if publisher is not None else None,
        'description': (conn.get_plugin_attributes(plugin, debug=debug) or {}).get('description') or '',
    }


def _install_states(names: List[str], rights: PluginRights) -> Dict[str, Tuple[bool, bool]]:
    """`{name: (installed here, may be installed or reinstalled)}` for who may install plugins."""
    if not (rights.manages_everything or rights.can_manage_any):
        return {}
    installed = _lifecycle.installed_versions()
    return {name: (name in installed, rights.can_install(name, installed)) for name in names}


def repository_plugin_actions(
    record: Dict[str, Any],
    username: Optional[str],
    installed: bool = False,
    can_install: bool = False,
    page: bool = False,
) -> List[Any]:
    """
    A published plugin's actions, in its row or (`page`) in its page's header: Install as a
    button; Reinstall, Download and, for its publisher, Delete in its `⋮` menu.
    """
    name = record['name']
    menu = [dbc.DropdownMenuItem('Reinstall', id=_action_id('reinstall', name))] if (
        installed and can_install
    ) else []
    menu.append(dbc.DropdownMenuItem(
        'Download', href=endpoints['plugins'] + '/' + name, external_link=True,
    ))
    if username and username == record['publisher']:
        menu += [
            dbc.DropdownMenuItem(divider=True),
            dbc.DropdownMenuItem(
                'Delete', id={'type': 'plugin-delete', 'index': name}, class_name='text-danger',
            ),
        ]
    more = ui.row_menu(menu, f"More actions for {name}")
    if installed or not can_install:
        return [more]
    install = dbc.Button(
        'Install',
        id=_action_id('install', name),
        **({'color': 'primary'} if page else {'color': 'secondary', 'size': 'sm'}),
    )
    return [more, install] if page else [install, more]


def _publisher_link(username: Optional[str]) -> Any:
    return dcc.Link(username, href='/dash/users/' + username) if username else '—'


def build_repository_table(
    records: List[Dict[str, Any]],
    username: Optional[str],
    states: Optional[Dict[str, Tuple[bool, bool]]] = None,
) -> Any:
    """The Repository tab's table of published plugins (`states`: `_install_states`)."""
    states = states or {}
    rows = []
    for record in records:
        name = record['name']
        installed, can_install = states.get(name, (False, False))
        rows.append(html.Tr(
            [
                html.Td(
                    dcc.Link(name, href='/dash/plugins/' + name, className='console-name-link'),
                    className='plugin-name',
                ),
                ui.cell('Version', record['version'] or '—'),
                ui.cell('Publisher', _publisher_link(record['publisher']), className='plugin-publisher'),
                html.Td(html.Div(record['description'], className='plugin-summary')
                        if record['description'] else None),
                ui.cell('State', ui.status('ok', 'Installed') if installed else None),
                html.Td(
                    html.Div(
                        repository_plugin_actions(record, username, installed, can_install),
                        className='plugin-row-actions',
                    ),
                    className='mrsm-cell-actions',
                ),
            ],
            id={'type': 'repository-plugin-row', 'index': name},
        ))
    return ui.table(
        [
            'Plugin', 'Version', 'Publisher', 'Description', 'State',
            html.Th(html.Span('Actions', className='visually-hidden')),
        ],
        rows,
        id='repository-plugins-table',
        className='mrsm-table-list plugins-table',
    )


def build_plugins_listing(
    search_term: Optional[str],
    rights: PluginRights,
    page: int = 1,
    per_page: int = PLUGINS_PER_PAGE,
) -> Tuple[Any, int, int]:
    """The Repository tab's table (or empty state), the number of pages and of plugins."""
    names = rights.visible_names(
        sorted(get_api_connector().get_plugins(search_term=search_term) or [])
    )
    total_pages = max(1, (len(names) + per_page - 1) // per_page)
    if not names:
        content = (
            ui.empty_state(f"No plugins match '{search_term}'") if search_term
            else ui.empty_state('No plugins published', dbc.Button(
                'Plugins guide',
                href='https://meerschaum.io/reference/plugins/',
                target='_blank',
                rel='noreferrer noopener',
                external_link=True,
                color='secondary',
            ))
        )
        return content, total_pages, 0
    start = (max(1, min(page, total_pages)) - 1) * per_page
    names_shown = names[start:start + per_page]
    table = build_repository_table(
        [_repository_record(name) for name in names_shown],
        getattr(rights.viewer, 'username', None),
        _install_states(names_shown, rights),
    )
    return table, total_pages, len(names)


def _facts(items: List[Tuple[str, Any]]) -> Any:
    """A plugin's facts: each label with its value."""
    children = []
    for label, value in items:
        children += [html.Dt(label), html.Dd(value)]
    return html.Dl(children, className='plugin-detail-properties')


def build_plugin_detail(plugin_name: str, rights: PluginRights) -> Any:
    """A published plugin's page. A plugin hidden from the viewer reads as a missing one."""
    hidden = not rights.can_see(plugin_name)
    existing = [] if hidden else (get_api_connector().get_plugins(search_term=plugin_name) or [])
    if plugin_name not in existing:
        return ui.empty_state(
            f"No plugin named '{plugin_name}'",
            dcc.Link('Plugins', href=REPOSITORY_HREF, className='btn btn-secondary'),
        )
    username = getattr(rights.viewer, 'username', None)
    record = _repository_record(plugin_name)
    installed, can_install = _install_states([plugin_name], rights).get(plugin_name, (False, False))
    return html.Div([
        ui.page_header(
            plugin_name,
            back=('Plugins', REPOSITORY_HREF),
            meta=ui.status('ok', 'Installed') if installed else None,
            actions=repository_plugin_actions(record, username, installed, can_install, page=True),
        ),
        _plugin_description(record['description']),
        _description_editor(record) if username and username == record['publisher'] else None,
        _facts([
            ('Version', record['version'] or 'Not declared'),
            ('Publisher', _publisher_link(record['publisher'])),
            ('Command', html.Code(f"mrsm install plugin {plugin_name} -r api:<label>")),
        ]),
        build_source_browser('repository', plugin_name, rights),
    ], className='plugin-detail')


def _description_editor(record: Dict[str, Any]) -> Any:
    """The publisher's form for the description (`callbacks/plugins.py::edit_plugin_description`)."""
    name = record['name']
    return html.Details([
        html.Summary('Edit description'),
        html.Label(
            [
                html.Span('Description', className='visually-hidden'),
                dbc.Textarea(
                    value=record['description'],
                    rows=6,
                    id={'type': 'description-textarea', 'index': name},
                ),
            ],
            className='plugin-description-field',
        ),
        dbc.Button('Save', color='secondary', id={'type': 'edit-button', 'index': name}),
        html.Div(id={'type': 'edit-alert-div', 'index': name}, className='plugin-description-alert'),
    ], className='plugin-description-editor')


########################################################################################
# An installed plugin's page.
########################################################################################

def build_installed_plugin_detail(
    name: str,
    rights: PluginRights,
    selected: Optional[str] = None,
    edit: bool = False,
    created: bool = False,
) -> Any:
    """An installed plugin's metadata and source, restricted to those who may manage it."""
    def refusal(title):
        return ui.empty_state(
            title, dcc.Link('Plugins', href='/dash/plugins', className='btn btn-secondary'),
        )

    installed = next(
        (
            plugin for plugin in _lifecycle.get_installed_plugins()
            if plugin['name'] == name
        ),
        None,
    ) if _fs.is_safe_plugin_name(name) and rights.can_see(name) else None
    if not installed:
        return refusal('This plugin is not installed.')
    if not rights.can_read_source('installed', name):
        return refusal("Installed source is available to administrators and the plugin's team.")
    from meerschaum.api.dash.connector_listing import mask_text
    actions = installed_plugin_actions(
        installed, may_install_packages=rights.manages_everything, page=True,
    )
    actions.append(dbc.Button('Publish', id='plugin-publish-open', n_clicks=0, color='primary'))
    missing = set(installed['missing'])
    requirements = [
        ui.status('warning', f"{item} (missing)") if item in missing else ui.tag(item)
        for item in installed['required'] + installed.get('plugin_requirements', [])
    ]
    return html.Div([
        ui.page_header(
            name,
            back=('Plugins', '/dash/plugins'),
            meta=_load_state(installed) or ui.status('ok', 'Installed'),
            actions=actions,
        ),
        dbc.Alert(mask_text(str(installed['import_error'])[:2000]), color='danger')
        if installed.get('import_error') else None,
        _plugin_description(
            installed.get('description') or _lifecycle.installed_description(name, rights)
        ),
        _facts([
            ('Version', installed['version'] or 'Not declared'),
            ('Language', language_label(installed['kind'])),
            ('Layout', 'Single file' if installed['layout'] == 'file' else 'Package'),
            ('Installed from', mask_text(installed.get('origin') or 'Local files')),
            ('Provides', html.Div(
                [ui.tag(item) for item in installed['provides']] or '—', className='plugin-tags',
            )),
            ('Requires', html.Div(requirements or '—', className='plugin-tags')),
        ]),
        build_source_browser(
            'installed',
            name,
            rights,
            selected=selected,
            edit=edit,
            notice=(
                dbc.Alert(
                    f"Created plugin '{name}'.",
                    color='success',
                    dismissable=True,
                    id='plugin-created-alert',
                ) if created else None
            ),
        ),
        build_publish_dialog(name, installed.get('origin'), rights),
        update_check_store([installed]) if installed.get('origin') else None,
    ], className='plugin-detail')


def _plugin_description(value):
    text = str(value or '').strip()
    if not text:
        return None
    first = text.split('\n\n', 1)[0]
    preview = first[:500] + ('…' if len(first) > 500 else '')
    return html.Div([
        html.P(preview),
        html.Details([html.Summary('Full description'), html.Pre(text)]) if text != preview else None,
    ], className='plugin-detail-description')
