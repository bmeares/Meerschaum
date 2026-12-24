#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Custom components of the web console (v4's, on the v5 façade).
"""

from __future__ import annotations

import sys
import contextlib

from meerschaum.utils.packages import attempt_import, import_dcc, import_html
from meerschaum.utils.typing import SuccessTuple, List, Optional, Any, Dict, Tuple
from meerschaum._internal.static import STATIC_CONFIG
from meerschaum.utils.misc import remove_ansi
from meerschaum.api.dash._support import get_shell_intro
from meerschaum.api.dash.viewer import nav_context
from meerschaum.api import endpoints, CHECK_UPDATE, docs_enabled
from meerschaum.connectors import instance_types, _load_builtin_custom_connectors
from meerschaum.utils.misc import get_connector_labels
from meerschaum.config import __doc__ as doc
dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
dex = attempt_import('dash_extensions', lazy=False, check_update=CHECK_UPDATE)
dash_ace = attempt_import('dash_ace', lazy=False, check_update=CHECK_UPDATE)
_load_builtin_custom_connectors()

go_button = dbc.Button('Exec', id='go-button', color='primary', disabled=True,
                       style={'width': '100%', 'display': 'none'})
test_button = dbc.Button('Test', id='test-button', color='danger', style={'display': 'none'})
show_pipes_button = dbc.Button(
    'Pipes',
    id='get-pipes-button',
    color='info',
    style={'width': '100%'},
)
show_jobs_button = dbc.Button(
    'Jobs',
    id='get-jobs-button',
    color='success',
    style={'width': '100%'},
)
cancel_button = dbc.Button(
    html.Span('>_', role='img', **{'aria-label': 'Terminal'}),
    id='cancel-button',
    color='dark',
    style={'width': '100%', 'background-color': 'black', 'display': 'none'},
)
show_webterm_button = dbc.Button(
    html.Span('>_', role='img', **{'aria-label': 'Terminal'}),
    id='show-webterm-button',
    color='dark',
    title='Terminal',
    style={'background-color': 'black'},
)
show_pipelines_button = dbc.Button('Pipelines', id='get-pipelines-button',
                                    color='warning', style={'width': '100%'})
### A grid sized by its card (`.console-actions` in `dash.css`): four columns, then two, then one,
### so a label never wraps and the terminal button stays beside Exec. (Plugins, Users and Runs,
### once under a "More" menu here, are pages of the top navigation.)
bottom_buttons_content = dbc.Card(
    dbc.CardBody(
        html.Div(
            [
                dbc.ButtonGroup(
                    [go_button, show_webterm_button],
                    className='console-actions-exec',
                ),
                show_pipes_button,
                show_jobs_button,
                show_pipelines_button,
            ],
            className='console-actions',
        ),
        className='console-actions-card',
    )
)
console_div = html.Div(
    id='console-div',
    children=[html.Pre(get_shell_intro(), id='console-pre')],
)

location = dcc.Location(id='mrsm-location', refresh=False)

search_parameters_editor = dash_ace.DashAceEditor(
    id='search-parameters-editor',
    theme='monokai',
    mode='json',
    tabSize=2,
    placeholder=(
        'Additional search parameters. ' +
        'Simple dictionary format or JSON accepted.'
    ),
    style={'height': 100},
)

download_dataframe = dcc.Download(id='download-dataframe-csv')
download_logs = dcc.Download(id='download-logs')


def build_icon(name: str, class_name: str = '') -> Any:
    """
    An icon drawn in the text's color (a CSS mask over an inline SVG, see `assets/nav.css`), so it
    renders with any font: `refresh`, `fullscreen`, `fullscreen-exit`, `user`, `plus`, `terminal`,
    `check`, `x`, `lock`, `trash`, `arrow-up`, `copy`, `folder`, `folder-open`, `python`, `rust`,
    `search`.
    It is hidden from screen readers: label its button with `title` and `aria-label`.
    """
    return html.Span(
        className=f'mrsm-icon mrsm-icon-{name}' + (f' {class_name}' if class_name else ''),
        **{'aria-hidden': 'true'},
    )


### The console's top navigation (design §8.1): the logo (the Overview) and the console's
### pages on the left; the global instance selector and the user menu on the right. On a phone
### it collapses behind the toggler.
###
### NOTE: These navbar pieces are FACTORIES, not module-level singletons. Reusing
### the same component object across multiple page layouts is a Dash anti-pattern:
### React keeps the shared subtree mounted and mis-reconciles its siblings on
### navigation, so a previous page's components linger (and their callbacks keep
### firing). Building a fresh instance per page makes navigation fully remount.

#: The links of the top navigation, in order: `(section, label, path)`.
CONSOLE_NAV_LINKS: Tuple[Tuple[str, str, str], ...] = (
    ('pipes', 'Pipes', '/dash/pipes'),
    ('pipelines', 'Pipelines', '/dash/pipelines'),
    ('performance', 'Performance', '/dash/performance'),
    ('jobs', 'Jobs', '/dash/jobs'),
    ('connectors', 'Connectors', '/dash/connectors'),
    ('plugins', 'Plugins', '/dash/plugins'),
    ('terminal', 'Terminal', '/dash/terminal'),
)

#: The pages of the user menu (above Sign out): `(section, label, path)`.
CONSOLE_USER_LINKS: Tuple[Tuple[str, str, str], ...] = (
    ('users', 'Users & Teams', '/dash/users'),
    ('tokens', 'Tokens', '/dash/tokens'),
    ('settings', 'Settings', '/dash/password-reset'),
)

#: The permission each section of the navigation needs (hidden without it).
NAV_PERMISSIONS: Dict[str, str] = {
    'pipes': 'pipes:read',
    'pipelines': 'pipes:read',
    'performance': 'pipes:read',
    'jobs': 'jobs:read',
    'connectors': 'connectors:read',
    'plugins': 'plugins:read',
    'terminal': 'webterm:use',
}

#: Console paths of a section that do not start with its path.
SECTION_ALIASES: Dict[str, str] = {
    '/dash': 'overview',
    '/dash/runs': 'jobs',
    '/dash/webterm': 'terminal',
    '/dash/teams': 'users',
}

#: The console's own pages: never listed under Pages.
CONSOLE_OWN_PATHS = frozenset(
    [href for _, _, href in CONSOLE_NAV_LINKS + CONSOLE_USER_LINKS]
    + list(SECTION_ALIASES)
    + ['/dash/login', '/dash/register']
)

_UNSET = object()


@contextlib.contextmanager
def console_nav_context(
    pathname: Optional[str] = None,
    session_id: Optional[str] = None,
    acting_team: Any = _UNSET,
):
    """
    Build the navbars inside this block for the page at `pathname`, seen by the user of
    `session_id`. The console's router (`callbacks/dashboard.py`) renders every page inside it;
    elsewhere (a callback) the navbar reads the request's session cookie and referrer instead.
    """
    payload: Dict[str, Any] = {'pathname': pathname, 'session_id': session_id}
    if acting_team is not _UNSET:
        payload['acting_team'] = acting_team
    token = nav_context.set(payload)
    try:
        yield
    finally:
        nav_context.reset(token)


def section_of_path(pathname: Optional[str]) -> Optional[str]:
    """
    The navigation section a console path belongs to (`overview`, `pipes`, `jobs`, `users`, ...),
    or `None` for another page (a plugin's).
    """
    path = '/' + str(pathname or '').strip().strip('/')
    if path in SECTION_ALIASES:
        return SECTION_ALIASES[path]
    for section, _, href in CONSOLE_NAV_LINKS + CONSOLE_USER_LINKS:
        if path == href or path.startswith(href + '/'):
            return section
    return None


def _current_request() -> Any:
    try:
        import flask
        return flask.request if flask.has_request_context() else None
    except Exception:
        return None


def _console_tables() -> Tuple[Optional[Dict[str, Any]], Dict[str, str]]:
    """
    The router's `_paths` and `_pages` (`callbacks/dashboard.py`), or `(None, {})` before it is
    imported: a page built at import time gets every link, and the router rebuilds its navbar for
    each request (`personalize_navbar`).
    """
    module = sys.modules.get('meerschaum.api.dash.callbacks.dashboard', None)
    if module is None:
        return None, {}
    return getattr(module, '_paths', None), (getattr(module, '_pages', None) or {})


def _is_served(path: str, paths: Optional[Dict[str, Any]]) -> bool:
    return paths is None or path in paths


def get_nav_state(pathname: Optional[str] = None, session_id: Optional[str] = None) -> Dict[str, Any]:
    """
    Who is looking at which page, for the navbar: `pathname`, `session_id`, `username`,
    `signed_in`, `may_act` (the user may run actions: `actions:execute`), `terminal` (whether
    this user may use the web terminal: it is enabled and the user holds `webterm:use`), `admin`
    and `viewer` (`meerschaum.api.dash.access.Viewer`).
    """
    from meerschaum.api import no_auth
    context = nav_context.get() or {}
    pathname = pathname or context.get('pathname', None)
    session_id = session_id or context.get('session_id', None)
    request = _current_request()
    if request is not None:
        if not session_id:
            from meerschaum.api.dash.sessions import SESSION_COOKIE_NAME
            session_id = request.cookies.get(SESSION_COOKIE_NAME, None) or None
        if not pathname and getattr(request, 'referrer', None):
            from urllib.parse import urlparse
            pathname = urlparse(request.referrer).path

    from meerschaum.api.dash.access import ANONYMOUS, resolve_viewer
    viewer = ANONYMOUS
    if no_auth or session_id:
        try:
            viewer = resolve_viewer(session_id=(str(session_id) if session_id else None))
        except Exception:
            viewer = ANONYMOUS
    username, signed_in = viewer.username, bool(no_auth or viewer.signed_in)
    may_act = bool(signed_in and viewer.can('actions:execute'))

    terminal = False
    if signed_in and viewer.can('webterm:use'):
        try:
            from meerschaum.api.dash.webterm import webterm_enabled
            terminal = webterm_enabled()
        except Exception:
            terminal = False

    return {
        'pathname': pathname,
        'session_id': session_id,
        'username': username,
        'signed_in': signed_in,
        'may_act': may_act,
        'terminal': terminal,
        # Permission fields do not certify a SQL/backend/window/compiler path. Exec
        # specifically requires the existing terminal, unlike a typed pipe operation.
        'execution_permissions': {
            'actions_execute': may_act,
            'jobs_execute': bool(signed_in and viewer.can('jobs:execute')),
            'jobs_write': bool(signed_in and viewer.can('jobs:write')),
        },
        'terminal_exec': bool(terminal and may_act and viewer.can('jobs:execute')
                              and viewer.can('jobs:write')),
        'admin': bool(signed_in and viewer.is_admin),
        'viewer': viewer,
    }


def nav_section_allowed(section: str, state: Dict[str, Any]) -> bool:
    """
    Whether the navigation shows `section` to this viewer: its permission (`NAV_PERMISSIONS`),
    the terminal only when it is enabled, and Connectors only for administrators under
    `--secure`. Visitors who are not signed in see the links (the pages ask them to sign in).
    """
    if not state.get('signed_in'):
        return section != 'terminal'
    viewer = state.get('viewer', None)
    permission = NAV_PERMISSIONS.get(section, None)
    if section == 'terminal':
        return bool(state.get('terminal'))
    if permission and viewer is not None and not viewer.can(permission):
        return False
    if section == 'connectors':
        from meerschaum.api.dash.viewer import secure_mode
        if secure_mode() and not state.get('admin'):
            return False
    return True


def _group_label(group: Optional[str]) -> str:
    if not group:
        return 'Pages'
    group = str(group)
    return group.capitalize() if not group[0].isupper() else group


def _page_label(label: str) -> str:
    """`Reports/daily` (a page key) as `Reports / Daily`."""
    parts = [part.strip() for part in str(label).split('/') if part.strip()]
    return ' / '.join((part[0].upper() + part[1:]) for part in parts) or str(label)


#: Multi-page groups in the Pages dropdown with more than this many items start collapsed
#: (unless the viewer is currently on a page inside that group), keeping the menu compact.
PAGES_GROUP_COLLAPSE_THRESHOLD: int = 3


def get_plugin_nav_pages(viewer: Any = None) -> Dict[str, List[Tuple[str, str]]]:
    """
    The pages plugins add to the console (`@web_page` pages, native plugin pages and layout
    pages), grouped by their page group: `{group: [(label, path), ...]}`. These are the
    navbar's Pages menu.

    When `viewer` is provided and isolated, pages belonging to plugins `viewer` may not use are
    omitted.
    """
    paths, pages = _console_tables()
    if paths is None:
        return {}
    from meerschaum.plugins import _plugin_endpoints_to_pages, _get_parent_plugin
    custom = sys.modules.get('meerschaum.api.dash.callbacks.custom', None)
    contract_pages = getattr(custom, 'contract_pages', None) or {}
    dash_prefix = endpoints['dash']
    isolated = bool(viewer is not None and getattr(viewer, 'is_isolated', False))

    def _console_path(endpoint: str) -> str:
        endpoint = str(endpoint)
        if endpoint.lstrip('/').startswith('dash'):
            return '/' + endpoint.lstrip('/')
        return dash_prefix + '/' + endpoint.lstrip('/')

    def _plugin_allowed(plugin_name: Optional[str]) -> bool:
        if not isolated or not plugin_name:
            return True
        try:
            name = str(plugin_name)
            return bool(viewer.can_use_plugin(name) or viewer.can_use_plugin(name.lower()))
        except Exception:
            return False

    groups: Dict[str, List[Tuple[str, str]]] = {}
    seen = set()
    for group, pages_dicts in list(_plugin_endpoints_to_pages.items()):
        for endpoint, page in list(pages_dicts.items()):
            path = _console_path(endpoint).rstrip('/')
            if path in CONSOLE_OWN_PATHS or path in seen or path not in paths:
                continue
            plugin_name = None
            try:
                func = page.get('function', None) if isinstance(page, dict) else None
                if func is not None:
                    plugin_name = _get_parent_plugin(function=func)
            except Exception:
                plugin_name = None
            if not _plugin_allowed(plugin_name or group):
                continue
            seen.add(path)
            groups.setdefault(_group_label(group), []).append(
                (_page_label(page.get('page_key') or path), path)
            )

    for label, path in list(pages.items()):
        path = str(path).rstrip('/')
        if path in CONSOLE_OWN_PATHS or path in seen or path not in paths:
            continue
        meta = contract_pages.get(path, None) or {}
        group = meta.get('page_group', None)
        plugin_name = meta.get('plugin', None) or group
        if not _plugin_allowed(plugin_name):
            continue
        seen.add(path)
        groups.setdefault(_group_label(group), []).append((_page_label(label), path))
    return groups


def build_logo_link(paths: Optional[Dict[str, Any]] = None) -> Any:
    """
    The Meerschaum logo, a link to the Overview (`/dash`) when the console's pages are served.
    """
    if paths is None:
        paths, _ = _console_tables()
    logo = html.Img(
        src=endpoints['dash'] + "/assets/logo_48x48.png",
        title=doc,
        alt="Meerschaum",
        id="logo-img",
        className='console-nav-logo',
    )
    if not _is_served('/dash', paths):
        return html.Span(logo, className='navbar-brand console-nav-brand')
    return dcc.Link(logo, href='/dash', className='navbar-brand console-nav-brand', title='Overview')


def build_sign_out_button():
    """Sign out (the bar above a plugin's page)."""
    return dbc.Button(
        "Sign out",
        color='link',
        id='sign-out-button',
        class_name='console-nav-sign-out',
    )


def build_logo_row():
    """The logo in a row (kept for pages that build their own navbar)."""
    return dbc.Row(
        [dbc.Col(build_logo_link())],
        align='center',
        className='g-0 navbar-logo-row',
    )


def usable_instance_keys(keys: List[str], viewer: Any = None) -> List[str]:
    """
    The instance connectors among `keys` the current viewer may use: those of their teams and
    those their teams were granted (every unrestricted one, unless they are walled off).
    Outside a request nothing is filtered unless `viewer` is supplied.
    """
    try:
        from meerschaum.api.dash.viewer import current_viewer, in_request
        from meerschaum.api.dash.connector_listing import connector_team_allows
        if viewer is None:
            if not in_request():
                return list(keys)
            viewer = current_viewer()
        return [key for key in keys if connector_team_allows(key, viewer)]
    except Exception:
        return []


def _instance_options(selected: Optional[str] = None, viewer: Any = None) -> List[Dict[str, str]]:
    from meerschaum.api.dash.connector_listing import is_internal_connector
    labels = [
        keys for keys in get_connector_labels(*instance_types)
        if not is_internal_connector(*keys.split(':', 1))
    ]
    labels = usable_instance_keys(labels, viewer=viewer)
    if selected and selected not in labels:
        labels = [selected] + labels
    return [
        {'label': (i[:32] + '…') if len(i) > 32 else i, 'value': i}
        for i in labels
    ]


def _global_instance_value() -> Optional[str]:
    """
    The console's global instance (the `mrsm-instance` cookie, if allowed), else the viewer's
    team instance, else the API's (`meerschaum.api.dash.connectors.default_instance_keys`).
    """
    try:
        from meerschaum.api.dash.connectors import default_instance_keys
        return default_instance_keys()
    except Exception:
        return None


def build_pages_instance_select(
    select_id: str = 'pages-instance-select',
    value: Optional[str] = None,
    viewer: Any = None,
) -> Any:
    """
    The console's global instance selector. Choosing an instance rewrites the `mrsm-instance`
    cookie (`assets/global_instance.js`, read by `meerschaum.api.dash.engine.global_instance_keys`),
    and the page reloads (the Pipelines pages return to their list).

    The Terminal page's selector is `instance-select`, which its own callbacks follow without a
    reload; it starts empty so they fill it with the global instance.
    """
    ### Outside a request (a page module's layout, built on import) the value is left for the
    ### router to fill per request (`personalize_navbar`), so importing builds no connector.
    if select_id != 'instance-select' and not value and _current_request() is not None:
        value = _global_instance_value()
    return html.Div(
        [
            html.Label('Instance', htmlFor=select_id, className='visually-hidden'),
            dbc.Select(
                id=select_id,
                size='sm',
                options=_instance_options(value, viewer=viewer),
                value=value,
                class_name='dbc_dark custom-select custom-select-sm instance-select',
            ),
        ],
        className='console-nav-instance',
        title='Instance',
    )


def build_pages_team_select(
    state: Dict[str, Any],
    select_id: str = 'pages-team-select',
) -> Any:
    """
    The console's "acting as" team selector (shown next to the global instance selector for
    administrators when teams exist, and for users belonging to multiple teams). Choosing a team
    writes the `mrsm-team` cookie (`assets/global_instance.js`, read by `meerschaum.api.dash.viewer.resolve_viewer`) and
    narrows instances, pipes, connectors, plugins, jobs and permissions to that team.
    """
    viewer = state.get('viewer', None)
    if viewer is None or not state.get('signed_in'):
        return None
    try:
        from meerschaum.api.dash.viewer import available_acting_teams
        options = available_acting_teams(viewer)
    except Exception:
        return None
    if not options:
        return None
    acting = getattr(viewer, 'acting_team', None) or ''
    return html.Div(
        [
            html.Label('Team', htmlFor=select_id, className='visually-hidden'),
            dbc.Select(
                id=select_id,
                size='sm',
                options=options,
                value=acting or options[0]['value'],
                class_name=(
                    'dbc_dark custom-select custom-select-sm team-select'
                    + (' team-select-acting' if acting else '')
                ),
            ),
        ],
        className='console-nav-team',
        title=(f"Acting as team: {acting}" if acting else "Team view"),
    )


def _strip_group_prefix(group: str, label: str) -> str:
    """Strip a leading `<group> / ` prefix from a nested page label (`Anchored / Login` -> `Login`)."""
    parts = [part.strip() for part in str(label).split('/') if part.strip()]
    if len(parts) > 1 and parts[0].lower() == str(group).strip().lower():
        return ' / '.join(parts[1:])
    return ' / '.join(parts) or str(label)


def _render_nested_pages(
    entries: List[Tuple[str, str]],
    current: str,
    nested: bool = False,
) -> Tuple[List[Any], bool]:
    """
    Render `(relative_label, path)` items into dropdown items and collapsible sub-groups for
    multi-segment labels (`Admin / Users`, `Admin / Settings` -> `Admin` sub-group).
    Returns `(components, any_active)`.
    """
    direct: List[Tuple[str, str]] = []
    buckets: Dict[str, List[Tuple[str, str]]] = {}
    order: List[Tuple[str, Any]] = []
    for label, path in entries:
        parts = [part.strip() for part in str(label).split('/') if part.strip()]
        if len(parts) > 1:
            head, tail = parts[0], ' / '.join(parts[1:])
            if head not in buckets:
                buckets[head] = []
                order.append(('bucket', head))
            buckets[head].append((tail, path))
        else:
            item = (parts[0] if parts else str(label), path)
            direct.append(item)
            order.append(('item', item))

    items: List[Any] = []
    any_active = False
    for kind, payload in order:
        if kind == 'item':
            label, path = payload
            is_current = current == path
            any_active = any_active or is_current
            items.append(dbc.DropdownMenuItem(
                label,
                href=path,
                active=is_current,
                class_name=('console-nav-pages-nested-item' if nested else ''),
            ))
            continue
        head = payload
        children_entries = buckets[head]
        if len(children_entries) == 1:
            tail, path = children_entries[0]
            is_current = current == path
            any_active = any_active or is_current
            items.append(dbc.DropdownMenuItem(
                f"{head} / {tail}",
                href=path,
                active=is_current,
                class_name=('console-nav-pages-nested-item' if nested else ''),
            ))
            continue
        sub_items, sub_active = _render_nested_pages(children_entries, current, nested=True)
        any_active = any_active or sub_active
        items.append(html.Details(
            [
                html.Summary(
                    [
                        html.Span(head, className='console-nav-pages-group-name'),
                        html.Span(str(len(children_entries)), className='console-nav-pages-group-count'),
                    ],
                    className='console-nav-pages-group-toggle console-nav-pages-subgroup-toggle',
                ),
                html.Div(sub_items, className='console-nav-pages-group-items'),
            ],
            open=(sub_active or len(children_entries) <= PAGES_GROUP_COLLAPSE_THRESHOLD),
            className='console-nav-pages-group console-nav-pages-subgroup',
        ))
    return items, any_active


def _build_pages_menu(pathname: Optional[str], viewer: Any = None) -> Any:
    groups = get_plugin_nav_pages(viewer=viewer)
    if not groups:
        return None
    current = '/' + str(pathname or '').strip('/')
    items: List[Any] = []
    active = False
    for group, group_pages in groups.items():
        if len(group_pages) == 1:
            label, path = group_pages[0]
            is_current = current == path
            active = active or is_current
            if group and not label.lower().startswith(group.lower()):
                items.append(dbc.DropdownMenuItem(group, header=True))
            items.append(dbc.DropdownMenuItem(label, href=path, active=is_current))
            continue
        stripped = [(_strip_group_prefix(group, label), path) for label, path in group_pages]
        group_items, group_active = _render_nested_pages(stripped, current, nested=True)
        active = active or group_active
        should_open = group_active or len(group_pages) <= PAGES_GROUP_COLLAPSE_THRESHOLD
        items.append(html.Details(
            [
                html.Summary(
                    [
                        html.Span(group, className='console-nav-pages-group-name'),
                        html.Span(str(len(group_pages)), className='console-nav-pages-group-count'),
                    ],
                    className='console-nav-pages-group-toggle',
                ),
                html.Div(group_items, className='console-nav-pages-group-items'),
            ],
            open=should_open,
            className='console-nav-pages-group',
            **{'data-mrsm-pages-group': group},
        ))
    return dbc.DropdownMenu(
        items,
        label='Pages',
        nav=True,
        in_navbar=True,
        id='console-nav-pages',
        toggle_class_name='console-nav-link' + (' active' if active else ''),
    )


def build_theme_choice() -> Any:
    """System, Light or Dark: the console's theme in this browser (`assets/00_theme.js`)."""
    return html.Div(
        [
            html.Button(
                label,
                type='button',
                **{'data-mrsm-theme-choice': value, 'aria-pressed': 'false'},
            )
            for value, label in (('system', 'System'), ('light', 'Light'), ('dark', 'Dark'))
        ],
        className='mrsm-theme-choice',
        role='group',
        **{'aria-label': 'Theme'},
    )


def _build_user_menu(state: Dict[str, Any], paths: Optional[Dict[str, Any]], active: Optional[str]):
    from meerschaum.api import no_auth
    if not state['signed_in']:
        return dbc.NavItem(dbc.NavLink(
            'Sign in',
            href=endpoints['dash'] + '/login',
            id='console-nav-sign-in',
            class_name='console-nav-link',
        ))

    items = []
    for section, label, href in CONSOLE_USER_LINKS:
        if not _is_served(href, paths):
            continue
        items.append(dbc.DropdownMenuItem(
            label,
            href=href,
            active=(section == active),
            id=f'console-nav-{section}',
        ))
    ### Grafana, signed in with this session (`api:grafana`): a page of its own, not a console route.
    try:
        from meerschaum.api.dash.team_setup import (
            grafana_enabled,
            can_publish_grafana_dashboards,
        )
        if grafana_enabled():
            items.append(dbc.DropdownMenuItem(
                'Grafana',
                href='/grafana/',
                external_link=True,
                target='_blank',
                id='console-nav-grafana',
            ))
            if can_publish_grafana_dashboards(state.get('viewer')):
                items.append(dbc.DropdownMenuItem(
                    'Publish dashboards',
                    href='/grafana/publish',
                    external_link=True,
                    target='_blank',
                    id='console-nav-grafana-publish',
                ))
    except Exception:
        pass
    if items:
        items.append(dbc.DropdownMenuItem(divider=True))
    items.append(build_theme_choice())
    if not no_auth:
        items.append(dbc.DropdownMenuItem(divider=True))
        items.append(dbc.DropdownMenuItem('Sign out', id='sign-out-button', n_clicks=0))
    username = state['username'] or ('Guest' if no_auth else 'Account')
    return dbc.DropdownMenu(
        items,
        label=[
            build_icon('user'),
            html.Span(username, className='console-nav-username'),
        ],
        nav=True,
        in_navbar=True,
        align_end=True,
        id='console-nav-user',
        toggle_class_name='console-nav-link console-nav-user-toggle'
        + (' active' if active in ('users', 'tokens', 'settings') else ''),
    )


def build_pages_navbar(
    instance_select: bool = True,
    instance_keys: Optional[str] = None,
    instance_select_id: str = 'pages-instance-select',
    active: Optional[str] = None,
    pathname: Optional[str] = None,
    session_id: Optional[str] = None,
) -> Any:
    """
    Return a fresh top navigation for a console page: the logo (the Overview), Pipes, Pipelines,
    Jobs, Connectors, Plugins, Terminal and the plugins' Pages, then the global instance selector
    and the user menu (Users & Teams, Tokens, Settings, Sign out). Links to pages the server does
    not serve (`api:permissions:routes`) are left out, and so is every page the viewer lacks the
    permission for (`NAV_PERMISSIONS`: Terminal needs `webterm:use`, Jobs `jobs:read`, ...;
    Connectors is for administrators under `--secure`).

    Parameters
    ----------
    instance_select: bool, default True
        Include the global instance selector.

    instance_keys: Optional[str], default None
        The selector's value (the console's global instance by default).

    instance_select_id: str, default 'pages-instance-select'
        The selector's id (`instance-select` on the Terminal page).

    active: Optional[str], default None
        The highlighted section (`pipes`, `jobs`, ...); by default the current page's.

    pathname: Optional[str], default None
        The current page (the router's, else the request's referrer).

    session_id: Optional[str], default None
        The viewer's session (the router's, else the request's session cookie).
    """
    state = get_nav_state(pathname=pathname, session_id=session_id)
    paths, _ = _console_tables()
    active = active or section_of_path(state['pathname'])

    links = []
    for section, label, href in CONSOLE_NAV_LINKS:
        if not _is_served(href, paths):
            continue
        ### A page the viewer may not use is not in the bar (not disabled: absent).
        if not nav_section_allowed(section, state):
            continue
        links.append(dbc.NavItem(dbc.NavLink(
            label,
            href=href,
            active=(section == active),
            id=f'console-nav-{section}',
            class_name='console-nav-link',
        )))
    pages_menu = _build_pages_menu(state['pathname'], viewer=state.get('viewer', None))
    if pages_menu is not None:
        links.append(pages_menu)

    right = []
    if state['signed_in']:
        ### Everything else about it is built when it is first opened (`assets/quick_search.js`).
        right.append(html.Button(
            [build_icon('search'), html.Span('Search')],
            id='console-nav-search', type='button', title='Search (Ctrl+K)',
        ))
    team_select = build_pages_team_select(state)
    if team_select is not None:
        right.append(team_select)
    if instance_select:
        right.append(build_pages_instance_select(
            select_id=instance_select_id,
            value=instance_keys,
            viewer=(state.get('viewer') if state.get('signed_in') else None),
        ))
    right.append(dbc.Nav(
        [_build_user_menu(state, paths, active)],
        navbar=True,
        class_name='console-nav-user-nav',
    ))

    return html.Div(
        dbc.Navbar(
            dbc.Container(
                [
                    build_logo_link(paths),
                    dbc.NavbarToggler(id="navbar-toggler", n_clicks=0),
                    dbc.Collapse(
                        [
                            dbc.Nav(links, navbar=True, class_name='console-nav-links'),
                            html.Div(right, className='console-nav-right'),
                        ],
                        id='navbar-collapse',
                        is_open=False,
                        navbar=True,
                    ),
                ],
                fluid=True,
                class_name='console-nav-container',
            ),
            color=None,
            expand='xl',
            class_name='console-nav',
        ),
        id='pages-navbar-div',
        className='console-nav-root',
        **{
            'data-mrsm-nav': 'console',
            'data-mrsm-nav-select': (instance_select_id if instance_select else ''),
        },
    )


def build_plugin_navbar() -> Any:
    """
    The bar above a plugin's `@web_page` page: the logo (a link to the Overview) and Sign out.
    A page registered with `@web_page(..., navbar=True)` gets the console's navigation
    (`build_pages_navbar`) instead, and `skip_navbar=True` gets no bar.
    """
    paths, _ = _console_tables()
    return html.Div(
        dbc.Navbar(
            dbc.Container(
                [
                    build_logo_link(paths),
                    dbc.NavbarToggler(id="navbar-toggler", n_clicks=0),
                    dbc.Collapse(
                        html.Div(build_sign_out_button(), className='console-nav-right'),
                        id='navbar-collapse',
                        is_open=False,
                        navbar=True,
                    ),
                ],
                fluid=True,
                class_name='console-nav-container',
            ),
            color=None,
            expand='xl',
            class_name='console-nav console-nav-plugin',
        ),
        id='pages-navbar-div',
        className='console-nav-root',
        **{'data-mrsm-nav': 'plugin'},
    )


def _walk_components(node: Any):
    if isinstance(node, (list, tuple)):
        for child in node:
            yield from _walk_components(child)
        return
    if node is None or isinstance(node, (str, int, float)):
        return
    yield node
    yield from _walk_components(getattr(node, 'children', None))


def personalize_navbar(layout: Any) -> Any:
    """
    Return a page layout (a list) whose first item is a console navbar built when the page's
    module was imported with that navbar rebuilt for this request (the viewer, the current page,
    the plugins' pages), keeping its instance selector. The layout itself is not modified.
    """
    if not isinstance(layout, (list, tuple)) or not layout:
        return layout
    first = layout[0]
    if getattr(first, 'data-mrsm-nav', None) != 'console':
        return layout
    select_id = getattr(first, 'data-mrsm-nav-select', '') or ''
    value = None
    if select_id:
        for component in _walk_components(first):
            if getattr(component, 'id', None) == select_id:
                value = getattr(component, 'value', None)
                break
    navbar_ = build_pages_navbar(
        instance_select=bool(select_id),
        instance_select_id=(select_id or 'pages-instance-select'),
        instance_keys=(value if select_id != 'instance-select' else None),
    )
    return [navbar_] + list(layout[1:])


def __getattr__(name: str) -> Any:
    """
    `navbar` and `instance_select` (v4's module-level navbar and the Terminal page's selector)
    are built on access, so each use is a fresh component.
    """
    if name == 'navbar':
        return build_pages_navbar(instance_select_id='instance-select')
    if name == 'instance_select':
        return build_pages_instance_select(select_id='instance-select')
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


refresh_jobs_interval = dcc.Interval(
    id='refresh-jobs-interval',
    interval=(3 * 1000),
    n_intervals=0,
    disabled=False,
)

def alert_from_success_tuple(success: SuccessTuple) -> dbc.Alert:
    """
    Return a `dbc.Alert` from a `SuccessTuple`.
    """
    return dbc.Alert('', is_open=False) if not isinstance(success, tuple) else (
        dbc.Alert(
            remove_ansi(success[1]),
            id='success-alert',
            dismissable=True,
            fade=True,
            is_open=(success[1] not in STATIC_CONFIG['system']['success']['ignore']),
            color='success' if success[0] else 'danger',
        )
    )


def build_cards_grid(cards: List[dbc.Card], num_columns: int = 3) -> html.Div:
    """
    Because `CardColumns` were removed in Bootstrap 5, this function recreates a similar effect.
    """
    rows_childrens = []
    for i, card in enumerate(cards):
        if i % num_columns == 0:
            rows_childrens.append([])
        rows_childrens[-1].append(dbc.Col(card, sm=12, md=12, lg=int(12/num_columns)))
    ### Append mising columns to keep the grid shape.
    if rows_childrens and len(rows_childrens[-1]) != num_columns:
        for i in range(num_columns - len(rows_childrens[-1])):
            rows_childrens[-1].append(dbc.Col(sm=12, md=12, lg=int(12/num_columns)))
    _rows = [dbc.Row(children) for children in rows_childrens]
    rows = []
    for r in _rows:
        rows.append(r)
        rows.append(html.Br())
    return html.Div(rows)

