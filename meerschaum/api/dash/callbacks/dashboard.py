"""Route console and plugin pages, check access, and apply the page theme."""

from __future__ import annotations

import uuid

from dash.dependencies import Input, Output, State

from meerschaum.api import no_auth, CHECK_UPDATE, route_group_is_allowed
from meerschaum.api.dash import pages
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import console_nav_context, personalize_navbar
from meerschaum.api.dash.sessions import is_session_active, set_session
from meerschaum.utils.packages import attempt_import, import_html
from meerschaum.utils.typing import List, Optional, Any, Tuple, Dict, Union

dash = attempt_import('dash', lazy=False, check_update=CHECK_UPDATE)
html = import_html(check_update=CHECK_UPDATE)

group = CallbackGroup()


### Map endpoints to page layouts.
### The console's own pages are gated by the `dash` route group of
### `api:permissions:routes:allowlist`; an unknown path renders the Overview (v4's router
### rendered its dashboard), or the error page when the console's pages are not served.
### The login page is always served so plugin pages requiring a login keep an
### auth entrypoint, and plugin pages (`add_plugin_pages`) register regardless
### of the allowlist.
###
### A layout is a component (or list), or a function `(pathname, href)` building the page per
### request. A list whose first item is the console's navbar (`build_pages_navbar`) gets that
### navbar rebuilt for each request (`components.personalize_navbar`).
_console_pages_allowed = route_group_is_allowed('dash')
_paths = {
    '/dash/login'   : pages.login.layout,
    **({
        ### The Overview (`pages.overview.route`): the instance's pipes, Pipelines, jobs and runs.
        '/dash'          : pages.overview.route,
        ### v4's dashboard: the action builder beside the web terminal (`/dash/webterm` was its URL).
        '/dash/terminal' : pages.terminal.layout,
        '/dash/webterm'  : pages.terminal.layout,
        '/dash/connectors': pages.connectors.route,
        '/dash/plugins' : pages.plugins.layout,
        ### Users & Teams: the Users tab (`/dash/users`, a user's page `/dash/users/<name>`) and
        ### the Teams tab (`/dash/teams`).
        '/dash/users'   : pages.users.layout,
        '/dash/teams'   : pages.users.layout,
        '/dash/tokens'  : pages.tokens.layout,
        '/dash/register': pages.register.layout,
        '/dash/pipes'   : pages.pipes.layout,
        '/dash/jobs'    : pages.jobs.layout,
        '/dash/runs'    : pages.jobs.layout,
        ### Pipelines pages are built per request (`pages.pipelines.route`).
        '/dash/pipelines': pages.pipelines.route,
        '/dash/performance': pages.performance.route,
    } if _console_pages_allowed else {}),
}
# The confined source adapter may shadow a plugin-owned page, never a Core console page.
_core_paths = frozenset(_paths)
### A plugin may replace a core page (its own login page), and then the plugin's theme applies.
_core_layouts = dict(_paths)
_required_login = {
    '', '/dash', '/dash/', '/dash/tokens', '/dash/jobs', '/dash/pipes',
    '/dash/pipelines', '/dash/runs', '/dash/terminal', '/dash/webterm', '/dash/connectors',
    '/dash/users', '/dash/teams', '/dash/plugins',
    '/dash/performance',
}
### The permission a console page needs (`access.Viewer.can`): without it the page shows that it
### is not available (its link is not in the navigation either: `components.NAV_PERMISSIONS`).
_required_permission = {
    '/dash/pipes': 'pipes:read',
    '/dash/pipelines': 'pipes:read',
    '/dash/performance': 'pipes:read',
    '/dash/jobs': 'jobs:read',
    '/dash/runs': 'jobs:read',
    '/dash/terminal': 'webterm:use',
    '/dash/webterm': 'webterm:use',
    '/dash/connectors': 'connectors:read',
    '/dash/plugins': 'plugins:read',
}
### Plugin pages with the light theme (`@web_page(dark_theme=False)`); populated by `add_plugin_pages`.
_paths_without_dbc_dark = set()
### The console's pages by name; `add_plugin_pages` adds the plugins' (the navbar's Pages menu).
_pages = {
    'Overview': '/dash',
    'Pipes': '/dash/pipes',
    'Pipelines': '/dash/pipelines',
    'Performance': '/dash/performance',
    'Jobs': '/dash/jobs',
    'Connectors': '/dash/connectors',
    'Plugins': '/dash/plugins',
    'Terminal': '/dash/terminal',
    'Users': '/dash/users',
    'Tokens': '/dash/tokens',
} if _console_pages_allowed else {}

#: Query parameters of a link into v4's dashboard (its action builder): `/dash?...` with any of
#: them opens the Terminal page with the same query.
TERMINAL_QUERY_KEYS = frozenset({
    'action', 'subaction', 'subactions', 'connector_keys', 'metric_keys', 'location_keys',
    'tags', 'flags',
})


def terminal_redirect(path: str, href: Optional[str]) -> Optional[str]:
    """
    Where a link into v4's dashboard goes: `/dash?action=...` (or any of `TERMINAL_QUERY_KEYS`)
    is the Terminal page with the same query; any other path stays (`None`).
    """
    from urllib.parse import urlparse, parse_qs
    if path != '/dash' or not href:
        return None
    url = urlparse(href)
    if url.path.rstrip('/') != '/dash':
        return None
    query = url.query
    if not query:
        return None
    if not set(parse_qs(query, keep_blank_values=True)) & TERMINAL_QUERY_KEYS:
        return None
    return '/dash/terminal?' + query


@group.callback(
    Output('page-layout-div', 'children'),
    Output('session-store', 'data'),
    Output('dbc-dark-store', 'data'),
    Input('mrsm-location', 'pathname'),
    Input('session-store', 'data'),
    State('mrsm-location', 'href'),
)
def update_page_layout_div(
    pathname: str,
    session_store_data: Dict[str, Any],
    location_href: str,
) -> Tuple[List[Any], Dict[str, Any], Union[bool, str]]:
    """
    Route the user to the correct page.

    Parameters
    ----------
    pathname: str
        The path in the browser.

    session_store_data: Dict[str, Any]:
        The stored session data.

    Returns
    -------
    A tuple of the page layout and new session store data.
    """
    try:
        session_id = session_store_data.get('session-id', None)
    except AttributeError:
        session_id = None

    ### Bypass login if `--no-auth` is specified.
    if not is_session_active(session_id) and no_auth:
        session_store_data['session-id'] = str(uuid.uuid4())
        set_session(session_id, {'username': 'no-auth'})

        ### Sometimes the href is an empty string, so store it here for later.
        session_store_data['mrsm-location.href'] = location_href
        session_store_to_return = session_store_data
    else:
        session_store_to_return = dash.no_update

    if pathname.rstrip('/') == '/dash/settings' and '/dash/settings' not in _paths:
        pathname = '/dash/password-reset'  # Settings, unless a plugin's page has the short path.
    dashless_pathname = pathname[len('/dash'):] if pathname.startswith('/dash') else pathname
    base_path = ('/dash/' + dashless_pathname.lstrip('/').split('/', maxsplit=1)[0]).rstrip('/')
    complete_path = pathname.rstrip('/')

    source_page = None
    source_page_handled = False
    if complete_path not in _core_paths and base_path not in _core_paths:
        from meerschaum.api.dash._extension_pages import remote_layout
        source_page_handled, source_page = remote_layout(complete_path, location_href)

    if complete_path in _paths:
        path_str = complete_path
    elif base_path in _paths:
        path_str = base_path
    elif complete_path in ('', '/dash'):
        path_str = '/dash'
    else:
        path_str = None

    path = (
        path_str
        if no_auth or (path_str is not None and path_str not in _required_login) else (
            path_str
            if is_session_active(session_id)
            else '/dash/login'
        )
    )
    if source_page_handled:
        path = complete_path
        from meerschaum.api.dash.components import build_pages_navbar
        layout = [build_pages_navbar(), source_page]
    else:
        layout = _paths.get(path, pages.error.not_found)
    permission = _required_permission.get(path, None)
    if permission and not no_auth and path != '/dash/login':
        from meerschaum.api.dash.access import resolve_viewer
        try:
            allowed = resolve_viewer(session_store_data).can(permission)
        except Exception:
            allowed = False
        if not allowed:
            layout = pages.error.not_available
    ### The console's pages take the user's theme; a plugin's, the one it was written for.
    console_page = path == '/dash/password-reset' or _paths.get(path) is _core_layouts.get(path)
    page_theme = 'console' if (console_page and not source_page_handled) else (
        path not in _paths_without_dbc_dark
    )
    ### A link into v4's dashboard opens the Terminal page (`assets/global_instance.js` follows it).
    redirect = terminal_redirect(path, location_href)
    if redirect:
        marker = html.Div(**{'data-mrsm-redirect': redirect})
        return html.Div([marker], key='page-content::redirect'), session_store_to_return, 'console'

    ### The navbar names the viewer and marks the current page (`components.build_pages_navbar`).
    nav_session_id = (
        session_store_data.get('session-id', None)
        if isinstance(session_store_data, dict)
        else None
    )
    with console_nav_context(pathname=pathname, session_id=nav_session_id):
        if callable(layout):
            layout = layout(pathname, location_href)
            ### Each Pipeline (and the list, wizard and explorer) is its own page.
            path = pathname.rstrip('/')
        else:
            layout = personalize_navbar(layout)

    ### Wrap the page in a path-keyed container so React fully remounts the page on
    ### navigation. React reconciles by type + position (not by Dash id), so without a
    ### changing `key` it reuses the existing DOM nodes and only patches props — which
    ### leaves a previous page's subtree (and its still-firing callbacks) lingering,
    ### bleeding one page's content into another. A unique key forces a clean unmount.
    keyed_layout = html.Div(layout, key=f'page-content::{path}')
    return keyed_layout, session_store_to_return, page_theme


### The route's theme (`assets/00_theme.js`).
group.clientside_callback(
    """
    function(kind){
        window.mrsmTheme.apply(kind);
        return dash_clientside.no_update;
    }
    """,
    Output('dbc-dark-dummy', 'children'),
    Input('dbc-dark-store', 'data'),
)
