"""Toggle the navigation menu and sign out of the console."""

from __future__ import annotations

import dash
from dash.dependencies import Input, Output, State
from dash.exceptions import PreventUpdate

from meerschaum.api import endpoints
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.sessions import delete_session, clear_session_cookie
from meerschaum.utils.typing import Optional, Any, Dict

group = CallbackGroup()


### Open or close the navbar's links on a narrow screen (the toggler). Clientside: it needs no
### session, so the menu also opens on public pages for visitors who are not signed in.
group.clientside_callback(
    """
    function(n_clicks, is_open){
        if (!n_clicks) { return Boolean(is_open); }
        return !is_open;
    }
    """,
    Output("navbar-collapse", "is_open"),
    Input("navbar-toggler", "n_clicks"),
    State("navbar-collapse", "is_open"),
)


@group.callback(
    Output('mrsm-location', 'pathname'),
    Output('session-store', 'data'),
    Input("sign-out-button", "n_clicks"),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def sign_out_button_click(
    n_clicks: Optional[int],
    session_store_data: Dict[str, Any],
):
    """
    When the sign out button is clicked, remove the session data and redirect to the login page.
    """
    if not n_clicks:
        raise PreventUpdate
    session_id = session_store_data.get('session-id', None)
    if session_id:
        delete_session(session_id)
    clear_session_cookie(dash.callback_context.response)
    try:
        from meerschaum.api.dash.viewer import TEAM_COOKIE_NAME
        if dash.callback_context.response is not None:
            dash.callback_context.response.delete_cookie(TEAM_COOKIE_NAME, path='/')
    except Exception:
        pass
    return endpoints['dash'], {}
