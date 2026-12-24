#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The web terminal in the console: an iframe of the native terminal, `/webterm/<session id>`, which
the Rust server serves (xterm.js over a PTY; the API host never serves it).
"""

from typing import Tuple, Any

import meerschaum as mrsm
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash.sessions import get_username_from_session
from meerschaum.api.dash.components import alert_from_success_tuple, console_div, build_icon
from meerschaum.utils.typing import WebState
from meerschaum.utils.packages import attempt_import, import_html, import_dcc
from meerschaum.utils.misc import is_tmux_available
dcc, html = import_dcc(check_update=CHECK_UPDATE), import_html(check_update=CHECK_UPDATE)
dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)

TMUX_IS_ENABLED: bool = (
    is_tmux_available() and mrsm.get_config('api', 'webterm', 'tmux', 'enabled')
)

### Termux-style extra keys for mobile: index -> (label, tooltip).
WEBTERM_EXTRA_KEYS = {
    'esc': ('ESC', 'Escape'),
    'ctrl': ('CTRL', 'Control (sticky — applies to next key)'),
    'shift': ('SHIFT', 'Shift (sticky — applies to next key)'),
    'tab': ('TAB', 'Tab'),
    'up': ('↑', 'Up arrow'),
    'down': ('↓', 'Down arrow'),
    'left': ('←', 'Left arrow'),
    'right': ('→', 'Right arrow'),
}


def build_webterm_extra_keys_row() -> Any:
    """
    Return the Termux-style keys a phone's keyboard lacks, above the terminal (hidden from `md` up).
    The class `webterm-key-btn` lets the focus-preserving listener (assets/webterm_keys.js) keep the
    soft keyboard up when one is tapped.
    """
    return html.Div(
        [
            dbc.Button(
                label,
                id={'type': 'webterm-key-button', 'index': index},
                color='light',
                outline=True,
                size='sm',
                title=title,
                n_clicks=0,
                class_name='webterm-key-btn',
            )
            for index, (label, title) in WEBTERM_EXTRA_KEYS.items()
        ],
        className='webterm-keys d-md-none',
    )


def _control_button(icon: Any, button_id: str, title: str) -> Any:
    return dbc.Button(
        [*(icon if isinstance(icon, list) else [icon]), html.Span(title, className='visually-hidden')],
        color='link', size='sm', id=button_id, title=title,
    )


def webterm_enabled() -> bool:
    """
    Return whether the Rust server serves the terminal (the host config's `webterm`, which
    `--no-webterm` turns off).
    """
    from meerschaum.api.host import get_host_config
    return bool(get_host_config().get('webterm', False))


def build_webterm_iframe(session_id: str, id: str = 'webterm-iframe') -> Any:
    """
    Return the terminal's iframe for a session.
    """
    return html.Iframe(src=f"/webterm/{session_id}", id=id)


def get_webterm(state: WebState, fullscreen_button: bool = True) -> Tuple[Any, Any]:
    """
    Return the terminal's iframe (and its controls), or the console banner when there is none.
    The dashboard's controls include fullscreen (it takes the whole row), which has no meaning
    on the terminal's own page (`fullscreen_button=False`).
    """
    if not webterm_enabled():
        return console_div, []

    session_id = state['session-store.data'].get('session-id', None)
    username = get_username_from_session(session_id)
    from meerschaum.api.dash.access import resolve_viewer
    viewer = resolve_viewer(session_id=(str(session_id) if session_id else None))
    if not (viewer.no_auth or (viewer.signed_in and viewer.can('webterm:use'))):
        msg = f"User '{username}' is not authorized to access the webterm."
        return (
            html.Div(
                html.Pre(msg, id='console-pre'),
                id="console-div",
            ),
            [alert_from_success_tuple((
                False,
                "Your account may not use the terminal."
            ))]
        )

    return (
        [
            html.Div(
                [
                    _control_button(build_icon('refresh'), 'webterm-refresh-button', 'Refresh terminal'),
                ] + (
                    [
                        ### The icon follows the column's `data-fullscreen` (nav.css).
                        _control_button(
                            [
                                build_icon('fullscreen', 'webterm-icon-enter'),
                                build_icon('fullscreen-exit', 'webterm-icon-exit'),
                            ],
                            'webterm-fullscreen-button',
                            'Fullscreen',
                        ),
                    ] if fullscreen_button else []
                ) + (
                    [
                        _control_button(build_icon('plus'), 'webterm-new-tab-button', 'New terminal tab'),
                    ] if TMUX_IS_ENABLED else []
                ),
                id='webterm-controls-div',
            ),
            build_webterm_extra_keys_row(),
            build_webterm_iframe(session_id),
        ],
        []
    )
