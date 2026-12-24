#! /usr/bin/env python3
# vim:fenc=utf-8

"""
Define the tokens page layout.
"""

import dash_bootstrap_components as dbc
import dash.dcc as dcc
import dash.html as html
from meerschaum.api.dash import ui
from meerschaum.api.dash.components import build_pages_navbar
from meerschaum.api.dash.mcp_details import mcp_is_served, build_mcp_connect_modal

### The MCP configuration is offered only when the server serves `/mcp`.
_mcp_is_served = mcp_is_served()


layout = [
    build_pages_navbar(),
    ui.page('Tokens', [
        html.Div(id='tokens-alert-div'),
        dbc.Modal(
            id='tokens-register-input-modal',
            size='lg',
            fullscreen='sm-down',
            scrollable=True,
            is_open=False,
            class_name='tokens-modal',
        ),
        dbc.Modal(
            id='tokens-register-output-modal',
            size='lg',
            fullscreen='sm-down',
            scrollable=True,
            is_open=False,
            backdrop='static',
            class_name='tokens-modal',
        ),
        *([build_mcp_connect_modal()] if _mcp_is_served else []),
        ### Counts the closed dialogs: each lists the tokens again.
        dcc.Store(id='tokens-refresh', data=0),
        html.Div(id='tokens-output-div'),
    ], actions=[
        *([
            dbc.Button('Connect an agent', color='light', outline=True, id='tokens-mcp-button'),
        ] if _mcp_is_served else []),
        dbc.Button('New token', color='primary', id='tokens-create-button'),
    ], class_name='tokens-page'),
]
