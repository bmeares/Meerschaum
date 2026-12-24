#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Terminal page (`/dash/terminal`, also the old `/dash/webterm`): the action builder beside the
web terminal, whose tabs also show the chosen pipes, the jobs and the Pipelines as cards.
Its callbacks are in `callbacks/dashboard.py`, `callbacks/terminal.py` and `callbacks/execute.py`.
"""

from meerschaum.api import CHECK_UPDATE
from meerschaum.utils.packages import attempt_import, import_html, import_dcc
dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)

from meerschaum.api.dash.components import (
    build_pages_navbar,
    console_div,
    download_dataframe,
    download_logs,
    refresh_jobs_interval,
)
from meerschaum.api.dash.job_logs import job_logs_modal
from meerschaum.api.dash.keys import action_form

#: The tabs above the output, by the ids which `update_content` (`callbacks/dashboard.py`) follows.
VIEW_TABS = (
    ('show-webterm-button', 'Terminal'),
    ('get-pipes-button', 'Pipes'),
    ('get-jobs-button', 'Jobs'),
    ('get-pipelines-button', 'Pipelines'),
)

layout = [
    ### The page's instance selector is `instance-select`: the key filters, the Run button and
    ### the terminal follow it without reloading the page.
    build_pages_navbar(instance_select_id='instance-select'),
    html.Main(
        id='main-div',
        className='terminal-page',
        children=[
            download_dataframe,
            download_logs,
            job_logs_modal,
            refresh_jobs_interval,
            dbc.Row(
                id='content-row',
                children=[
                    dbc.Col(
                        [html.H1('Terminal', className='mrsm-page-title terminal-title'), action_form],
                        id='content-col-left',
                        md=12,
                        lg=6,
                    ),
                    dbc.Col(
                        id='content-col-right',
                        md=12,
                        lg=6,
                        children=[
                            html.Div(
                                [
                                    html.Button(
                                        label,
                                        id=tab_id,
                                        type='button',
                                        n_clicks=0,
                                        className='nav-link' + (' active' if index == 0 else ''),
                                    )
                                    for index, (tab_id, label) in enumerate(VIEW_TABS)
                                ],
                                className='nav nav-tabs terminal-tabs',
                            ),
                            html.Div(id='success-alert-div'),
                            html.Div(id='instance-alert-div'),
                            html.Div(id='terminal-exec-status', role='status'),
                            html.Div(id='webterm-div'),
                            ### The output of a pipe's Manage menu and `Follow logs`
                            ### (`callbacks/execute.py`).
                            html.Div(
                                [
                                    html.Div(id='exec-alert-div'),
                                    html.Div(id='exec-header', className='exec-header'),
                                    html.Div(id='exec-view'),
                                    html.Div(id='exec-dummy-2', style={'display': 'none'}),
                                    html.Div(id='exec-dummy-3', style={'display': 'none'}),
                                    dcc.Store(id='exec-store', data={}),
                                    dcc.Store(id='exec-hide', data=0),
                                    dcc.Store(id='exec-status-store', data=None),
                                ],
                                id='exec-div',
                                style={'display': 'none'},
                            ),
                            html.Div(id='content-div-right', children=[console_div]),
                        ],
                    ),
                ],
            ),
            ### Confirms a pipe card's destructive action (delete, drop, clear) before it runs.
            dbc.Modal(
                [
                    dbc.ModalHeader(dbc.ModalTitle('Confirm')),
                    dbc.ModalBody(id='manage-confirm-body'),
                    dbc.ModalFooter([
                        dbc.Button("Cancel", color='secondary', id='manage-cancel-button'),
                        dbc.Button("Confirm", color='danger', id='manage-confirm-button'),
                    ]),
                ],
                id='manage-confirm-modal',
                is_open=False,
            ),
            dcc.Store(id='manage-confirm-store', data=None),
        ],
    ),
]
