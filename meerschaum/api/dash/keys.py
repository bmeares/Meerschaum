#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Terminal page's action builder: a form for the action, the pipes it applies to and its flags.
Its command is built by `meerschaum.api.dash.execute.build_sysargs`.
"""

from __future__ import annotations
from meerschaum.utils.packages import attempt_import, import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import ui
from meerschaum.api.dash.components import build_icon
from meerschaum._internal.arguments._parser import parser
dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)

omit_flags = {
    'help',
    'gui',
    'version',
    'shell',
    'use_bash',
    'trace',
    'allow_shell_job',
    'action',
    'mrsm_instance',
}

def build_flags_options(is_input: bool = False):
    _flags_options = []
    for a in parser._actions:
        acceptable_args = (a.nargs != 0 if not is_input else a.nargs == 0)
        if acceptable_args or a.dest in omit_flags:
            continue
        _op = {'title': a.help}
        for _trigger in a.option_strings:
            if _trigger.startswith('--'):
                _op['value'] = _trigger
                break
        if not _op.get('value', None):
            _op['value'] = a.dest
        _op['label'] = _op['value']
        _flags_options.append(_op)
    return sorted(_flags_options, key=lambda k: k['label'])

def build_flags_row(index: int, taken_flags: list[str] | None = None):
    """A flag, its value and a button to remove them. The `taken_flags` are not offered."""
    options = [
        option for option in build_flags_options(is_input=True)
        if option['value'] not in (taken_flags or [])
    ]
    return html.Div(
        [
            dcc.Dropdown(
                id={'type': 'input-flags-dropdown', 'index': index},
                multi=False,
                placeholder='Flag',
                options=options,
            ),
            dbc.Input(
                id={'type': 'input-flags-dropdown-text', 'index': index},
                placeholder='Value',
                class_name='terminal-code',
            ),
            html.Button(
                build_icon('x'),
                id={'type': 'input-flags-remove-button', 'index': index},
                type='button',
                className='btn btn-link terminal-flag-remove',
                title='Remove flag',
                **{'aria-label': 'Remove flag'},
            ),
        ],
        id={'type': 'input-flags-row', 'index': index},
        className='terminal-flag-row',
    )


def _keys_dropdown(label: str, dropdown_id: str, **kwargs):
    """One of the filters which choose the action's pipes."""
    return ui.field(
        label,
        dcc.Dropdown(id=dropdown_id, options=[], placeholder='Any', multi=True),
        **kwargs
    )


#: The action builder. `callbacks/dashboard.py` fills the options, `callbacks/terminal.py` keeps
#: the flags' rows and the command, and `callbacks/execute.py` runs it.
action_form = html.Div(
    [
        html.Div(
            [
                ui.field('Action', dbc.Select(
                    id='action-dropdown', options=[], class_name='custom-select',
                ), 'action-dropdown'),
                ui.field('Subaction', dbc.Select(
                    id='subaction-dropdown', options=[], class_name='custom-select',
                ), 'subaction-dropdown', id='subaction-dropdown-div'),
            ],
            className='terminal-fields',
        ),
        ui.field('Arguments', dbc.Input(
            id='subaction-dropdown-text', class_name='terminal-code', autoComplete='off',
        ), 'subaction-dropdown-text'),
        ui.section(
            'Pipes',
            html.Div(
                [
                    _keys_dropdown('Connectors', 'connector-keys-dropdown'),
                    _keys_dropdown('Metrics', 'metric-keys-dropdown'),
                    _keys_dropdown('Locations', 'location-keys-dropdown'),
                    _keys_dropdown('Tags', 'tags-dropdown', id='tags-dropdown-div'),
                ],
                className='terminal-fields',
            ),
            actions=dbc.Button('Clear', id='clear-all-keys-button', color='link', size='sm'),
        ),
        ui.section(
            'Flags',
            [
                dcc.Dropdown(
                    id='flags-dropdown', multi=True, placeholder='Switches', options=[], value=[],
                ),
                html.Div([], id='input-flags-div'),
            ],
            actions=dbc.Button('Add flag', id='add-flag-button', color='link', size='sm'),
        ),
        ui.section(
            'Command',
            [
                html.Pre(id='command-preview', className='mrsm-output'),
                html.Div(
                    ### `terminal_exec_control` shows it to whoever may run actions in the terminal.
                    dbc.Button(
                        'Run', id='go-button', color='primary', disabled=True,
                        style={'width': '100%', 'display': 'none'},
                    ),
                    className='terminal-run',
                ),
            ],
        ),
    ],
    id='action-div',
    className='mrsm-panel terminal-form',
)
