#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The console's Terminal, Settings, Tokens and Users pages, in process.
`tests/console/test_accounts_pages.py` drives them in Chromium.
"""

from tests.api_host._helpers import SIGN_IN, run_python, extract_json
from tests.api_host.test_console_shell import ROUTE


def test_the_command_preview_is_only_for_viewers_who_may_run_it(sandbox):
    """The callback checks the viewer itself: a direct call from another session gets nothing."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SIGN_IN + '''
import json
from unittest import mock
from meerschaum.api.dash import build_dash_app
build_dash_app()
import meerschaum.api.dash.webterm as webterm
from meerschaum.api.dash.callbacks import execute

def preview(session, **changes):
    form = {
        'connector_keys': None, 'metric_keys': ['daily total'], 'location_keys': None, 'tags': None,
        'action': 'show', 'subaction': 'pipes', 'subaction_text': None, 'flags': ['--debug'],
        'input_flags': ['--workers', None], 'input_flags_texts': ['4', None],
        'instance': 'sql:main', 'session_store_data': session, **changes,
    }
    return execute.preview_command(**form)

sessions = {
    'admin': sign_in('ap-admin', user_type='admin'),
    'operator': sign_in('ap-operator', role='operator'),
    'editor': sign_in('ap-editor'),
    'viewer': sign_in('ap-viewer', role='viewer'),
    'no_terminal': sign_in('ap-no-terminal', permissions=['actions:execute', 'jobs:execute', 'jobs:write']),
    'unknown': {'session-id': '00000000-0000-4000-8000-000000000000'},
    'signed_out': None,
}
with mock.patch.object(webterm, 'webterm_enabled', lambda: True):
    previews = {who: preview(session) for who, session in sessions.items()}
    quoted = preview(sessions['admin'], subaction_text="'a b; rm' $(c)")
    unbalanced = preview(sessions['admin'], subaction_text='"a b')
with mock.patch.object(webterm, 'webterm_enabled', lambda: False):
    off = preview(sessions['admin'])
print('JSON:' + json.dumps({
    'previews': previews, 'quoted': quoted, 'unbalanced': unbalanced, 'off': off,
}))
'''))
    previews = out['previews']
    for who in ('admin', 'operator'):
        assert previews[who].startswith('mrsm show pipes'), previews
        assert "'daily total'" in previews[who] and '--workers 4' in previews[who], previews
        assert '--debug' in previews[who] and 'sql:main' in previews[who], previews
    for who in ('editor', 'viewer', 'no_terminal', 'unknown', 'signed_out'):
        assert previews[who] == '', previews
    assert out['off'] == ''
    ### What a shell would interpret is quoted, and a command that cannot be read is explained.
    assert "'a b; rm' '$(c)'" in out['quoted'], out['quoted']
    assert out['unbalanced'] and not out['unbalanced'].startswith('mrsm '), out['unbalanced']


def test_flag_rows_change_one_at_a_time(sandbox):
    """Adding or removing a flag leaves the other rows alone, with what is typed in them."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from dash._callback_context import context_value
from dash._utils import AttributeDict
from dash.exceptions import PreventUpdate
from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash.callbacks import execute

def call(trigger, value, add_clicks, rows, flags):
    context_value.set(AttributeDict(triggered_inputs=(
        [{'prop_id': trigger + '.n_clicks', 'value': value}] if trigger else []
    )))
    ids = [{'type': 'input-flags-remove-button', 'index': row} for row in rows]
    try:
        rows_out, options = execute.update_flags(add_clicks, [None] * len(rows), ids, flags)
    except PreventUpdate:
        return 'unchanged'
    operations = getattr(rows_out, 'to_plotly_json', dict)().get('operations', [])
    return [
        (operation['operation'], operation['location'],
         [option['value'] for option in operation['params']['value'].children[0].options]
         if operation['operation'] == 'Append' else None)
        for operation in operations
    ], isinstance(options, list) and len(options)

def remove(index):
    return json.dumps({'index': index, 'type': 'input-flags-remove-button'}, separators=(',', ':'))

print('JSON:' + json.dumps({
    'load': call(None, None, None, [], []),
    'add': call('add-flag-button', 3, 3, [1, 2], ['--workers', None]),
    'remove': call(remove(2), 1, 3, [1, 2, 3], ['--workers', None, None]),
    'new_row': call(remove(3), None, 3, [1, 2, 3], ['--workers', None, None]),
}))
'''))
    assert out['load'][0] == [] and out['load'][1] > 5
    ((operation, _, offered),), options = out['add']
    ### A flag another row has is not offered again.
    assert operation == 'Append' and '--workers' not in offered and '--begin' in offered
    assert options is False
    assert out['remove'][0] == [['Delete', [1], None]]
    assert out['new_row'] == 'unchanged'


def test_settings_opens_at_its_own_path(sandbox):
    """`/dash/settings` is the Settings page, and needs a session like `/dash/password-reset`."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, ROUTE + '''
import json
from starlette.testclient import TestClient
from meerschaum.api.host import build_app
from meerschaum.api.dash import dash_app
client = TestClient(build_app())
client.get('/dash/_dash-layout')
signed_out = ids(route(client, dash_app, '/dash/settings'))
session_id = '00000000-0000-4000-8000-0000005e1102'
sign_in('ap-settings', role='viewer', session_id=session_id)
client.cookies.set('mrsm-session-id', session_id)
print('JSON:' + json.dumps({
    'signed_out': signed_out,
    'pages': [ids(route(client, dash_app, path, session_id)) for path in (
        '/dash/settings', '/dash/settings/', '/dash/password-reset',
    )],
}))
'''))
    assert 'password-reset-input' not in out['signed_out']
    assert 'location-login' in out['signed_out']
    for page in out['pages']:
        assert {'password-reset-input', 'password-reset-confirm-input', 'password-reset-button'} <= set(
            i for i in page if isinstance(i, str)
        )


def test_a_new_token_says_its_secret_is_shown_once(sandbox):
    """The dialog says so and stays open until its details are copied; the list never has them."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SIGN_IN + '''
import json
import plotly.utils
from meerschaum.api import get_api_connector
from meerschaum.api.dash import build_dash_app
build_dash_app()
from tests.quick_users import User
from meerschaum.api.dash import tokens
from meerschaum.api.dash.callbacks import tokens as callbacks
conn = get_api_connector()
session = sign_in('ap-token-owner', role='viewer')
other = sign_in('ap-token-other', role='viewer')

def text(component):
    return json.dumps(component, cls=plotly.utils.PlotlyJSONEncoder)

opened = callbacks.register_token_click(1, 'ap-once', ['pipes:read'], False, None, session)
dialog = opened[2]
owner = User('ap-token-owner', instance=conn)
token = conn.get_tokens(user=owner, labels=['ap-once'])[0]
details = next(
    node.data for node in dialog[1].children if getattr(node, 'id', None) == 'tokens-register-details'
)
listing, _, _ = callbacks.render_tokens(1, session)
others, _, _ = callbacks.render_tokens(1, other)
signed_out, _, _ = callbacks.render_tokens(1, None)
print('JSON:' + json.dumps({
    'dialog': text(dialog),
    'close_disabled': dialog[2].children[0].disabled,
    'secret_in_list': [secret for secret in (details['Client Secret'], details['API Key']) if secret in text(listing)],
    'listed': 'ap-once' in text(listing),
    'listed_for_others': 'ap-once' in text(others) or 'ap-once' in text(signed_out),
}))
'''))
    assert 'shown only once' in out['dialog'] and 'tokens-register-copy-button' in out['dialog']
    assert out['close_disabled'] is True
    assert out['listed'] and out['secret_in_list'] == []
    assert out['listed_for_others'] is False
