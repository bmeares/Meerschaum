#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The console's default instance (`meerschaum.api.dash.connectors.default_instance_keys`) on
sandboxed SQLite with real console sessions (`SIGN_IN`): before an instance is selected, every
console fallback uses the viewer's team instance, else the API's own instance.
"""

from tests.api_host._helpers import SIGN_IN, run_python, extract_json


SEED = SIGN_IN + '''
import json
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from dash._callback_context import context_value
from dash._utils import AttributeDict
conn = get_api_connector()
INSTANCE = str(conn)

def team(name, **attributes):
    record = mrsm.Team(name, instance=conn, attributes=attributes)
    if not record.exists():
        assert record.register()[0]
    return record

from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash import access
'''


def test_console_falls_back_to_the_viewers_team_instance_when_no_instance_is_selected(sandbox):
    """
    Before the instance dropdown is filled (`instance-select.value` empty, no `mrsm-instance`
    cookie), every console fallback for instance keys uses the viewer's team instance (their
    primary team's when several teams have one), else the API's own instance, and the keys
    callback raises no alert.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
import flask
import plotly.utils
from meerschaum.connectors import get_connector
from tests.quick_users import User
from meerschaum.api.dash import components, connectors, pipes as pipes_module, pipes_table
from meerschaum.api.dash.callbacks import dashboard as dashboard_cb

team('fb-alpha', isolated=True, instance='sql:fbalpha', connectors=['sql:fbalpha'])
team('fb-beta', isolated=True, instance='sql:fbbeta', connectors=['sql:fbbeta'])
get_connector('sql', 'fbalpha', flavor='sqlite', database=':memory:', teams=['fb-alpha'])
get_connector('sql', 'fbbeta', flavor='sqlite', database=':memory:', teams=['fb-beta'])

SESSIONS = {
    'isolated': sign_in('fb-iso', role='operator', teams={'fb-alpha': 'member'}),
    'primary': sign_in('fb-primary', role='operator', teams={'fb-alpha': 'member', 'fb-beta': 'member'}),
    'plain': sign_in('fb-plain', role='operator'),
}
attributes = dict(conn.get_user_attributes(User('fb-primary', instance=conn)) or {})
attributes['primary_team'] = 'fb-beta'
assert conn.set_user_attributes(User('fb-primary', instance=conn), attributes)[0]
access.forget()

app = flask.Flask('t')

def plain(component):
    return json.loads(json.dumps(component, cls=plotly.utils.PlotlyJSONEncoder))

def find_id(node, target_id):
    if isinstance(node, list):
        for child in node:
            found = find_id(child, target_id)
            if found is not None:
                return found
    elif isinstance(node, dict):
        if node.get('props', {}).get('id') == target_id:
            return node
        return find_id(node.get('props', {}).get('children'), target_id)
    return None

update_keys_options = getattr(dashboard_cb.update_keys_options, '__wrapped__', dashboard_cb.update_keys_options)

out = {'server': INSTANCE}
for who, session in SESSIONS.items():
    headers = {'Cookie': f"mrsm-session-id={session['session-id']}"}
    states = {'instance-select.value': None, 'session-store.data': session}
    with app.test_request_context('/dash', headers=headers):
        token = context_value.set(AttributeDict(**{'triggered_inputs': [], 'state_values': states}))
        try:
            result = update_keys_options(None, None, None, None, None)
            web_connector = str(connectors.get_web_connector(states))
        finally:
            context_value.reset(token)
        navbar = plain(pipes_module.build_pipes_navbar())
        pages_select = plain(components.build_pages_instance_select())
        out[who] = {
            'keys_callback': result[4],
            'keys_alerts': [str(alert) for alert in (result[5] or [])],
            'web_connector': web_connector,
            'default': connectors.default_instance_keys(),
            'pipes_table': pipes_table.global_instance_keys(),
            'pipes_navbar': find_id(navbar, 'pipes-instance-select')['props']['value'],
            'instance_dropdown': find_id(pages_select, 'pages-instance-select')['props']['value'],
        }
print('JSON:' + json.dumps(out, default=str))
'''))
    expected = {'isolated': 'sql:fbalpha', 'primary': 'sql:fbbeta', 'plain': out['server']}
    for who, keys in expected.items():
        got = out[who]
        assert got['keys_alerts'] == [], (who, got['keys_alerts'])
        for fallback in (
            'keys_callback', 'web_connector', 'default', 'pipes_table', 'pipes_navbar',
            'instance_dropdown',
        ):
            assert got[fallback] == keys, (who, fallback, got)


def test_an_unreadable_console_instance_falls_back_and_says_why(sandbox):
    """
    When the console's global instance cannot be read, the default falls back to the viewer's
    team instance (else the API's own) and warns with the cause instead of hiding it.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
import meerschaum.utils.warnings
from meerschaum.api.dash import connectors, instances

def broken(viewer=None):
    raise RuntimeError('the instance cookie is unreadable')

caught = []
instances.display_instance_keys = broken
meerschaum.utils.warnings.warn = lambda *args, **kwargs: caught.append(' '.join(map(str, args)))
keys = connectors.default_instance_keys(viewer=None)
print('JSON:' + json.dumps({'keys': keys, 'instance': INSTANCE, 'warnings': caught}))
'''))
    assert out['keys'] == out['instance'], out
    assert any('the instance cookie is unreadable' in w for w in out['warnings']), out
