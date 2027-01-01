"""Isolated teams in the web console on sandboxed SQLite with real console sessions (`SIGN_IN`):

- a member of an isolated team is walled off from Everyone: its pipes, jobs, connectors, plugins,
  teams and accounts, and they never hold the permissions that act with the server's credentials;
- a member of an isolated team and an open team keeps the open team's view;
- New team creates the team with its settings (isolation, default instance, grants), and with a
  database of its own it writes the team's default connector, which Settings preserves.
- the console picks up connectors written by other processes.
"""

from tests.api_host._helpers import SIGN_IN

SEED = SIGN_IN + '''
import json
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from dash._callback_context import context_value
from dash._utils import AttributeDict
conn = get_api_connector()
INSTANCE = str(conn)

def trigger(prop_id, value=1):
    context_value.set(AttributeDict(**{'triggered_inputs': [{'prop_id': prop_id, 'value': value}]}))

def team(name, **attributes):
    record = mrsm.Team(name, instance=conn, attributes=attributes)
    if not record.exists():
        assert record.register()[0]
    return record

def make(mk, access=None):
    params = {'access': access} if access is not None else {}
    pipe = mrsm.Pipe('ti:src', mk, instance=conn, parameters=params)
    if pipe.get_id() is None:
        assert pipe.register()[0]
    return pipe

from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash import access, team_setup, teams as team_records, viewer as viewer_model
'''
