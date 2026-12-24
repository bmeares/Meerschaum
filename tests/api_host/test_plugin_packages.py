#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Plugins page's Install packages: `install required <plugin>` for the whole server, so for
administrators only, whatever the browser asks.
"""

from __future__ import annotations

import json

from tests.api_host._helpers import extract_json
from tests.api_host.test_team_plugins import MANAGE_REFUSAL, _run, plugins_dir

PACKAGES_REFUSAL = 'Only administrators can install packages.'


def test_only_administrators_install_a_plugins_packages(plugins_dir):
    """
    The policy and the callback refuse a team's plugin manager, a member and a visitor before the
    server is asked; an administrator's request names the installed plugin and nothing else.
    """
    root, plugins = plugins_dir
    (plugins / 'mine.py').write_text("required = ['pkg-that-is-missing-xyz']\n")
    out = extract_json(_run(root, plugins, '''
import json
from meerschaum.api.dash._plugins._policy import rights_for_session
from meerschaum.api.dash.callbacks import plugins as callbacks
from meerschaum.api.dash.plugins import build_installed_plugins_table
import meerschaum.api.dash._server_jobs as server_jobs

admin = sign_in('pp-admin', user_type='admin')
writer = sign_in('pp-writer', role='editor', teams={'pp-builders': 'member'})
member = sign_in('pp-member', role='editor', teams={'pp-readers': 'member'})
team_settings('pp-builders', plugins_write=True, plugins=['mine'])
requested = []
server_jobs._request = lambda method, path, username, body=None, **kwargs: (
    requested.append([method, path, username, body]) or (True, 'Started.', {'job': 'execute-test0002'}))

def run(name, session):
    alert, run_data, _ = callbacks.run_plugin_action('packages', name, session)
    text = json.dumps(alert.to_plotly_json(), default=lambda o: o.to_plotly_json())
    return [text, run_data if isinstance(run_data, dict) else None]

plugin = {'name': 'mine', 'version': '1.0', 'kind': 'python', 'provides': [],
          'required': ['pkg-that-is-missing-xyz'], 'missing': ['pkg-that-is-missing-xyz']}
def offered(**rights):
    return "'action': 'packages'" in str(build_installed_plugins_table([plugin], **rights))

out = {
    'manages': rights_for_session(writer).action_refusal('uninstall', 'mine', {'mine'}),
    'policy': {key: rights_for_session(session).action_refusal('packages', 'mine', {'mine'})
               for key, session in (('admin', admin), ('writer', writer), ('member', member), ('visitor', {}))},
    'writer': run('mine', writer),
    'member': run('mine', member),
    'visitor': run('mine', {}),
    'absent': run('absent', admin),
    'unsafe': run('../mine', admin),
    'requested_before': list(requested),
    'admin': run('mine', admin),
    'requested': requested,
    'offered': {'admin': offered(admin=True), 'manager': offered(manageable=['mine'])},
}
print('JSON:' + json.dumps(out))
'''))
    ### The team's plugin manager may uninstall the plugin, but not install packages for it.
    assert out['manages'] is None
    assert out['policy'] == {
        'admin': None, 'writer': PACKAGES_REFUSAL, 'member': MANAGE_REFUSAL, 'visitor': MANAGE_REFUSAL,
    }
    assert PACKAGES_REFUSAL in out['writer'][0] and MANAGE_REFUSAL in out['member'][0]
    assert 'Sign in to manage plugins.' in out['visitor'][0]
    assert [out[key][1] for key in ('writer', 'member', 'visitor', 'absent', 'unsafe')] == [None] * 5
    assert out['requested_before'] == []
    assert "Installing packages for plugin 'mine'" in out['admin'][0]
    assert out['admin'][1] == {'job': 'execute-test0002', 'action': 'packages', 'plugin': 'mine'}
    assert out['requested'] == [['POST', '/execute', 'pp-admin', {'sysargs': ['install', 'required', 'mine']}]]
    assert out['offered'] == {'admin': True, 'manager': False}


def test_a_package_run_is_its_owners(plugins_dir):
    """A run's record is read from the job itself, for the user who started it only."""
    root, plugins = plugins_dir
    out = extract_json(_run(root, plugins, '''
import json
from types import SimpleNamespace
from meerschaum.api.dash._plugins import _lifecycle

def record(owner, sysargs):
    return _lifecycle.plugin_run_record(SimpleNamespace(
        sysargs=sysargs,
        daemon=SimpleNamespace(properties={'mrsm_execution': {'origin': 'api_execute', 'owner': owner}}),
    ), 'pp-admin')

print('JSON:' + json.dumps({
    'own': record('pp-admin', ['install', 'required', 'mine']),
    'someone_else': record('pp-other', ['install', 'required', 'mine']),
    'unsafe': record('pp-admin', ['install', 'required', '../mine']),
    'more': record('pp-admin', ['install', 'required', 'mine', 'other']),
    'other_command': record('pp-admin', ['install', 'packages', 'mine']),
}))
'''))
    assert out.pop('own') == {'plugin': 'mine', 'action': 'packages'}
    assert set(out.values()) == {None}, out
