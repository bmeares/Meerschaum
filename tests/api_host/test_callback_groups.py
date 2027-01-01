#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Every console module that declares callbacks is registered on the app, and importing one builds no app.
"""

from tests.api_host._helpers import extract_json, run_python, write_plugin

CODE = """
import importlib, json, pkgutil
from meerschaum.api import dash as console
from meerschaum.api.dash import callbacks
from meerschaum.api.dash.callback_group import CallbackGroup

declaring = set()
for info in pkgutil.walk_packages(callbacks.__path__, callbacks.__name__ + '.'):
    module = importlib.import_module(info.name)
    if any(isinstance(value, CallbackGroup) for value in vars(module).values()):
        declaring.add(module.__name__)
print('JSON:' + json.dumps({
    'built': 'dash_app' in vars(console),
    'declaring': sorted(declaring),
    'registered': [module.__name__ for module in callbacks.CALLBACK_MODULES],
}))
"""


def test_every_module_that_declares_callbacks_is_registered_once(tmp_path):
    plugins = tmp_path / 'plugins'
    plugins.mkdir()
    out = extract_json(run_python(tmp_path, plugins, CODE))
    assert not out['built']
    assert sorted(out['registered']) == out['declaring']


PLUGIN = """
from meerschaum.api.dash import dash_app
from meerschaum.plugins import web_page

@web_page('groups-demo', login_required=False)
def page():
    from dash import html
    return html.Div(id='groups-demo-out')
"""

BUILD_CODE = """
import json
from meerschaum.api.dash import build_dash_app
app = build_dash_app()
from meerschaum.api.dash.callbacks.dashboard import _paths
print('JSON:' + json.dumps({'page': '/dash/groups-demo' in _paths}))
"""


def test_a_plugin_may_import_dash_app_at_its_top_level(tmp_path):
    """Building the console imports the callbacks, which load the plugins, which may want `dash_app`."""
    plugins = tmp_path / 'plugins'
    plugins.mkdir()
    write_plugin(plugins, 'groupsdemo', PLUGIN)
    result = run_python(tmp_path, plugins, BUILD_CODE, host_mode=False)
    assert extract_json(result)['page'], result.stderr[-3000:]
