#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Every console module that declares callbacks is registered on the app, and importing one builds no app.
"""

from tests.api_host._helpers import extract_json, run_python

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
