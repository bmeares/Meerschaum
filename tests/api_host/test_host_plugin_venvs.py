#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The API host imports a package plugin's submodules inside the plugin's own venv and never makes
a venv per submodule.
"""

import pathlib
import shutil
import tempfile

import pytest

from tests.api_host._helpers import extract_json, run_python, write_plugin


@pytest.fixture
def scratch():
    base = pathlib.Path.home() / '.cache' / 'mrsm-api-host-tests'
    base.mkdir(parents=True, exist_ok=True)
    root = pathlib.Path(tempfile.mkdtemp(prefix='mrsm-hostvenvs-', dir=base))
    plugins = pathlib.Path(tempfile.mkdtemp(prefix='mrsm-hostvenvs-plugins-', dir=base))
    try:
        yield root, plugins
    finally:
        shutil.rmtree(root, ignore_errors=True)
        shutil.rmtree(plugins, ignore_errors=True)


def test_package_plugin_submodules_share_the_plugin_venv(scratch):
    root, plugins = scratch
    write_plugin(plugins, 'pkgplug', "__version__ = '0.0.1'\n")
    (plugins / 'pkgplug' / 'pages.py').write_text(
        'from meerschaum.utils.venv import active_venvs\n'
        'ACTIVE = sorted(str(v) for v in active_venvs)\n',
        encoding='utf-8',
    )
    (plugins / 'pkgplug' / 'widgets').mkdir()
    (plugins / 'pkgplug' / 'widgets' / '__init__.py').write_text('X = 1\n', encoding='utf-8')
    out = extract_json(run_python(root, plugins, """
import json, sys
from meerschaum.utils.venv import init_venv
assert init_venv('pkgplug')
from meerschaum.api.host._app import _load_host_plugins
_load_host_plugins()
import meerschaum.config.paths as paths
venvs = paths.VIRTENV_RESOURCES_PATH
print('JSON:' + json.dumps({
    'imported': sorted(m for m in sys.modules if m.startswith('plugins.pkgplug')),
    'active_in_submodule': sys.modules['plugins.pkgplug.pages'].ACTIVE,
    'venvs': sorted(p.name for p in venvs.iterdir()) if venvs.exists() else [],
}))
""", extra_env={'MRSM_API_HOST_PLUGINS': 'pkgplug'}))
    assert 'plugins.pkgplug.pages' in out['imported'], out
    assert 'plugins.pkgplug.widgets' in out['imported'], out
    assert 'pages' not in out['venvs'] and 'widgets' not in out['venvs'], out
    assert 'pkgplug' in out['active_in_submodule'], out
