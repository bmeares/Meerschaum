#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Virtual environments of isolated teams' processes: a process prepared for a team's scope makes
environments for the team's own plugins only, and an environment made for another interpreter is
upgraded for this one (its plugin's requirements installed again) before the plugin runs in it.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent

LOAD = r'''
import json, os
from meerschaum.plugins import load_plugins
load_plugins()
venvs = os.environ['MRSM_VENVS_DIR']
print('JSON:' + json.dumps(sorted(name for name in os.listdir(venvs) if name != 'mrsm')))
'''

UPGRADE = r'''
import json, os, sys
import meerschaum as mrsm
import meerschaum.utils.packages as packages
### No installer is reached for: the environment is made with `venv` and the requirements'
### installation is recorded.
packages.is_uv_enabled = lambda: False
calls = []
def pip_install(*args, **kwargs):
    calls.append({'packages': list(args), 'venv': kwargs.get('venv')})
    return True
packages.pip_install = pip_install
from meerschaum.utils.venv import venv_target_path
with mrsm.Venv(mrsm.Plugin('mine')):
    target = str(venv_target_path('mine'))
    on_path = target in sys.path
print('JSON:' + json.dumps({'calls': calls, 'target': target, 'on_path': on_path}))
'''


def _run(code, env, cwd):
    result = subprocess.run(
        [sys.executable, '-c', code],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
        cwd=str(cwd),
    )
    assert result.returncode == 0, result.stderr[-6000:]
    line = [line for line in result.stdout.splitlines() if line.startswith('JSON:')][-1]
    return json.loads(line[len('JSON:'):])


@pytest.fixture
def server(tmp_path):
    """A root whose plugins directory holds three plugins, one of them the team's."""
    root = tmp_path / 'root'
    (root / 'config').mkdir(parents=True)
    plugins = tmp_path / 'plugins'
    plugins.mkdir()
    for name in ('mine', 'theirs', 'other'):
        (plugins / f'{name}.py').write_text(
            "__version__ = '0.0.1'\n"
            + ("required = ['tpr-required-pkg']\n" if name == 'mine' else "required = []\n")
        )
    launching = {
        'PATH': os.environ.get('PATH', ''),
        'HOME': os.environ.get('HOME', ''),
        'PYTHONPATH': str(REPO),
        'MRSM_PLUGINS_DIR': str(plugins),
    }
    ### The server's processes link every plugin into the shared plugins package.
    subprocess.run(
        [sys.executable, '-c', 'from meerschaum.plugins import get_plugins; get_plugins()'],
        env={**launching, 'MRSM_ROOT_DIR': str(root)},
        check=True,
        timeout=300,
        cwd=str(tmp_path),
    )
    assert (root / '.internal' / 'plugins' / 'theirs.py').exists()
    return root, plugins, launching


def _team_env(root, plugins, launching, sandbox_marker: bool):
    """
    The environment of a process the server prepared for the team `wetlands` (granted `mine`):
    its own plugins directory and virtual environments. The sandbox itself needs the native
    launcher (`crates/meerschaum-core/src/team_scope/sandbox/tests/rules.rs` checks what it
    prepares); here only the variables are set.
    """
    from meerschaum import _core
    env = _core.access_team_process_env(
        str(root), 'wetlands', [], {**launching, 'MRSM_NO_AUTO_INSTALL': '1'}, plugins=['mine'],
    )
    scope = root / 'team_scopes' / 'id-wetlands'
    view = scope / 'plugins'
    venvs = scope / 'venvs'
    cache = scope / 'cache'
    for directory in (view, venvs, cache):
        directory.mkdir(parents=True, exist_ok=True)
    (view / 'mine.py').symlink_to(plugins / 'mine.py')
    env.update({
        'PYTHONPATH': str(REPO),
        'MRSM_PLUGINS_DIR': str(view),
        'MRSM_VENVS_DIR': str(venvs),
        'XDG_CACHE_HOME': str(cache),
    })
    if sandbox_marker:
        env['MRSM_TEAM_SANDBOX'] = str(scope / 'sandbox.json')
    else:
        env.pop('MRSM_TEAM_SANDBOX', None)
    return env, scope


@pytest.mark.parametrize('sandbox_marker', [False, True])
def test_a_team_process_makes_environments_for_its_own_plugins_only(server, sandbox_marker):
    root, plugins, launching = server
    env, scope = _team_env(root, plugins, launching, sandbox_marker)
    made = _run(LOAD, env, scope)
    assert 'theirs' not in made and 'other' not in made, made
    assert made in ([], ['mine'])
    ### The shared package still links every plugin (the team process never rewrites it).
    for name in ('mine', 'theirs', 'other'):
        assert (root / '.internal' / 'plugins' / f'{name}.py').exists()


def _stale_venv(path: Path) -> None:
    """An environment another interpreter made: its packages are under that Python's `lib`."""
    site = path / 'lib' / 'python3.0' / 'site-packages'
    site.mkdir(parents=True)
    (site / 'tpr_required_pkg.py').write_text("WHO = 'old'\n")
    (path / 'pyvenv.cfg').write_text(
        "home = /nonexistent/python/bin\ninclude-system-site-packages = false\nversion = 3.0.0\n"
    )


def _assert_upgraded(venv: Path, out) -> None:
    current = f'python{sys.version_info.major}.{sys.version_info.minor}'
    assert out['target'] == str(venv / 'lib' / current / 'site-packages'), out
    assert Path(out['target']).is_dir()
    assert out['on_path'], out
    config = (venv / 'pyvenv.cfg').read_text()
    assert 'version = 3.0.0' not in config, config
    assert f'{sys.version_info.major}.{sys.version_info.minor}.' in config, config
    ### The old interpreter's packages are left where they are (another Python may use them).
    assert (venv / 'lib' / 'python3.0' / 'site-packages' / 'tpr_required_pkg.py').exists()
    assert out['calls'] == [{'packages': ['tpr-required-pkg'], 'venv': 'mine'}], out


def test_an_environment_of_another_interpreter_is_upgraded_before_its_plugin_runs(server):
    root, plugins, launching = server
    _stale_venv(root / 'venvs' / 'mine')
    env = {**launching, 'MRSM_ROOT_DIR': str(root)}
    out = _run(UPGRADE, env, root)
    _assert_upgraded(root / 'venvs' / 'mine', out)
    ### Upgraded once: the next process finds it made for this interpreter.
    assert _run(UPGRADE, env, root)['calls'] == []


def test_a_teams_copy_of_another_interpreters_environment_is_upgraded(server):
    root, plugins, launching = server
    env, scope = _team_env(root, plugins, launching, sandbox_marker=True)
    env.pop('MRSM_NO_AUTO_INSTALL', None)
    _stale_venv(scope / 'venvs' / 'mine')
    out = _run(UPGRADE, env, scope)
    _assert_upgraded(scope / 'venvs' / 'mine', out)
