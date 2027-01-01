#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The action façade (D14): `meerschaum.actions`, `meerschaum.entry()` and `python -m
meerschaum` delegate to the native dispatcher. There are no Python action bodies to test, only the
delegation (what reaches `_core`) and what an end user sees.

Run with:
    PYTHONPATH=$(pwd) MRSM_ROOT_DIR=./test_root MRSM_PLUGINS_DIR=./tests/plugins \\
        python -m pytest tests/test_actions_facade.py -p no:cacheprovider
"""

import os
import subprocess
import sys

import pytest

import meerschaum as mrsm
from meerschaum import _core

from tests import _action_process
from tests._action_process import REPO, _python, _run_python

pytestmark = _action_process.pytestmark


def test_actions_are_the_native_registry():
    """`actions` holds a façade for every native action, with its docstring and subactions."""
    from meerschaum.actions import actions, get_subactions

    native = {name: (doc, subs) for name, doc, _, subs in _core.core_actions()}
    for name, (doc, subs) in native.items():
        function = actions[name]
        assert function.__name__ == name
        assert function.__doc__ == (doc or None)
        assert list(get_subactions(name)) == [sub[0] for sub in subs]
    ### v4's names are all there.
    assert {'sync', 'show', 'install', 'start', 'delete', 'register', 'compose'} <= set(actions)
    ### `drivers` and `completions` are v5-only (DuckDB's shared library, `install driver duckdb`;
    ### the shell completion scripts, `install completions`).
    assert set(get_subactions('install')) == {
        'completions', 'drivers', 'packages', 'plugins', 'required',
    }


def test_get_action_resolves_subactions_by_v4_function_names():
    from meerschaum.actions import get_action, get_main_action_name

    assert get_action(['show', 'pipes']).__name__ == '_show_pipes'
    assert get_action(['show', 'pipe']).__name__ == '_show_pipes'
    assert get_action(['sync']).__name__ == 'sync'
    assert get_action(['not-an-action']) is None
    assert get_main_action_name(['show', 'pipes']) == 'show'


def test_executor_keys_appear_in_the_signature_of_actions_that_accept_them():
    import inspect
    from meerschaum.actions import actions, get_subactions

    assert 'executor_keys' in inspect.signature(actions['attach']).parameters
    assert 'executor_keys' not in inspect.signature(actions['sync']).parameters
    assert 'executor_keys' in inspect.signature(get_subactions('start')['jobs']).parameters


def test_actions_delegate_to_core_run_action(monkeypatch):
    """`actions['sync'](['pipes'], **kw)` is `_core.run_action(['sync', 'pipes'], kw)`."""
    from meerschaum.actions import actions, get_subactions

    calls = []

    def fake_run_action(action, kwargs=None, context=None):
        calls.append((list(action), dict(kwargs or {})))
        return True, "fake"

    monkeypatch.setattr(_core, 'run_action', fake_run_action, raising=False)
    assert actions['sync'](['pipes'], connector_keys=['sql:x'], yes=True) == (True, "fake")
    assert get_subactions('show')['pipes'](['x'], debug=True) == (True, "fake")
    assert actions['show'](action=['version']) == (True, "fake")
    assert calls == [
        (['sync', 'pipes'], {'connector_keys': ['sql:x'], 'yes': True}),
        (['show', 'pipes', 'x'], {'debug': True}),
        (['show', 'version'], {}),
    ]


def test_entry_delegates_to_core_entry(monkeypatch):
    """`mrsm.entry()` splits a string like a shell and passes `_patch_args` through."""
    from meerschaum._internal.entry import entry, entry_without_daemon

    calls = []

    def fake_entry(sysargs, patch=None, context=None):
        calls.append((list(sysargs), patch))
        return True, "fake"

    monkeypatch.setattr(_core, 'entry', fake_entry, raising=False)
    assert entry(['sync', 'pipes', '-i', 'sql:x']) == (True, "fake")
    assert entry("show pipes -c 'sql:main'", _patch_args={'yes': True}) == (True, "fake")
    assert entry_without_daemon(None) == (True, "fake")
    assert calls == [
        (['sync', 'pipes', '-i', 'sql:x'], None),
        (['show', 'pipes', '-c', 'sql:main'], {'yes': True}),
        ([], None),
    ]
    assert mrsm.entry is entry


def test_entry_runs_natively_and_prints_through_python_streams(capsys):
    success, message = mrsm.entry(['show', 'version', '--nopretty'])
    assert success, message
    assert capsys.readouterr().out.strip() == _core.__version__


def test_entry_with_patch_args_reaches_the_action(capsys):
    """`_patch_args` override the parsed arguments, as the shell's `entry(..., _patch_args)`."""
    success, _ = mrsm.entry(['show', 'version'], _patch_args={'nopretty': True})
    assert success
    assert capsys.readouterr().out.strip() == _core.__version__


def test_actions_run_natively_with_keyword_arguments(capsys):
    from meerschaum.actions import actions

    success, message = actions['show'](['version'], nopretty=True)
    assert success, message
    assert capsys.readouterr().out.strip() == _core.__version__


def test_a_failed_native_action_returns_its_tuple():
    success, message = mrsm.entry(['delete', 'users', 'no_such_user_w16', '-y'])
    assert success is False
    assert isinstance(message, str) and message


def test_removed_action_modules_name_their_replacement():
    with pytest.raises(ModuleNotFoundError, match='removed in Meerschaum 5.0'):
        import meerschaum.actions.sync  # noqa: F401
    ### (Importing `meerschaum.api.routes` would first import `meerschaum.api`, which needs the
    ### `api` extra.)
    from meerschaum._internal._removed import removal_message
    assert 'native' in removal_message('meerschaum.api.routes._pipes')
    with pytest.raises(ModuleNotFoundError, match='native'):
        import meerschaum._internal.term  # noqa: F401
    with pytest.raises(ImportError, match='native shell'):
        import meerschaum._internal.shell.updates  # noqa: F401


def test_the_plugin_sdk_names_survive():
    from meerschaum.actions import (
        make_action, pre_sync_hook, post_sync_hook, choose_subaction, choices_docstring,
        get_completer, original_actions, modules, entry, get_shell,
    )
    import meerschaum.plugins as plugins

    assert make_action is plugins.make_action
    assert pre_sync_hook is plugins.pre_sync_hook
    assert post_sync_hook is plugins.post_sync_hook
    assert entry is mrsm.entry
    assert callable(choose_subaction) and callable(choices_docstring) and callable(get_shell)
    assert get_completer(['sync', 'pipes']) is None
    assert 'sync' in original_actions
    assert isinstance(modules, list)


def test_a_plugin_action_is_added_to_actions_and_wins_nothing_over_core():
    from meerschaum.actions import actions, get_action
    import meerschaum.plugins as plugins

    def w16_facade_action(action=None, **kw):
        return True, "plugin"

    w16_facade_action.__module__ = 'plugins.w16_facade'
    try:
        plugins.make_action(w16_facade_action, skip_if_loaded=False)
        assert get_action(['w16_facade_action']) is w16_facade_action
        assert actions['w16_facade_action'](['x']) == (True, "plugin")

        def sync(action=None, **kw):
            return True, "plugin"

        sync.__module__ = 'plugins.w16_facade'
        ### `skip_if_loaded=True` (what `load_plugins()` uses) keeps the core action.
        plugins.make_action(sync, skip_if_loaded=True)
        assert actions['sync'] is not sync
    finally:
        plugins.unload_custom_actions(['w16_facade'])


def test_python_dash_m_runs_the_cli_from_the_extension(tmp_path):
    """`python -m meerschaum ...` is `mrsm ...`: same output, same exit code, no binary involved."""
    from tests._binary import find_binary

    env = {
        **os.environ,
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': str(tmp_path / 'root'),
        'MRSM_PLUGINS_DIR': str(tmp_path / 'plugins'),
    }
    env.pop('MRSM_BIN', None)
    (tmp_path / 'plugins').mkdir()
    (tmp_path / 'root').mkdir()
    via_python = subprocess.run(
        [sys.executable, '-m', 'meerschaum', 'show', 'version', '--nopretty'],
        capture_output=True, text=True, env=env, timeout=60,
    )
    assert via_python.returncode == 0, via_python.stderr
    assert via_python.stdout == _core.__version__ + '\n'

    failing = subprocess.run(
        [sys.executable, '-m', 'meerschaum', 'delete', 'users', 'no_such_user_w16', '-y'],
        capture_output=True, text=True, env=env, timeout=60,
    )
    assert failing.returncode == 1

    binary = find_binary()
    if binary is None:
        return
    ### The standalone binary prints the same thing, and `MRSM_BIN` makes python run it instead.
    direct = subprocess.run(
        [binary, 'show', 'version', '--nopretty'],
        capture_output=True, text=True, env=env, timeout=60,
    )
    assert direct.returncode == 0 and direct.stdout == via_python.stdout
    through_bin = subprocess.run(
        [sys.executable, '-m', 'meerschaum', 'show', 'version', '--nopretty'],
        capture_output=True, text=True, env={**env, 'MRSM_BIN': binary}, timeout=60,
    )
    assert through_bin.returncode == 0 and through_bin.stdout == via_python.stdout


def test_console_script_does_not_import_the_facade(tmp_path):
    """Starting `mrsm` pays for the extension, not for `import meerschaum.Pipe`."""
    (tmp_path / 'root').mkdir()
    (tmp_path / 'plugins').mkdir()
    env = {
        **os.environ,
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': str(tmp_path / 'root'),
        'MRSM_PLUGINS_DIR': str(tmp_path / 'plugins'),
    }
    env.pop('MRSM_BIN', None)
    trace = (
        "import sys\n"
        "sys._meerschaum_cli = True\n"
        "import meerschaum._internal.binary as b\n"
        "rc = b._extension().main(['--version'])\n"
        "sys.stdout.flush()\n"
        "assert rc == 0\n"
        "assert 'meerschaum._internal._facade' not in sys.modules, 'the façade was imported'\n"
        "assert 'meerschaum.core' not in sys.modules\n"
        "print('ok')\n"
    )
    result = subprocess.run(
        [sys.executable, '-c', trace], capture_output=True, text=True, env=env, timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().endswith('ok')


def test_reload_rebuilds_the_plugin_manifest_through_the_worker(tmp_path):
    """`mrsm reload` imports the plugins in a Python worker and writes the manifest."""
    root, plugins = tmp_path / 'root', tmp_path / 'plugins'
    root.mkdir()
    plugins.mkdir()
    (plugins / 'w16_reload.py').write_text("def fetch(pipe, **kwargs):\n    return []\n")
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith('MRSM_') or key == 'MRSM_NO_AUTO_INSTALL'
    }
    env.update({
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': str(root),
        'MRSM_PLUGINS_DIR': str(plugins),
    })
    ### No `MRSM_PYTHON`: the workers use the interpreter that runs the CLI.
    result = subprocess.run(
        [sys.executable, '-m', 'meerschaum', 'reload'],
        capture_output=True, text=True, env=env, timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    manifest = root / 'cache' / 'plugins_manifest.json'
    assert manifest.exists(), result.stdout + result.stderr
    assert 'w16_reload' in manifest.read_text()


def test_an_unusable_mrsm_bin_is_ignored_with_a_warning(tmp_path):
    """`MRSM_BIN` which is not an executable program does not break `python -m meerschaum`."""
    (tmp_path / 'root').mkdir()
    env = {
        **os.environ,
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': str(tmp_path / 'root'),
        'MRSM_BIN': str(tmp_path / 'missing'),
    }
    result = subprocess.run(
        [sys.executable, '-m', 'meerschaum', 'show', 'version', '--nopretty'],
        capture_output=True, text=True, env=env, timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == _core.__version__
    assert 'MRSM_BIN' in result.stderr


def test_a_python_shim_named_mrsm_is_not_mistaken_for_the_binary(tmp_path, monkeypatch):
    """A console script that runs `python -m meerschaum` would start itself again."""
    from meerschaum._internal import binary

    shim = tmp_path / 'mrsm'
    shim.write_text('#!/usr/bin/env python\nimport sys\n')
    shim.chmod(0o755)
    monkeypatch.setenv(binary.BINARY_ENV, str(shim))
    with pytest.warns(RuntimeWarning, match=binary.BINARY_ENV):
        assert binary.explicit_binary() is None
        assert binary.self_command() == [sys.executable, '-P', '-m', 'meerschaum']


def test_the_shell_facade_runs_the_native_cli(capfd):
    """`get_shell(sysargs).cmdloop()` is `mrsm <sysargs>`, here a one-shot command."""
    from meerschaum._internal.entry import get_shell

    get_shell(['show', 'version', '--nopretty'], reload=True).cmdloop()
    assert capfd.readouterr().out.strip() == _core.__version__


def test_adhoc_connectors_are_visible_to_native_actions(tmp_path, capsys):
    """A SQL connector this process defined (not in the config) resolves in `mrsm.entry()`."""
    conn = mrsm.get_connector(
        'sql', 'w16_adhoc', flavor='sqlite', database=str(tmp_path / 'adhoc.db'),
    )
    try:
        pipe = mrsm.Pipe('w16', 'adhoc', instance=conn, columns={'datetime': 'dt'})
        success, message = pipe.sync({'dt': ['2026-01-01'], 'v': [1]})
        assert success, message
        success, message = mrsm.entry(
            ['show', 'rowcounts', '-i', str(conn), '--nopretty', '-c', 'w16', '-m', 'adhoc'],
        )
        capsys.readouterr()
        assert success, message
        success, message = mrsm.entry(
            ['delete', 'pipes', '-i', str(conn), '-c', 'w16', '-m', 'adhoc', '-y'],
        )
        assert success, message
        assert pipe.get_rowcount() == 0
    finally:
        mrsm.connectors.connectors.get('sql', {}).pop('w16_adhoc', None)


def test_prompts_read_pythons_input_not_file_descriptor_zero(monkeypatch, capsys):
    """A patched `input()` (or `sys.stdin`, or Jupyter's stdin) answers the native prompts."""
    import builtins

    asked = []

    def fake_input(prompt=''):
        asked.append(prompt)
        return 'n'

    monkeypatch.setattr(builtins, 'input', fake_input)
    success, message = mrsm.entry(['delete', 'cache'])
    capsys.readouterr()
    assert asked and 'Are you sure' in asked[0], asked
    assert success is False and message == 'Nothing was deleted.'


def test_prompts_end_at_the_end_of_pythons_stdin(monkeypatch, capsys):
    import builtins

    def eof(prompt=''):
        raise EOFError

    monkeypatch.setattr(builtins, 'input', eof)
    success, _ = mrsm.entry(['delete', 'cache'])
    capsys.readouterr()
    assert success is False


def test_running_the_cli_does_not_change_this_processs_environment(monkeypatch):
    import signal
    from meerschaum._internal import binary

    monkeypatch.delenv('MRSM_PYTHON', raising=False)
    monkeypatch.delenv('MRSM_BIN', raising=False)
    handler = signal.getsignal(signal.SIGINT)
    assert binary.run_binary(['show', 'version', '--nopretty']) == 0
    assert 'MRSM_PYTHON' not in os.environ
    ### The CLI runs with SIGINT at its default action and puts Python's handler back.
    assert signal.getsignal(signal.SIGINT) is handler
    assert binary._environment()['MRSM_PYTHON'] == sys.executable


def test_an_invalid_mrsm_bin_is_reported(tmp_path, monkeypatch):
    from meerschaum._internal import binary

    monkeypatch.setenv(binary.BINARY_ENV, str(tmp_path / 'nothing-here'))
    with pytest.warns(RuntimeWarning, match=binary.BINARY_ENV):
        binary.explicit_binary()


def test_probing_a_removed_module_does_not_raise():
    import importlib.util

    spec = importlib.util.find_spec('meerschaum.actions.sync')
    assert spec is not None
    assert importlib.util.find_spec('meerschaum.no_such_module_w16') is None


def test_importing_the_api_package_outside_the_host_is_quiet_and_installs_nothing(tmp_path):
    result = _run_python("import meerschaum.api\nprint('IMPORTED')", tmp_path, timeout=300)
    output = result.stdout + result.stderr
    assert 'Installing packages' not in output and 'semver' not in output, output[-2000:]
    assert 'FileNotFoundError' not in output, output[-2000:]
    if result.returncode != 0:
        ### Without the `api` extra it is one clear error, not a pile of tracebacks.
        assert output.count('Traceback') == 1 and 'meerschaum[api]' in output, output[-2000:]
    else:
        assert 'IMPORTED' in result.stdout


@pytest.mark.skipif(os.name == 'nt', reason="POSIX environments can hold undecodable bytes")
def test_an_undecodable_environment_variable_does_not_panic_the_bindings(tmp_path):
    code = (
        "from meerschaum import _core\n"
        "print(sorted(_core.compose_env_dict({'environment': {'W16': 'x'}}))[:1] != [])\n"
    )
    env = {**os.environ, 'PYTHONPATH': str(REPO), 'MRSM_ROOT_DIR': str(tmp_path / 'root')}
    (tmp_path / 'root').mkdir(exist_ok=True)
    env_bytes = {k.encode(): v.encode() for k, v in env.items()}
    env_bytes[b'W16_BAD'] = b'\xff\xfe'
    ### The environment layers of the config (`MRSM_SQL_*` connectors, `MRSM_CONFIG`) scan every
    ### variable at import: they must skip the one that is not valid UTF-8.
    env_bytes[b'MRSM_SQL_W16ENV'] = f"sqlite:///{tmp_path / 'env.db'}".encode()
    env_bytes[b'MRSM_CONFIG'] = b'{"meerschaum": {"instance": "sql:w16env"}}'
    result = subprocess.run(
        [sys.executable, '-c', code], capture_output=True, env=env_bytes, timeout=60,
    )
    assert result.returncode == 0, result.stderr[-2000:]
    assert b'True' in result.stdout


def test_an_undecodable_environment_variable_does_not_panic_verify_or_the_systemd_text(tmp_path):
    """`Pipe.verify()` (the runtime's `vars`) and the systemd unit text read the environment."""
    code = (
        "import meerschaum as mrsm\n"
        "from meerschaum.jobs.systemd import SystemdExecutor\n"
        "pipe = mrsm.Pipe('w16', 'vars', instance='sql:w16env', columns={'datetime': 'dt'})\n"
        "print('SYNC', pipe.sync({'dt': ['2026-01-01'], 'v': [1]})[0], flush=True)\n"
        "print('VERIFY', pipe.verify()[0], flush=True)\n"
        "text = SystemdExecutor().get_service_file_text('w16job', ['show', 'version'])\n"
        "print('UNIT', 'ExecStart' in text, flush=True)\n"
    )
    (tmp_path / 'root').mkdir()
    (tmp_path / 'plugins').mkdir()
    env = {k.encode(): v.encode() for k, v in os.environ.items()}
    env.update({
        b'PYTHONPATH': str(REPO).encode(),
        b'MRSM_ROOT_DIR': str(tmp_path / 'root').encode(),
        b'MRSM_PLUGINS_DIR': str(tmp_path / 'plugins').encode(),
        b'MRSM_SQL_W16ENV': f"sqlite:///{tmp_path / 'env.db'}".encode(),
        b'W16_BAD': b'\xff\xfe',
    })
    result = subprocess.run(
        [sys.executable, '-c', code], capture_output=True, env=env, timeout=120,
    )
    assert result.returncode == 0, result.stderr[-2000:]
    assert b'VERIFY True' in result.stdout and b'UNIT True' in result.stdout, result.stdout


def test_an_empty_sys_executable_is_an_error_not_a_guess(tmp_path):
    result = _python(tmp_path, r'''
import sys
from meerschaum import _core
from meerschaum._internal import binary
ext = _core.load()
### No interpreter at all (an embedded Python): `sys._base_executable` is the fallback, so it is empty too.
sys.executable = ''
sys._base_executable = ''
for call in (lambda: binary.self_command(), lambda: ext.main(['--version'])):
    try:
        call()
    except RuntimeError as e:
        print('ERROR', 'sys.executable' in str(e))
''')
    assert result.returncode == 0, result.stderr
    assert result.stdout.count('ERROR True') == 2


@pytest.mark.parametrize('status,expected', [(0, 0), (3, 3), (255, 255), (256, 1), (-5, 1)])
def test_the_console_script_maps_exit_codes_like_the_binary(tmp_path, status, expected):
    result = _python(tmp_path, rf'''
import sys
sys._meerschaum_cli = True
import meerschaum._internal.binary as binary

class Fake:
    def main(self, args):
        return {status}

binary._extension = lambda: Fake()
binary.main(['x'])
''')
    assert result.returncode == expected, result.stderr
