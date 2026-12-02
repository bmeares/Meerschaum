#! /usr/bin/env python3


def test_plugin_setup_deactivates_venv_after_exception(monkeypatch):
    """A failed setup hook must not leak its virtual environment."""
    import types
    from meerschaum.core.Plugin import Plugin

    def fail_setup():
        raise RuntimeError("boom")

    plugin = Plugin('failed_setup')
    plugin._module = types.SimpleNamespace(setup=fail_setup)
    events = []
    monkeypatch.setattr(plugin, 'activate_venv', lambda **kw: events.append('activate'))
    monkeypatch.setattr(plugin, 'deactivate_venv', lambda **kw: events.append('deactivate'))

    assert plugin.setup() == (False, "boom")
    assert events == ['activate', 'deactivate']


def test_failed_plugin_install_does_not_poison_next_attempt(tmp_path, monkeypatch):
    """A failed install must not remain marked as active."""
    import meerschaum.config._paths as paths
    from meerschaum.core.Plugin import Plugin

    monkeypatch.setitem(paths.paths, 'PLUGINS_TEMP_RESOURCES_PATH', str(tmp_path))
    plugin = Plugin('missing_install', archive_path=tmp_path / 'missing.tar.gz')

    assert plugin.install(skip_deps=True)[0] is False
    assert plugin.install(skip_deps=True)[0] is False


def test_plugin_install_uses_environment_lock(monkeypatch):
    """Plugin source and dependency mutations must share one process lock."""
    from contextlib import contextmanager
    import meerschaum.utils.packages as packages
    from meerschaum.core.Plugin import Plugin

    events = []

    @contextmanager
    def lock(name):
        events.append(('enter', name))
        yield
        events.append(('exit', name))

    plugin = Plugin('locked_install')
    monkeypatch.setattr(packages, '_pip_install_lock', lock)
    monkeypatch.setattr(plugin, '_install_with_rollback', lambda **kw: (True, "Success"))

    assert plugin.install() == (True, "Success")
    assert events == [('enter', 'locked_install'), ('exit', 'locked_install')]


def test_failed_plugin_install_restores_source_and_environment(tmp_path, monkeypatch):
    """Dependency failures must leave the prior plugin fully intact."""
    import tarfile
    import meerschaum.config._paths as paths
    import meerschaum.plugins as plugins
    import meerschaum.utils.packages as packages
    import meerschaum.utils.venv as venv
    from packaging import version as packaging_version
    from meerschaum.core.Plugin import Plugin

    plugin_name = 'rollback_install'
    plugins_dir = tmp_path / 'plugins'
    temp_dir = tmp_path / 'temp'
    venvs_dir = tmp_path / 'venvs'
    archive_dir = tmp_path / 'archive'
    for path in (plugins_dir, temp_dir, venvs_dir, archive_dir):
        path.mkdir()

    installed_source = plugins_dir / (plugin_name + '.py')
    installed_source.write_text("__version__ = '1.0.0'\nOLD = True\n", encoding='utf-8')
    environment = venvs_dir / plugin_name
    environment.mkdir()
    marker = environment / 'marker.txt'
    marker.write_text('old', encoding='utf-8')
    new_source = archive_dir / (plugin_name + '.py')
    new_source.write_text("__version__ = '2.0.0'\nNEW = True\n", encoding='utf-8')
    archive_path = tmp_path / (plugin_name + '.tar.gz')
    with tarfile.open(archive_path, 'w:gz') as archive:
        archive.add(new_source, arcname=new_source.name)

    monkeypatch.setattr(paths, 'PLUGINS_DIR_PATHS', [plugins_dir])
    monkeypatch.setitem(paths.paths, 'PLUGINS_RESOURCES_PATH', str(plugins_dir))
    monkeypatch.setitem(paths.paths, 'PLUGINS_TEMP_RESOURCES_PATH', str(temp_dir))
    monkeypatch.setitem(paths.paths, 'VIRTENV_RESOURCES_PATH', str(venvs_dir))
    monkeypatch.setattr(plugins, 'sync_plugins_symlinks', lambda **kw: None)
    monkeypatch.setattr(packages, 'reload_meerschaum', lambda **kw: (True, "Success"))
    monkeypatch.setattr(packages, 'attempt_import', lambda *args, **kw: packaging_version)

    def mutate_environment(*args, **kw):
        venv_name = kw.get('venv', args[0] if args else None)
        if venv_name == plugin_name:
            marker.write_text('new', encoding='utf-8')
        return True

    monkeypatch.setattr(venv, 'init_venv', mutate_environment)
    plugin = Plugin(plugin_name, version='1.0.0', archive_path=archive_path)
    monkeypatch.setattr(plugin, 'install_dependencies', lambda **kw: False)

    success, _ = plugin.install(force=True)

    assert not success
    assert installed_source.read_text(encoding='utf-8') == "__version__ = '1.0.0'\nOLD = True\n"
    assert marker.read_text(encoding='utf-8') == 'old'


def test_plugin_registries_use_root_module_and_unload(monkeypatch):
    """Decorators in plugin submodules share one owner and unload together."""
    import sys
    import types
    import meerschaum.actions as actions_module
    import meerschaum.connectors as connectors_module
    import meerschaum.plugins as plugins

    def plugin_function(*args, **kw):
        return True, "Success"

    plugin_function.__module__ = 'plugins.example.submodule'
    plugins.make_action(plugin_function, skip_if_loaded=False)
    plugins.pre_sync_hook(plugin_function)
    plugins.post_sync_hook(plugin_function)
    plugins.api_plugin(plugin_function)
    plugins.dash_plugin(plugin_function)

    assert actions_module._custom_actions_plugins[plugin_function.__name__] == 'example'
    assert plugin_function in plugins._pre_sync_hooks['example']
    assert plugin_function in plugins._post_sync_hooks['example']
    assert plugin_function in plugins._api_plugins['example']
    assert plugin_function in plugins._dash_plugins['example']

    monkeypatch.setattr(plugins, 'get_plugins_names', lambda: ['example'])
    monkeypatch.setattr(connectors_module, 'unload_plugin_connectors', lambda *args, **kw: None)
    sys.modules['plugins'] = types.ModuleType('plugins')
    plugins.unload_plugins(['example'], remove_symlinks=False)

    assert 'plugins' not in sys.modules
    assert 'example' not in plugins._pre_sync_hooks
    assert 'example' not in plugins._post_sync_hooks
    assert 'example' not in plugins._api_plugins
    assert 'example' not in plugins._dash_plugins


def test_plugin_import_error_is_surfaced(tmp_path):
    """A failed plugin import must retain its exception on `Plugin.import_error`."""
    from meerschaum._internal.static import STATIC_CONFIG
    from meerschaum.config.environment import replace_env
    import meerschaum.plugins as plugins
    from meerschaum.core.Plugin import Plugin

    root_dir = tmp_path / 'root'
    plugins_dir = tmp_path / 'plugins'
    plugins_dir.mkdir(parents=True)
    (plugins_dir / 'broken_import.py').write_text("raise RuntimeError('kaboom')\n")

    scope = {
        STATIC_CONFIG['environment']['root']: str(root_dir),
        STATIC_CONFIG['environment']['plugins']: str(plugins_dir),
    }
    try:
        with replace_env(scope):
            from meerschaum.utils.venv import init_venv
            init_venv('broken_import')
            plugins.sync_plugins_symlinks()
            plugin = Plugin('broken_import')
            assert plugin.module is None
            assert isinstance(plugin.import_error, RuntimeError)
            assert 'kaboom' in str(plugin.import_error)
    finally:
        plugins._plugins_import_errors.pop('broken_import', None)


def _make_unimported_plugin(tmp_path, monkeypatch, name: str, source: str):
    """Write a plugin file in an isolated plugins dir without importing it."""
    import meerschaum.config._paths as paths
    from meerschaum.core.Plugin import Plugin

    plugins_dir = tmp_path / 'plugins'
    plugins_dir.mkdir(parents=True, exist_ok=True)
    plugin_file = plugins_dir / f'{name}.py'
    plugin_file.write_text(source, encoding='utf-8')
    monkeypatch.setattr(paths, 'PLUGINS_DIR_PATHS', [plugins_dir])
    monkeypatch.setitem(paths.paths, 'PLUGINS_RESOURCES_PATH', str(plugins_dir))
    plugin = Plugin(name)
    assert plugin.__dict__.get('_module', None) is None
    return plugin


def test_plugin_get_dependencies_preserves_specifiers_extras_and_brackets(tmp_path, monkeypatch):
    """Module-less `get_dependencies()` preserves `==`, `>=`, extras, and nested brackets."""
    source = (
        '"""\n'
        "Example docstring mentioning required = ['not-a-dep==0.0']\n"
        '"""\n'
        'from typing import List, Optional\n'
        "required_other = ['wrong==0.1']\n"
        "def helper():\n"
        "    required = ['local-only==0.2']\n"
        "    return required\n"
        "required: Optional[List[str]] = [\n"
        "    'esptool==4.12.0',\n"
        "    'pyserial>=3.5,<4.0',  # comment with ] and =\n"
        "    'pkg[extra]==1.0',\n"
        "    'nested[a[b]]>=2.0',\n"
        "    'plugin:helper@api:mrsm',\n"
        "]\n"
        "raise RuntimeError('module must not be imported')\n"
    )
    plugin = _make_unimported_plugin(tmp_path, monkeypatch, 'pinned_deps', source)

    deps = plugin.get_dependencies()

    assert deps == [
        'esptool==4.12.0',
        'pyserial>=3.5,<4.0',
        'pkg[extra]==1.0',
        'nested[a[b]]>=2.0',
        'plugin:helper@api:mrsm',
    ]
    assert plugin.get_required_packages() == [
        'esptool==4.12.0',
        'pyserial>=3.5,<4.0',
        'pkg[extra]==1.0',
        'nested[a[b]]>=2.0',
    ]
    assert plugin.__dict__.get('_module', None) is None
    assert '_required' not in plugin.__dict__


def test_plugin_get_dependencies_on_first_line(tmp_path, monkeypatch):
    """Module-less `get_dependencies()` parses `required` on line 1 without a leading newline."""
    source = "required = ['esptool==4.12.0', 'pyserial==3.5']\n"
    plugin = _make_unimported_plugin(tmp_path, monkeypatch, 'first_line_deps', source)

    assert plugin.get_dependencies() == ['esptool==4.12.0', 'pyserial==3.5']


def test_plugin_get_dependencies_handles_missing_tuple_and_dynamic(tmp_path, monkeypatch):
    """Module-less `get_dependencies()` handles tuples, missing `required`, and dynamic expressions."""
    import importlib

    plugin_mod = importlib.import_module('meerschaum.core.Plugin._Plugin')

    warnings_seen = []
    monkeypatch.setattr(plugin_mod, 'warn', lambda msg, **kw: warnings_seen.append(str(msg)))

    simple_plugin = _make_unimported_plugin(
        tmp_path,
        monkeypatch,
        'simple_pins',
        "__version__ = '0.0.1'\nrequired = ['esptool==4.12.0', 'pyserial>=3.5']\n",
    )
    assert simple_plugin.get_dependencies() == ['esptool==4.12.0', 'pyserial>=3.5']
    assert warnings_seen == []

    tuple_plugin = _make_unimported_plugin(
        tmp_path, monkeypatch, 'tuple_deps', "required = ('a==1.0', 'b[x]>=2.0')\n"
    )
    assert tuple_plugin.get_dependencies() == ['a==1.0', 'b[x]>=2.0']
    assert warnings_seen == []

    none_plugin = _make_unimported_plugin(
        tmp_path, monkeypatch, 'none_deps', "required = None\n"
    )
    assert none_plugin.get_dependencies() == []
    assert warnings_seen == []

    no_req_plugin = _make_unimported_plugin(
        tmp_path, monkeypatch, 'no_req', "def f(required=True):\n    return ['not-a-dep']\n"
    )
    assert no_req_plugin.get_dependencies() == []
    assert warnings_seen == []

    dyn_plugin = _make_unimported_plugin(
        tmp_path,
        monkeypatch,
        'dyn_deps',
        "BASE = ['a==1.0']\nrequired = BASE + ['b==2.0']\n",
    )
    assert dyn_plugin.get_dependencies() == []
    assert len(warnings_seen) == 1
    assert 'dyn_deps' in warnings_seen[0]
