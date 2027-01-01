#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""Discover, load and unload plugins. Decorators share the registries in `_registry`."""

from __future__ import annotations

import pathlib
from collections import defaultdict

import meerschaum as mrsm
from meerschaum.utils.typing import Union, Optional, Dict, List, Tuple
from meerschaum.core.Plugin import Plugin
from meerschaum.plugins._page import figure, figure_json
from meerschaum._internal.team_scope import in_prepared_team_scope as _in_prepared_team_scope
from ._registry import (
    _api_plugins, _plugins_import_errors, _pre_sync_hooks, _post_sync_hooks,
    _actions_daemon_enabled, _action_words, _console_head, _locks, _plugin_endpoints_to_pages,
    _plugins_web_pages, _dash_plugins, _get_parent_plugin,
)
from ._registration import (
    make_action, pre_sync_hook, post_sync_hook, api_plugin, add_plugin_argument,
)
from ._web import (
    add_head, get_console_head, web_page, dash_plugin, web_callback, _mark_public_callback,
    _is_public_callback, _callback_registrations, _new_callback_functions,
)
from ._discovery import (
    native_only, python_namespace_paths, shadowed_plugins, sandboxed_plugins_names,
)
from ._imports import (
    _FIRST_PARTY_PLUGIN_MODULES, plugin_import_guard,
    _import_first_party_plugin, _get_plugins_package_name, _get_loaded_module, import_plugins,
    from_plugin_import,
)

__all__ = (
    "Plugin",
    "make_action",
    "api_plugin",
    "dash_plugin",
    "web_page",
    "web_callback",
    "add_head",
    "import_plugins",
    "from_plugin_import",
    "invalidate_plugins_cache",
    "reload_plugins",
    "get_plugins",
    "get_data_plugins",
    "add_plugin_argument",
    "pre_sync_hook",
    "post_sync_hook",
    "figure",
    "figure_json",
)
__pdoc__ = {
    'venvs': False,
    'data': False,
    'stack': False,
    'plugins': False,
}

_data_plugins_cache: Dict[Tuple[str, ...], List[Plugin]] = {}

# The worker program (`crates/meerschaum-worker/python/host.py`) sets _IN_WORKER here. The registry
# tests replace get_plugins_names here.
# _imports reads both at call time so it sees the worker flag and the installed names.
_IN_WORKER: bool = False


_synced_symlinks: int = 0
_injected_plugin_symlinks = defaultdict(lambda: 0)
def sync_plugins_symlinks(debug: bool = False, warn: bool = True) -> None:
    """
    Update the plugins' internal symlinks.
    """
    from meerschaum.utils.warnings import error, warn as _warn, dprint
    global _synced_symlinks
    with _locks['_synced_symlinks']:
        if _synced_symlinks > 1:
            if debug:
                dprint("Skip syncing symlinks...")
            return

    import os
    import pathlib
    from collections import defaultdict
    from meerschaum.utils.misc import make_symlink, is_symlink
    import meerschaum.config.paths as paths
    from meerschaum.utils.locks import InterProcessLock

    ### An isolated team's process may only read the plugins' symlinks (the server and
    ### every other process keep them); it never rewrites the directory other teams share.
    import meerschaum.config._paths as native_paths
    if _in_prepared_team_scope() or native_paths._TEAM_SOURCE_NAMESPACE is not None:
        with _locks['__path__']:
            if str(paths.PLUGINS_RESOURCES_PATH.parent) not in __path__:
                __path__.append(str(paths.PLUGINS_RESOURCES_PATH.parent))
        with _locks['_synced_symlinks']:
            _synced_symlinks += 1
        return

    with InterProcessLock(paths.PLUGINS_INTERNAL_LOCK_PATH), _locks['internal_plugins']:

        try:
            from importlib.metadata import entry_points
        except ImportError:
            importlib_metadata = mrsm.attempt_import('importlib_metadata', lazy=False)
            entry_points = importlib_metadata.entry_points

        ### NOTE: Allow plugins to be installed via `pip`.
        packaged_plugin_paths = []
        try:
            discovered_packaged_plugins_eps = entry_points(group='meerschaum.plugins')
        except TypeError:
            discovered_packaged_plugins_eps = []

        for ep in discovered_packaged_plugins_eps:
            module_name = ep.name
            for package_file_path in ep.dist.files:
                if package_file_path.suffix != '.py':
                    continue
                if str(package_file_path) == f'{module_name}.py':
                    packaged_plugin_paths.append(package_file_path.locate())
                elif str(package_file_path) == f'{module_name}/__init__.py':
                    packaged_plugin_paths.append(package_file_path.locate().parent)

        if is_symlink(paths.PLUGINS_RESOURCES_PATH) or not paths.PLUGINS_RESOURCES_PATH.exists():
            try:
                paths.PLUGINS_RESOURCES_PATH.unlink()
            except Exception:
                pass

        paths.PLUGINS_RESOURCES_PATH.mkdir(exist_ok=True)

        existing_symlinked_paths = {
            _existing_symlink: pathlib.Path(os.path.realpath(_existing_symlink))
            for item in os.listdir(paths.PLUGINS_RESOURCES_PATH)
            if is_symlink(_existing_symlink := (paths.PLUGINS_RESOURCES_PATH / item))
        }
        injected_symlinked_paths = {
            _injected_symlink: pathlib.Path(os.path.realpath(_injected_symlink))
            for item in os.listdir(paths.PLUGINS_INJECTED_RESOURCES_PATH)
            if is_symlink(_injected_symlink := (paths.PLUGINS_INJECTED_RESOURCES_PATH / item))
        }
        plugins_to_be_symlinked = python_namespace_paths(paths.PLUGINS_DIR_PATHS)
        plugins_to_be_symlinked.extend(packaged_plugin_paths)

        ### Check for duplicates.
        seen_plugins = defaultdict(lambda: 0)
        for plugin_path in plugins_to_be_symlinked:
            plugin_name = plugin_path.stem
            seen_plugins[plugin_name] += 1
        for plugin_name, plugin_count in seen_plugins.items():
            if plugin_count > 1:
                if warn:
                    _warn(f"Found duplicate plugins named '{plugin_name}'.")

        for plugin_symlink_path, real_path in existing_symlinked_paths.items():

            ### Remove invalid symlinks.
            if real_path not in plugins_to_be_symlinked:
                if _injected_plugin_symlinks[plugin_symlink_path] > 1:
                    continue
                if plugin_symlink_path in injected_symlinked_paths:
                    continue
                if real_path in injected_symlinked_paths.values():
                    continue
                ### Only reap a symlink whose target NO LONGER EXISTS (a genuinely stale
                ### plugin). A symlink whose target still exists is a valid plugin from
                ### another configured plugins directory and must not be removed here:
                ### `PLUGINS_DIR_PATHS` is process-global and can transiently fall back to
                ### the host default when `MRSM_PLUGINS_DIR` is momentarily absent from the
                ### environment (e.g. a daemon thread or a `replace_env` context). Removing
                ### valid cross-dir symlinks in that window deletes a project's plugin
                ### links from the shared per-root `.internal/plugins`, so a
                ### `plugin:<name>`-backed background job then fails to import its plugin.
                try:
                    if real_path.exists() and not native_only(real_path):
                        continue
                except Exception:
                    pass
                try:
                    plugin_symlink_path.unlink()
                except Exception:
                    pass

            ### Remove valid plugins from the to-be-symlinked list.
            else:
                plugins_to_be_symlinked.remove(real_path)

        for plugin_path in plugins_to_be_symlinked:
            plugin_symlink_path = paths.PLUGINS_RESOURCES_PATH / plugin_path.name
            try:
                ### There might be duplicate folders (e.g. __pycache__).
                if (
                    plugin_symlink_path.exists()
                    and
                    plugin_symlink_path.is_dir()
                    and
                    not is_symlink(plugin_symlink_path)
                ):
                    continue
                success, msg = make_symlink(plugin_path, plugin_symlink_path)
            except Exception as e:
                success, msg = False, str(e)
            if not success:
                if warn:
                    _warn(
                        f"Failed to create symlink {plugin_symlink_path} "
                        + f"to {plugin_path}:\n    {msg}"
                    )

    with _locks['PLUGINS_INTERNAL_LOCK_PATH']:
        try:
            if not paths.PLUGINS_INIT_PATH.exists():
                paths.PLUGINS_INIT_PATH.touch()
        except Exception as e:
            error(f"Failed to create the file '{paths.PLUGINS_INIT_PATH}':\n{e}")

    with _locks['__path__']:
        if str(paths.PLUGINS_RESOURCES_PATH.parent) not in __path__:
            __path__.append(str(paths.PLUGINS_RESOURCES_PATH.parent))

    with _locks['_synced_symlinks']:
        _synced_symlinks += 1


_loaded_plugins: bool = False
def load_plugins(
    skip_if_loaded: bool = True,
    shell: bool = False,
    debug: bool = False,
) -> None:
    """
    Import Meerschaum plugins and update the actions dictionary.
    """
    global _loaded_plugins
    from meerschaum.utils.warnings import dprint

    if skip_if_loaded and _loaded_plugins:
        if debug:
            dprint("Skip loading plugins...")
        return

    from inspect import isfunction, getmembers
    from meerschaum.config._paths import _TEAM_SOURCE_NAMESPACE
    import meerschaum.config.paths as paths
    from meerschaum.actions import __all__ as _all, modules
    from meerschaum.utils.packages import get_modules_from_package

    with plugin_import_guard():
        if _TEAM_SOURCE_NAMESPACE is not None or shadowed_plugins:
            # Load each granted source with the same environment checks as a named import.
            plugins_modules = [
                module for name in (get_plugins_names() if _TEAM_SOURCE_NAMESPACE is None
                                    else _TEAM_SOURCE_NAMESPACE['names'])
                if name not in shadowed_plugins and (module := import_plugins(name)) is not None
            ]
        else:
            _plugins_names, plugins_modules = get_modules_from_package(
                import_plugins(),
                names = True,
                recursive = True,
                modules_venvs = True
            )

    ### I'm appending here to keep from redefining the modules list.
    new_modules = (
        [
            mod
            for mod in modules
            if not mod.__name__.startswith(paths.PLUGINS_RESOURCES_PATH.stem + '.')
        ]
        + plugins_modules
    )
    n_mods = len(modules)
    for mod in new_modules:
        modules.append(mod)
    for i in range(n_mods):
        modules.pop(0)

    for module in plugins_modules:
        for name, func in list(vars(module).items()):
            if not isfunction(func):
                continue
            if name == module.__name__.split('.')[-1]:
                make_action(
                    func,
                    **{'shell': shell, 'debug': debug},
                    _plugin_name=_get_parent_plugin(function=func),
                    skip_if_loaded=True,
                )

    _loaded_plugins = True


def unload_custom_actions(plugins: Optional[List[str]] = None, debug: bool = False) -> None:
    """
    Unload the custom actions added by plugins.
    """
    from meerschaum.actions import (
        actions,
        _custom_actions_plugins,
        _plugins_actions,
    )

    plugins = plugins if plugins is not None else list(_plugins_actions)

    for plugin in plugins:
        action_names = _plugins_actions.get(plugin, [])
        for action_name in action_names:
            _ = actions.pop(action_name, None)
            _ = _custom_actions_plugins.pop(action_name, None)
            _ = _actions_daemon_enabled.pop(action_name, None)
            _ = _action_words.pop(action_name, None)

        _ = _plugins_actions.pop(plugin, None)


def unload_plugins(
    plugins: Optional[List[str]] = None,
    remove_symlinks: bool = True,
    debug: bool = False,
) -> None:
    """
    Unload the specified plugins from memory.
    """
    global _loaded_plugins, _synced_symlinks
    import os
    import sys
    import pathlib
    import meerschaum.config.paths as paths
    from meerschaum.connectors import unload_plugin_connectors
    if debug:
        from meerschaum.utils.warnings import dprint

    _loaded_plugins = False
    _synced_symlinks = 0

    all_plugins = get_plugins_names()
    plugins = plugins if plugins is not None else all_plugins
    if debug:
        dprint(f"Unloading plugins: {plugins}")

    unload_custom_actions(plugins, debug=debug)
    unload_plugin_connectors(plugins, debug=debug)

    module_prefix = f"{paths.PLUGINS_RESOURCES_PATH.stem}."
    loaded_modules = [mod_name for mod_name in sys.modules if mod_name.startswith(module_prefix)]

    root_plugins_mod = (
        sys.modules.get(paths.PLUGINS_RESOURCES_PATH.stem, None)
        if sorted(plugins) != sorted(all_plugins)
        else sys.modules.pop(paths.PLUGINS_RESOURCES_PATH.stem, None)
    )

    for plugin_name in plugins:
        for mod_name in loaded_modules:
            if (
                mod_name[len(module_prefix):].startswith(plugin_name + '.')
                or mod_name[len(module_prefix):] == plugin_name
            ):
                _ = sys.modules.pop(mod_name, None)

        if root_plugins_mod is not None and plugin_name in root_plugins_mod.__dict__:
            try:
                delattr(root_plugins_mod, plugin_name)
            except Exception:
                pass

        ### Unload sync hooks.
        _ = _pre_sync_hooks.pop(plugin_name, None)
        _ = _post_sync_hooks.pop(plugin_name, None)
        _ = _plugins_import_errors.pop(plugin_name, None)

        ### Unload API endpoints and pages.
        _ = _dash_plugins.pop(plugin_name, None)
        _ = _api_plugins.pop(plugin_name, None)
        with _locks['_console_head']:
            _ = _console_head.pop(plugin_name, None)
        web_page_funcs = _plugins_web_pages.pop(plugin_name, None) or []
        page_groups_to_pop = []
        for page_group, page_functions in _plugin_endpoints_to_pages.items():
            page_functions_to_pop = [
                page_str
                for page_str, page_payload in page_functions.items()
                if page_payload.get('function', None) in web_page_funcs
            ]
            for page_str in page_functions_to_pop:
                page_functions.pop(page_str, None)
            if not page_functions:
                page_groups_to_pop.append(page_group)

        for page_group in page_groups_to_pop:
            _plugin_endpoints_to_pages.pop(page_group, None)

        ### Remove all but injected symlinks.
        if remove_symlinks:
            dir_symlink_path = paths.PLUGINS_RESOURCES_PATH / plugin_name
            dir_symlink_injected_path = paths.PLUGINS_INJECTED_RESOURCES_PATH / plugin_name
            file_symlink_path = paths.PLUGINS_RESOURCES_PATH / f"{plugin_name}.py"
            file_symlink_injected_path = paths.PLUGINS_INJECTED_RESOURCES_PATH / f"{plugin_name}.py"

            ### Only remove a symlink whose target NO LONGER EXISTS (a genuinely stale
            ### plugin). The per-root `.internal/plugins` directory is SHARED by every
            ### process operating on that root — including a `plugin:<name>`-backed
            ### background job that may have been started moments earlier (e.g. by
            ### `mrsm compose start jobs`, which loads project plugins, starts the job
            ### daemon, then unloads). Removing a still-valid plugin symlink here deletes
            ### it out from under that daemon, so its plugin import fails with
            ### "Plugin '<name>' cannot be found". In-memory unloading (popping
            ### `sys.modules` above) is process-local and is all that unloading needs;
            ### the symlink lifecycle is owned by `sync_plugins_symlinks`.
            def _target_exists(symlink_path):
                try:
                    return pathlib.Path(os.path.realpath(symlink_path)).exists()
                except Exception:
                    return False

            try:
                if (
                    dir_symlink_path.exists()
                    and not dir_symlink_injected_path.exists()
                    and not _target_exists(dir_symlink_path)
                ):
                    dir_symlink_path.unlink()
            except Exception:
                pass

            try:
                if (
                    file_symlink_path.exists()
                    and not file_symlink_injected_path.exists()
                    and not _target_exists(file_symlink_path)
                ):
                    file_symlink_path.unlink()
            except Exception:
                pass


def invalidate_plugins_cache() -> None:
    """
    Pop the cached `plugins` package and its submodules from `sys.modules`
    and reset the loaded-plugins state.

    The `plugins` package caches its `__path__` (the resolved
    `PLUGINS_RESOURCES_PATH`) at import time. When the active root or
    plugins-dir scope changes in-process (e.g. via
    `meerschaum.config.environment.replace_env`), that stale `__path__`
    makes subsequent plugin imports re-discover plugins under the previous
    scope's `.internal/plugins` directory. Call this whenever the plugins
    scope changes so the next import rebuilds against the current
    `PLUGINS_RESOURCES_PATH`.
    """
    global _loaded_plugins, _synced_symlinks
    import sys
    import meerschaum.config.paths as paths

    plugins_stem = paths.PLUGINS_RESOURCES_PATH.stem
    module_prefix = plugins_stem + '.'
    for mod_name in [
        mod_name
        for mod_name in sys.modules
        if mod_name == plugins_stem or mod_name.startswith(module_prefix)
    ]:
        _ = sys.modules.pop(mod_name, None)

    _loaded_plugins = False
    ### Also reset the symlinks counter — it's per-scope state, and leaving it
    ### >1 makes `sync_plugins_symlinks` skip creating the new scope's
    ### `.internal/plugins` (so `plugins` imports as an empty namespace package).
    _synced_symlinks = 0


def reload_plugins(plugins: Optional[List[str]] = None, debug: bool = False) -> None:
    """
    Reload plugins back into memory.

    Parameters
    ----------
    plugins: Optional[List[str]], default None
        The plugins to reload. `None` will reload all plugins.

    """
    global _synced_symlinks
    unload_plugins(plugins, debug=debug)
    _synced_symlinks = 0
    sync_plugins_symlinks(debug=debug)
    load_plugins(skip_if_loaded=False, debug=debug)


def get_plugins(*to_load, try_import: bool = True) -> Union[Tuple[Plugin], Plugin]:
    """
    Return a list of `Plugin` objects.

    Parameters
    ----------
    to_load:
        If specified, only load specific plugins.
        Otherwise return all plugins.

    try_import: bool, default True
        If `True`, allow for plugins to be imported.
    """
    import meerschaum.config.paths as paths
    import os
    sync_plugins_symlinks()
    sandboxed_names = sandboxed_plugins_names()
    if to_load:
        names = list(to_load)
    elif sandboxed_names is not None:
        names = sandboxed_names
    else:
        names = [
            (
                name if (paths.PLUGINS_RESOURCES_PATH / name).is_dir()
                else name[:-3]
            )
            for name in os.listdir(paths.PLUGINS_RESOURCES_PATH)
            if name != '__init__.py'
        ]
    _plugins = [Plugin(name) for name in names if name not in shadowed_plugins]
    plugins = tuple(plugin for plugin in _plugins if plugin.is_installed(try_import=try_import))
    if len(to_load) == 1:
        if len(plugins) == 0:
            raise ValueError(f"Plugin '{to_load[0]}' is not installed.")
        return plugins[0]
    return plugins


def get_plugins_names(*to_load, **kw) -> List[str]:
    """
    Return a list of installed plugins.
    """
    return [plugin.name for plugin in get_plugins(*to_load, **kw)]


def get_plugins_modules(*to_load, **kw) -> List['ModuleType']:
    """
    Return a list of modules for the installed plugins, or `None` if things break.
    """
    return [plugin.module for plugin in get_plugins(*to_load, **kw)]


def get_data_plugins() -> List[Plugin]:
    """
    Only return the modules of plugins with either `fetch()` or `sync()` functions.
    """
    import inspect
    plugins = get_plugins()

    ### ponytail: cache on the installed plugins' names.
    ### Accessing `plugin.module` re-enters `import_plugins()` (venv activation +
    ### a nested `get_plugins()`) for every plugin, so an uncached call costs
    ### hundreds of milliseconds. The shell completer calls this on every keystroke
    ### (via `get_connector_labels()`), which is what made typing `-c` laggy.
    ### Installing or removing a plugin changes the key, so the cache self-invalidates;
    ### editing a plugin in place requires a restart to pick up a new `fetch()`/`sync()`.
    cache_key = tuple(plugin.name for plugin in plugins)
    if cache_key in _data_plugins_cache:
        return _data_plugins_cache[cache_key]

    data_names = {'sync', 'fetch'}
    data_plugins = []
    for plugin in plugins:
        if plugin.module is None:
            continue
        for name, ob in list(vars(plugin.module).items()):
            if not inspect.isfunction(ob):
                continue
            if name not in data_names:
                continue
            data_plugins.append(plugin)

    _data_plugins_cache[cache_key] = data_plugins
    return data_plugins


def inject_plugin_path(
    plugin_path: pathlib.Path,
    plugins_resources_path: Optional[pathlib.Path] = None) -> None:
    """
    Inject a plugin as a symlink into the internal `plugins` directory.

    Parameters
    ----------
    plugin_path: pathlib.Path
        The path to the plugin's source module.
    """
    import meerschaum.config.paths as paths
    from meerschaum.utils.misc import make_symlink
    if plugins_resources_path is None:
        plugins_resources_path = paths.PLUGINS_RESOURCES_PATH
        plugins_injected_resources_path = paths.PLUGINS_INJECTED_RESOURCES_PATH
    else:
        plugins_injected_resources_path = plugins_resources_path / '.injected'

    if plugin_path.is_dir():
        plugin_name = plugin_path.name
        dest_path = plugins_resources_path / plugin_name
        injected_path = plugins_injected_resources_path / plugin_name
    elif plugin_path.name == '__init__.py':
        plugin_name = plugin_path.parent.name
        dest_path = plugins_resources_path / plugin_name
        injected_path = plugins_injected_resources_path / plugin_name
    elif plugin_path.name.endswith('.py'):
        plugin_name = plugin_path.name[:(-1 * len('.py'))]
        dest_path = plugins_resources_path / plugin_path.name
        injected_path = plugins_injected_resources_path / plugin_path.name
    else:
        raise ValueError(f"Cannot deduce plugin name from path '{plugin_path}'.")

    _injected_plugin_symlinks[dest_path] += 1
    make_symlink(plugin_path, dest_path)
    make_symlink(plugin_path, injected_path)
