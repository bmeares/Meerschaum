"""Resolve plugin modules and import their attributes under the worker import guard."""

from __future__ import annotations

import contextlib
import pathlib
import sys

from meerschaum.utils.typing import Any, List, Tuple, Union
from ._discovery import shadowed_plugins
from ._registry import _locks, _plugins_import_errors

# The package that imported this module. After `reload_package()`, functions kept from before the
# reload still use their own guard.
plugins_module = sys.modules[__package__]

_FIRST_PARTY_PLUGIN_MODULES = {
    'compose': 'meerschaum.compose',
}


@contextlib.contextmanager
def plugin_import_guard():
    """
    Hold while plugin modules are imported. In a worker's interpreter no worker is started
    meanwhile (`_core.plugin_import_begin()`): a plugin whose import syncs a `plugin:` pipe or
    calls `mrsm.entry()` would otherwise start workers without end, each importing it again.
    Anywhere else this does nothing.
    """
    if not plugins_module._IN_WORKER:
        yield
        return
    from meerschaum import _core
    _core.plugin_import_begin()
    try:
        yield
    finally:
        _core.plugin_import_end()


def _import_first_party_plugin(plugin_import_name: str):
    """Import a compatibility alias for a plugin which moved into Meerschaum core."""
    import importlib

    plugin_import_parts = plugin_import_name.split('.')
    module_root = _FIRST_PARTY_PLUGIN_MODULES.get(plugin_import_parts[0], None)
    if module_root is None:
        return None
    return importlib.import_module('.'.join([module_root] + plugin_import_parts[1:]))


def _get_plugins_package_name() -> str:
    """
    Return the import name of the plugins package (`plugins`)
    without resolving (and creating) the plugins resources directory.
    """
    from meerschaum.config._paths import paths
    path_parts = paths['PLUGINS_RESOURCES_PATH']
    last_part = path_parts[-1] if isinstance(path_parts, (list, tuple)) else path_parts
    return pathlib.Path(last_part).stem


def _get_loaded_module(module_name: str) -> Union['ModuleType', None]:
    """
    Return a fully-initialized module from `sys.modules`, else `None`.
    A module still being imported (e.g. by another thread) is not returned.
    """
    module = sys.modules.get(module_name, None)
    if module is None:
        return None
    if getattr(getattr(module, '__spec__', None), '_initializing', False):
        return None
    return module


def import_plugins(
    *plugins_to_import: Union[str, List[str], None],
    warn: bool = True,
) -> Union[
    'ModuleType', Tuple['ModuleType', None]
]:
    """
    Import the Meerschaum plugins directory.

    Parameters
    ----------
    plugins_to_import: Union[str, List[str], None]
        If provided, only import the specified plugins.
        Otherwise import the entire plugins module. May be a string, list, or `None`.
        Defaults to `None`.

    warn: bool, default True
        Print import errors. A named plugin's error is also available on `Plugin.import_error`.

    Returns
    -------
    A module of list of modules, depening on the number of plugins provided.

    """
    import importlib
    from meerschaum.core.Plugin import Plugin
    import meerschaum.config._paths as native_paths
    import meerschaum.config.paths as paths
    from meerschaum.utils.misc import flatten_list
    from meerschaum.utils.venv import (
        is_venv_active, activate_venv, deactivate_venv, Venv, ensure_default_venvs,
    )
    from meerschaum.utils.warnings import warn as _warn
    plugins_to_import = list(plugins_to_import)
    ### PARITY: v4 had already activated the shared 'mrsm' venv (`attempt_import`) before the first
    ### plugin was imported, so plugin code with its own `required` venv still saw it.
    ensure_default_venvs()
    prepended_sys_path = False
    with _locks['sys.path']:

        # Library plugins may supply dependencies of the plugin being loaded.
        plugins_names = plugins_module.get_plugins_names()
        already_active_venvs = {
            plugin_name
            for plugin_name in plugins_names
            if is_venv_active(plugin_name)
        }

        if not sys.path or sys.path[0] != str(paths.PLUGINS_RESOURCES_PATH.parent):
            prepended_sys_path = True
            sys.path.insert(0, str(paths.PLUGINS_RESOURCES_PATH.parent))

        if not plugins_to_import:
            # The launcher creates an empty package for these sources. Its individual
            # plugins activate their own dependencies when they are imported.
            package_venvs = plugins_names if native_paths._TEAM_SOURCE_NAMESPACE is None else ()
            for plugin_name in package_venvs:
                activate_venv(plugin_name)
            try:
                with plugin_import_guard():
                    imported_plugins = importlib.import_module(paths.PLUGINS_RESOURCES_PATH.stem)
            except ImportError as e:
                if warn:
                    _warn(f"Failed to import the plugins module:\n    {e}")
                    import traceback
                    traceback.print_exc()
                imported_plugins = None
            for plugin_name in package_venvs:
                if plugin_name in already_active_venvs:
                    continue
                deactivate_venv(plugin_name)

        else:
            imported_plugins = []
            for plugin_name in flatten_list(plugins_to_import):
                if plugin_name.split('.', 1)[0] in shadowed_plugins:
                    imported_plugins.append(None)
                    continue
                plugin = Plugin(plugin_name)
                try:
                    with Venv(plugin, init_if_not_exists=False), plugin_import_guard():
                        imported_plugins.append(
                            importlib.import_module(
                                f'{paths.PLUGINS_RESOURCES_PATH.stem}.{plugin_name}'
                            )
                        )
                    _ = _plugins_import_errors.pop(plugin_name, None)
                except Exception as e:
                    _plugins_import_errors[plugin_name] = e
                    imported_plugins.append(None)
                    if not warn:
                        continue
                    native_team_source = native_paths._TEAM_SOURCE_NAMESPACE is not None
                    _warn(
                        f"Failed to import plugin '{plugin_name}':\n    "
                        + f"{e}\n\nHere's a stacktrace:",
                        stack = False,
                        color = not native_team_source,
                    )
                    if native_team_source:
                        # Reporting a failed import does not need any additional packages.
                        import traceback
                        traceback.print_exc()
                    else:
                        from meerschaum.utils.formatting import print_exception
                        print_exception(
                            suppress = [
                                'meerschaum/plugins/_imports.py',
                                importlib,
                                importlib._bootstrap,
                            ]
                        )

        if imported_plugins is None and warn:
            _warn("Failed to import plugins.", stacklevel=3)

        if prepended_sys_path and str(paths.PLUGINS_RESOURCES_PATH.parent) in sys.path:
            sys.path.remove(str(paths.PLUGINS_RESOURCES_PATH.parent))

    if isinstance(imported_plugins, list):
        return (imported_plugins[0] if len(imported_plugins) == 1 else tuple(imported_plugins))
    return imported_plugins


def from_plugin_import(plugin_import_name: str, *attrs: str) -> Any:
    """
    Emulate the `from module import x` behavior.

    Parameters
    ----------
    plugin_import_name: str
        The import name of the plugin's module.
        Separate submodules with '.' (e.g. 'compose.utils.pipes')

    attrs: str
        Names of the attributes to return.

    Returns
    -------
    Objects from a plugin's submodule.
    If multiple objects are provided, return a tuple.

    Examples
    --------
    >>> init = from_plugin_import('compose.utils', 'init')
    >>> with mrsm.Venv('compose'):
    ...     cf = init()
    >>> build_parent_pipe, get_defined_pipes = from_plugin_import(
    ...     'compose.utils.pipes',
    ...     'build_parent_pipe',
    ...     'get_defined_pipes',
    ... )
    >>> parent_pipe = build_parent_pipe(cf)
    >>> defined_pipes = get_defined_pipes(cf)
    """
    import importlib
    from meerschaum.utils.warnings import warn as _warn
    import meerschaum as mrsm
    if plugin_import_name.startswith('plugins.'):
        plugin_import_name = plugin_import_name[len('plugins.'):]
    plugin_import_parts = plugin_import_name.split('.')
    plugin_root_name = plugin_import_parts[0]
    if plugin_root_name in shadowed_plugins:
        raise ImportError(f"Native plugin '{plugin_root_name}' owns this name.")

    plugins_package_name = _get_plugins_package_name()
    submodule_import_name = '.'.join([plugins_package_name] + plugin_import_parts)
    if len(attrs) == 0:
        raise ValueError(f"Provide which attributes to return from '{submodule_import_name}'.")

    def _get_attrs(module) -> Any:
        attrs_to_return = []
        for attr in attrs:
            try:
                attrs_to_return.append(getattr(module, attr))
            except Exception:
                _warn(f"Failed to access '{attr}' from '{submodule_import_name}'.")
                attrs_to_return.append(None)
        return attrs_to_return[0] if len(attrs_to_return) == 1 else tuple(attrs_to_return)

    first_party_submodule = _import_first_party_plugin(plugin_import_name)
    if first_party_submodule is not None:
        attrs_to_return = [getattr(first_party_submodule, attr) for attr in attrs]
        return attrs_to_return[0] if len(attrs_to_return) == 1 else tuple(attrs_to_return)

    ### Skip building the plugin and activating its venv when the submodule is already imported.
    loaded_submodule = _get_loaded_module(submodule_import_name)
    if (
        loaded_submodule is not None
        and _get_loaded_module(f'{plugins_package_name}.{plugin_root_name}') is not None
    ):
        return _get_attrs(loaded_submodule)

    plugin = mrsm.Plugin(plugin_root_name)
    with mrsm.Venv(plugin):
        if plugin.module is None:
            raise ImportError(f"Unable to import plugin '{plugin}'.")

        try:
            with plugin_import_guard():
                submodule = importlib.import_module(submodule_import_name)
        except ImportError as e:
            _warn(
                f"Failed to import plugin '{submodule_import_name}':\n    "
                + f"{e}\n\nHere's a stacktrace:",
                stack=False,
            )
            from meerschaum.utils.formatting import print_exception
            print_exception(
                suppress=[
                    'meerschaum/plugins/_imports.py',
                    importlib,
                    importlib._bootstrap,
                ]
            )
            ### Return one `None` per attribute so tuple unpacking still works.
            return None if len(attrs) == 1 else (None,) * len(attrs)

        return _get_attrs(submodule)
