"""Load modules by path, import package children and reload packages."""

from __future__ import annotations

import importlib.util
import os
import pathlib
import sys

from meerschaum.utils.typing import Any, List, Optional, SuccessTuple, Union
from ._discovery import _import_to_install_name

_import_module = importlib.import_module
_reload_module_cache = {}


def lazy_import(
    name: str,
    local_name: str = None,
    **kw
) -> meerschaum.utils.packages.lazy_loader.LazyLoader:
    """
    Lazily import a package.
    """
    from meerschaum.utils.packages.lazy_loader import LazyLoader
    if local_name is None:
        local_name = name
    return LazyLoader(
        local_name,
        # LazyLoader publishes resolved names on the public package.
        vars(sys.modules[__package__]),
        name,
        **kw
    )


def manually_import_module(
    import_name: str,
    venv: Optional[str] = 'mrsm',
    check_update: bool = True,
    check_pypi: bool = False,
    install: bool = True,
    split: bool = True,
    warn: bool = True,
    color: bool = True,
    debug: bool = False,
    use_sys_modules: bool = True,
) -> Union['ModuleType', None]:
    """
    Manually import a module from a virtual environment (or the base environment).

    Parameters
    ----------
    import_name: str
        The name of the module.

    venv: Optional[str], default 'mrsm'
        The virtual environment to read from.

    check_update: bool, default True
        If `True`, examine whether the available version of the package meets the required version.

    check_pypi: bool, default False
        If `True`, check PyPI for updates before importing.

    install: bool, default True
        If `True`, install the package if it's not installed or needs an update.

    split: bool, default True
        If `True`, split `import_name` on periods to get the package name.

    warn: bool, default True
        If `True`, raise a warning if the package cannot be imported.

    color: bool, default True
        If `True`, use color output for debug and warning text.

    debug: bool, default False
        Verbosity toggle.

    use_sys_modules: bool, default True
        If `True`, return the module in `sys.modules` if it exists.
        Otherwise continue with manually importing.

    Returns
    -------
    The specified module or `None` if it can't be imported.

    """
    from meerschaum.utils import packages
    import sys
    _previously_imported = import_name in sys.modules
    if _previously_imported and use_sys_modules:
        return sys.modules[import_name]

    from meerschaum.utils.warnings import warn as warn_function
    import warnings
    root_name = import_name.split('.')[0] if split else import_name
    install_name = _import_to_install_name(root_name)

    root_path = packages.get_module_path(root_name, venv=venv)
    if root_path is None:
        return None

    mod_path = root_path
    if mod_path.is_dir():
        for _dir in import_name.split('.')[:-1]:
            mod_path = mod_path / _dir
            possible_end_module_filename = import_name.split('.')[-1] + '.py'
            try:
                mod_path = (
                    (mod_path / possible_end_module_filename)
                    if possible_end_module_filename in os.listdir(mod_path)
                    else (
                        mod_path / import_name.split('.')[-1] / '__init__.py'
                    )
                )
            except Exception:
                mod_path = None

    spec = (
        importlib.util.find_spec(import_name)
        if mod_path is None or not mod_path.exists()
        else importlib.util.spec_from_file_location(import_name, str(mod_path))
    )
    root_spec = (
        importlib.util.find_spec(root_name)
        if not root_path.exists()
        else importlib.util.spec_from_file_location(root_name, str(root_path))
    )

    ### Check for updates before importing.
    _version = (
        packages.determine_version(
            pathlib.Path(root_spec.origin),
            import_name=root_name, venv=venv, debug=debug
        ) if root_spec is not None and root_spec.origin is not None else None
    )

    if _version is not None:
        if check_update:
            if packages.need_update(
                None,
                import_name=root_name,
                version=_version,
                check_pypi=check_pypi,
                debug=debug,
            ):
                ### An installed package that is too old (or has a newer release) is never
                ### replaced behind the user's back: say how to upgrade it.
                if warn:
                    warn_function(
                        f"The installed '{root_name}' ({_version}) is older than what is "
                        f"required or available. Upgrade it with `mrsm upgrade packages "
                        f"{root_name}`.",
                        stack=False,
                        color=False,
                    )
                spec = (
                    importlib.util.find_spec(import_name)
                    if mod_path is None or not mod_path.exists()
                    else importlib.util.spec_from_file_location(import_name, str(mod_path))
                )

    if spec is None:
        try:
            mod = _import_module(import_name)
        except Exception:
            mod = None
        return mod

    with packages.Venv(venv, debug=debug):
        mod = importlib.util.module_from_spec(spec)
        old_sys_mod = sys.modules.get(import_name, None)
        sys.modules[import_name] = mod

        try:
            with warnings.catch_warnings():
                warnings.filterwarnings('ignore', 'The NumPy')
                spec.loader.exec_module(mod)
        except Exception:
            pass
        mod = _import_module(import_name)
        if old_sys_mod is not None:
            sys.modules[import_name] = old_sys_mod
        else:
            del sys.modules[import_name]

    return mod


def _prepared_execution_import(names, lazy, precheck, warn):
    """Import from native-prepared private sites without managing an environment.

    Api and Metadata processes already have their complete import path selected by the native
    launcher. Activating a named venv here can attempt recovery/installation even with
    install=False. Standard import machinery is the only lookup needed in these processes.
    The marker removes side effects; it never grants access or substitutes for confinement.
    """
    import importlib.util
    import sys
    import warnings
    if names == ('meerschaum',):
        # Match the ordinary helper's recursion guard while the SDK is initializing.
        return _import_module('meerschaum')
    modules = []
    for name in names:
        try:
            module = sys.modules.get(name)
            if module is not None and not getattr(getattr(module, '__spec__', None), '_initializing', False):
                modules.append(module)
                continue
            if lazy:
                # This is Python's current-path lookup, with no venv/package management.
                # Preserve lazy imports and return None for an unavailable dependency.
                if precheck and importlib.util.find_spec(name) is None:
                    raise ModuleNotFoundError(name=name)
                module = lazy_import(name, precheck=False, install=False, warn=warn)
            else:
                module = _import_module(name)
        except Exception:
            if warn:
                warnings.warn(
                    f"Module '{name}' is unavailable in the prepared private interpreter.",
                    ImportWarning, stacklevel=3,
                )
            module = None
        modules.append(module)
    return modules[0] if len(modules) == 1 else tuple(modules)


def get_modules_from_package(
    package: Any,
    names: bool = False,
    recursive: bool = False,
    lazy: bool = False,
    modules_venvs: bool = False,
    debug: bool = False
):
    """
    Find and import all modules in a package.

    Returns
    -------
    Either list of modules or tuple of lists.
    """
    from os.path import dirname, join, isfile, isdir, basename
    from meerschaum.utils.venv import activate_venv, deactivate_venv
    import glob

    pattern = '*' if recursive else '*.py'
    package_path = dirname(package.__file__ or package.__path__[0])
    module_names = glob.glob(join(package_path, pattern), recursive=recursive)
    _all = [
        basename(f)[:-3] if isfile(f) else basename(f)
        for f in module_names
            if ((isfile(f) and f.endswith('.py')) or isdir(f))
               and not f.endswith('__init__.py')
               and not f.endswith('__pycache__')
    ]
    ### 5.1: in an isolated team's sandboxed process the plugins package holds every team's
    ### links, but only the team's own plugins can be read.
    if package.__name__ == 'plugins':
        from meerschaum.plugins import sandboxed_plugins_names
        own = sandboxed_plugins_names()
        if own is not None:
            _all = [name for name in _all if name in own]

    if debug:
        from meerschaum.utils.debug import dprint
        dprint(str(_all))
    modules = []
    for module_name in [package.__name__ + "." + mod_name for mod_name in _all]:
        ### there's probably a better way than a try: catch but it'll do for now
        try:
            ### if specified, activate the module's virtual environment before importing.
            ### NOTE: this only considers the filename, so two modules from different packages
            ### may end up sharing virtual environments.
            if modules_venvs:
                activate_venv(module_name.split('.')[-1], debug=debug)
            m = (
                lazy_import(module_name, debug=debug) if lazy
                else _import_module(module_name)
            )
            modules.append(m)
        except Exception:
            import traceback
            traceback.print_exc()
        finally:
            if modules_venvs:
                deactivate_venv(module_name.split('.')[-1], debug=debug)
    if names:
        return _all, modules

    return modules


def import_children(
    package: Optional['ModuleType'] = None,
    package_name: Optional[str] = None,
    types : Optional[List[str]] = None,
    lazy: bool = True,
    recursive: bool = False,
    debug: bool = False
) -> List['ModuleType']:
    """
    Import all functions in a package to its `__init__`.

    Parameters
    ----------
    package: Optional[ModuleType], default None
        Package to import its functions into.
        If `None` (default), use parent.

    package_name: Optional[str], default None
        Name of package to import its functions into
        If None (default), use parent.

    types: Optional[List[str]], default None
        Types of members to return.
        Defaults are `['method', 'builtin', 'class', 'function', 'package', 'module']`

    Returns
    -------
    A list of modules.
    """
    import sys, inspect

    if types is None:
        types = ['method', 'builtin', 'function', 'class', 'module']

    ### if package_name and package are None, use parent
    if package is None and package_name is None:
        package_name = inspect.stack()[1][0].f_globals['__name__']

    ### populate package or package_name from other other
    if package is None:
        package = sys.modules[package_name]
    elif package_name is None:
        package_name = package.__name__

    ### Set attributes in sys module version of package.
    ### Kinda like setting a dictionary
    ###   functions[name] = func
    modules = get_modules_from_package(package, recursive=recursive, lazy=lazy, debug=debug)
    _all, members = [], []
    objects = []
    for module in modules:
        _objects = []
        for ob in inspect.getmembers(module):
            for t in types:
                ### ob is a tuple of (name, object)
                if getattr(inspect, 'is' + t)(ob[1]):
                    _objects.append(ob)

        if 'module' in types:
            _objects.append((module.__name__.split('.')[0], module))
        objects += _objects
    for ob in objects:
        setattr(sys.modules[package_name], ob[0], ob[1])
        _all.append(ob[0])
        members.append(ob[1])

    if debug:
        from meerschaum.utils.debug import dprint
        dprint(str(_all))
    ### set __all__ for import *
    setattr(sys.modules[package_name], '__all__', _all)
    return members


def reload_package(
    package: str,
    skip_submodules: Optional[List[str]] = None,
    lazy: bool = False,
    debug: bool = False,
    **kw: Any
):
    """
    Recursively load a package's subpackages, even if they were not previously loaded.
    """
    import sys
    if isinstance(package, str):
        package_name = package
    else:
        try:
            package_name = package.__name__
        except Exception as e:
            package_name = str(package)

    skip_submodules = skip_submodules or []
    if 'meerschaum.utils.packages' not in skip_submodules:
        skip_submodules.append('meerschaum.utils.packages')
    def safeimport():
        subs = [
            m for m in sys.modules
            if m.startswith(package_name + '.')
        ]
        subs_to_skip = []
        for skip_mod in skip_submodules:
            for mod in subs:
                if mod.startswith(skip_mod):
                    subs_to_skip.append(mod)
                    continue

        subs = [m for m in subs if m not in subs_to_skip]
        for module_name in subs:
            _reload_module_cache[module_name] = sys.modules.pop(module_name, None)
        if not subs_to_skip:
            _reload_module_cache[package_name] = sys.modules.pop(package_name, None)

        return _import_module(package_name)

    return safeimport()


def reload_meerschaum(debug: bool = False) -> SuccessTuple:
    """
    Reload the currently loaded Meercshaum modules, refreshing plugins.
    """
    reload_package(
        'meerschaum',
        skip_submodules = [
            'meerschaum.utils.pool',
        ]
    )

    from meerschaum.plugins import reload_plugins
    reload_plugins(debug=debug)
    return True, "Success"
