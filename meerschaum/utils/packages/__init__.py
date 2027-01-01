#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""Run imports and installations and own the version cache and import warning flags."""

from __future__ import annotations

import os
import pathlib

from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple, Union
from meerschaum.utils.packages._packages import (
    packages,
    all_packages,
    get_install_names,
)
from meerschaum.utils.venv import (
    activate_venv,
    deactivate_venv,
    venv_executable,
    venv_exec,
    venv_exists,
    venv_target_path,
    inside_venv,
    Venv,
    init_venv,
)
from . import _install
from ._discovery import (
    get_module_path, _import_to_install_name, _import_to_dir_name, _install_to_import_name,
    get_install_no_version, is_installed, venv_contains_package, package_venv,
)
from ._versions import _get_package_metadata, _version_satisfies, need_update
from ._package_locks import _locks
from ._install import (
    _select_installer, _install_options,
    _auto_install_allowed, _get_uv_bin, _get_pip_install_target_path, get_pip_install_lock_path,
    _pip_install_lock, _locked_pip_install, get_pip_install_plan, get_prerelease_dependencies,
    completely_uninstall_package, pip_uninstall, _get_pip_os_env, use_uv, is_uv_enabled,
)
from ._ledger import _update_request_ledger, _record_import_request
from ._modules import (
    _import_module, lazy_import, manually_import_module, _prepared_execution_import,
    get_modules_from_package, import_children, reload_package, reload_meerschaum,
)
from ._optional import pandas_name, import_rich, import_dcc, import_html

# Keep the SDK import path for introspection, pickling and the generated API reference.
for _function in (
    lazy_import, get_module_path, get_install_no_version, is_installed, venv_contains_package,
    package_venv, need_update, get_pip_install_lock_path, get_pip_install_plan,
    get_prerelease_dependencies, completely_uninstall_package, pip_uninstall, use_uv,
    is_uv_enabled, manually_import_module, get_modules_from_package, import_children,
    reload_package, reload_meerschaum, pandas_name, import_rich, import_dcc, import_html,
):
    _function.__module__ = __name__
del _function

# Package, bridge and private execution tests replace these bindings to intercept installs,
# simulate missing dependencies or reset update checks. The implementation modules read
# them here at call time: Venv, venv_target_path, init_venv, get_module_path, need_update,
# determine_version, _checked_for_updates, attempt_import, is_uv_enabled, _get_uv_bin,
# venv_contains_package, pip_install, get_pip_install_lock_path and _pip_install_lock.
# Calls to is_installed and run_python_package already use the patched names in this file.
_import_hook_venv = None
_checked_for_updates = set()
_is_installed_first_check: Dict[Tuple[str, Optional[str], bool, bool], bool] = {}
emitted_auto_install_warning = False
import_versions = {}


#: Environment variable that turns off every implicit package installation (V4-002).
NO_AUTO_INSTALL_ENV_VAR = _install.NO_AUTO_INSTALL_ENV_VAR


#: Packages that only style output (`rich`, ...): `attempt_import()` never installs them. The base
#: wheel has no dependencies, and the formatting helpers fall back to plain text without them.
_NEVER_AUTO_INSTALLED = frozenset({
    'rich', 'pygments', 'typing_extensions', 'colorama', 'more_termcolor',
})


def determine_version(
    path: pathlib.Path,
    import_name: Optional[str] = None,
    venv: Optional[str] = 'mrsm',
    search_for_metadata: bool = True,
    split: bool = True,
    warn: bool = False,
    debug: bool = False,
) -> Union[str, None]:
    """
    Determine a module's `__version__` string from its filepath.

    First it searches for pip metadata, then it attempts to import the module in a subprocess.

    Parameters
    ----------
    path: pathlib.Path
        The file path of the module.

    import_name: Optional[str], default None
        The name of the module. If omitted, it will be determined from the file path.
        Defaults to `None`.

    venv: Optional[str], default 'mrsm'
        The virtual environment of the Python interpreter to use if importing is necessary.

    search_for_metadata: bool, default True
        If `True`, search the pip site_packages directory (assumed to be the parent)
        for the corresponding dist-info directory.

    warn: bool, default True
        If `True`, raise a warning if the module fails to import in the subprocess.

    split: bool, default True
        If `True`, split the determined import name by periods to get the room name.

    Returns
    -------
    The package's version string if available or `None`.
    If multiple versions are found, it will trigger an import in a subprocess.

    """
    with _locks['import_versions']:
        if venv not in import_versions:
            import_versions[venv] = {}
    import os
    old_cwd = os.getcwd()
    from meerschaum.utils.warnings import warn as warn_function
    if import_name is None:
        import_name = path.parent.stem if path.stem == '__init__' else path.stem
        import_name = import_name.split('.')[0] if split else import_name
    if import_name in import_versions[venv]:
        return import_versions[venv][import_name]
    _version = None
    module_parent_dir = (
        path.parent.parent if path.stem == '__init__' else path.parent
    ) if path is not None else venv_target_path(venv, allow_nonexistent=True, debug=debug)

    if not module_parent_dir.exists():
        return None

    installed_dir_name = _import_to_dir_name(import_name)
    clean_installed_dir_name = installed_dir_name.lower().replace('-', '_')

    ### First, check if a dist-info directory exists.
    _found_versions = []
    if search_for_metadata:
        try:
            filenames = os.listdir(module_parent_dir)
        except FileNotFoundError:
            filenames = []
        for filename in filenames:
            if not filename.endswith('.dist-info'):
                continue
            filename_lower = filename.lower()
            if not filename_lower.startswith(clean_installed_dir_name + '-'):
                continue
            _v = filename.replace('.dist-info', '').split("-")[-1]
            _found_versions.append(_v)

    if len(_found_versions) == 1:
        _version = _found_versions[0]
        with _locks['import_versions']:
            import_versions[venv][import_name] = _version
        return _found_versions[0]

    if not _found_versions:
        try:
            import importlib.metadata as importlib_metadata
        except ImportError:
            importlib_metadata = attempt_import(
                'importlib_metadata',
                debug=debug, check_update=False, precheck=False,
                color=False, check_is_installed=False, lazy=False,
            )
        try:
            os.chdir(module_parent_dir)
            _version = importlib_metadata.metadata(import_name)['Version']
        except Exception:
            _version = None
        finally:
            os.chdir(old_cwd)

        if _version is not None:
            with _locks['import_versions']:
                import_versions[venv][import_name] = _version
            return _version

    if debug:
        print(f'Found multiple versions for {import_name}: {_found_versions}')

    module_parent_dir_str = module_parent_dir.as_posix()

    ### Not a pip package, so let's try importing the module directly (in a subprocess).
    _no_version_str = 'no-version'
    code = (
        f"import sys, importlib; sys.path.insert(0, '{module_parent_dir_str}');\n"
        + f"module = importlib.import_module('{import_name}');\n"
        + "try:\n"
        + "  print(module.__version__ , end='')\n"
        + "except:\n"
        + f"  print('{_no_version_str}', end='')"
    )
    from meerschaum.config.environment import get_child_env
    exit_code, stdout_bytes, stderr_bytes = venv_exec(
        code, venv=venv, with_extras=True, env=get_child_env(), debug=debug
    )
    stdout, stderr = stdout_bytes.decode('utf-8'), stderr_bytes.decode('utf-8')
    _version = stdout.split('\n')[-1] if exit_code == 0 else None
    _version = _version if _version != _no_version_str else None

    if _version is None:
        _version = _get_package_metadata(import_name, venv).get('version', None)
    if _version is None and warn:
        warn_function(
            f"Failed to determine a version for '{import_name}':\n{stderr}",
            stack = False
        )

    ### If `__version__` doesn't exist, return `None`.
    import_versions[venv][import_name] = _version
    return _version


def get_pip(
    venv: Optional[str] = 'mrsm',
    color: bool = True,
    debug: bool = False,
) -> bool:
    """
    Download and run the get-pip.py script.

    Parameters
    ----------
    venv: Optional[str], default 'mrsm'
        The virtual environment into which to install `pip`.

    color: bool, default True
        If `True`, force color output.

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    A bool indicating success.

    """
    import sys
    import subprocess
    import meerschaum.config.paths as paths
    from meerschaum.utils.misc import wget
    from meerschaum._internal.static import STATIC_CONFIG
    url = STATIC_CONFIG['system']['urls']['get-pip.py']
    dest = paths.CACHE_RESOURCES_PATH / 'get-pip.py'
    try:
        wget(url, dest, color=False, debug=debug)
    except Exception:
        print(f"Failed to fetch pip from '{url}'. Please install pip and restart Meerschaum.")
        sys.exit(1)
    if venv is not None:
        init_venv(venv=venv, debug=debug)
    cmd_list = [venv_executable(venv=venv), dest.as_posix()]
    return subprocess.call(cmd_list, env=_get_pip_os_env(color=color)) == 0


@_locked_pip_install
def pip_install(
    *install_names: str,
    args: Optional[List[str]] = None,
    requirements_file_path: Union[pathlib.Path, str, None] = None,
    venv: Optional[str] = 'mrsm',
    split: bool = False,
    check_update: bool = True,
    check_pypi: bool = True,
    check_wheel: bool = True,
    _uninstall: bool = False,
    _from_completely_uninstall: bool = False,
    _install_uv_pip: bool = True,
    _use_uv_pip: bool = True,
    _implicit: bool = False,
    color: bool = True,
    silent: bool = False,
    dry_run: bool = False,
    debug: bool = False,
) -> bool:
    """
    Install packages from PyPI with `pip`.

    When `MRSM_NO_AUTO_INSTALL` is set, calling this function directly still installs the
    requested packages, but never bootstraps `uv`, `pip`, `wheel` or `setuptools` on its own
    and never checks PyPI for a newer `pip`. Calls made on behalf of an import or a dependency
    precheck (`_implicit=True`) install nothing and return `False`.

    Parameters
    ----------
    *install_names: str
        The installation names of packages to be installed.
        This includes version restrictions.
        Use `_import_to_install_name()` to get the predefined `install_name` for a package
        from its import name.

    args: Optional[List[str]], default None
        A list of command line arguments to pass to `pip`.
        If not provided, default to `['--upgrade']` if `_uninstall` is `False`, else `[]`.

    requirements_file_path: Optional[pathlib.Path, str], default None
        If provided, append `['-r', '/path/to/requirements.txt']` to `args`.

    venv: str, default 'mrsm'
        The virtual environment to install into.

    split: bool, default False
        If `True`, split on periods and only install the root package name.

    check_update: bool, default True
        If `True`, check if the package requires an update.

    check_pypi: bool, default True
        If `True` and `check_update` is `True`, check PyPI for the latest version.

    check_wheel: bool, default True
        If `True`, check if `wheel` is available.

    _uninstall: bool, default False
        If `True`, uninstall packages instead.

    color: bool, default True
        If `True`, include color in debug text.

    silent: bool, default False
        If `True`, skip printing messages.

    dry_run: bool, default False
        If `True`, print the read-only installation plan without changing the environment.

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    A bool indicating success.

    """
    import meerschaum.config.paths as paths
    from meerschaum._internal.static import STATIC_CONFIG
    from meerschaum.utils.warnings import warn
    auto_install_allowed = _auto_install_allowed()
    if dry_run:
        import json
        plan = get_pip_install_plan(
            *install_names,
            args=args,
            requirements_file_path=requirements_file_path,
            venv=venv,
            _uninstall=_uninstall,
            _install_uv_pip=_install_uv_pip,
            _use_uv_pip=_use_uv_pip,
            debug=debug,
        )
        if not silent:
            print(json.dumps(plan, indent=2))
        return True

    if args is None:
        args = ['--upgrade'] if not _uninstall else []
    ANSI = True if color else False
    daemon_env_var = STATIC_CONFIG['environment']['daemon_id']
    inside_daemon = daemon_env_var in os.environ
    if inside_daemon:
        silent = True

    _args = list(args)
    pip_venv = None
    have_pip, use_uv_pip, have_wheel = _select_installer(
        auto_install_allowed, _install_uv_pip, _use_uv_pip, venv, check_wheel, silent, debug,
    )

    import sys
    if not have_pip and not use_uv_pip:
        have_mrsm_pip = venv_contains_package('pip', venv='mrsm')
        if not have_mrsm_pip and not auto_install_allowed:
            if not silent:
                warn(
                    "Neither `uv` nor `pip` is available to install packages, "
                    + f"and {NO_AUTO_INSTALL_ENV_VAR} forbids downloading them.",
                    stack=False,
                    color=False,
                )
            return False
        if not have_mrsm_pip and not get_pip(venv=venv, color=color, debug=debug):
            import sys
            minor = sys.version_info.minor
            print(
                "\nFailed to import `pip` and `ensurepip`.\n"
                + "If you are running Ubuntu/Debian, "
                + f"you might need to install `python3.{minor}-distutils`:\n\n"
                + f"    sudo apt install python3.{minor}-pip python3.{minor}-venv\n\n"
                + "Please install pip and restart Meerschaum.\n\n"
                + "You can find instructions on installing `pip` here:\n"
                + "https://pip.pypa.io/en/stable/installing/"
            )
            sys.exit(1)

        pip = attempt_import('pip', lazy=False)
        pip_venv = 'mrsm'

    with Venv(venv, debug=debug):
        if venv is not None:
            if (
                '--ignore-installed' not in args
                and '-I' not in _args
                and not _uninstall
                and not use_uv_pip
            ):
                _args += ['--ignore-installed']
            if '--cache-dir' not in args and not _uninstall:
                cache_dir_path = paths.VIRTENV_RESOURCES_PATH / venv / 'cache'
                _args += ['--cache-dir', str(cache_dir_path)]

        if 'pip' not in ' '.join(_args) and not use_uv_pip:
            if check_update and not _uninstall and auto_install_allowed:
                pip = attempt_import('pip', venv=venv, install=False, debug=debug, lazy=False)
                if need_update(pip, check_pypi=check_pypi, debug=debug):
                    _args.append(all_packages['pip'])

        _args = (['install'] if not _uninstall else ['uninstall']) + _args

        if check_wheel and not _uninstall and not use_uv_pip and auto_install_allowed:
            if not have_wheel:
                setup_packages_to_install = (
                    ['setuptools', 'wheel', 'PyYAML']
                    + (['uv'] if is_uv_enabled() else [])
                )
                if not pip_install(
                    *setup_packages_to_install,
                    venv=venv,
                    check_update=False,
                    check_pypi=False,
                    check_wheel=False,
                    debug=debug,
                    _install_uv_pip=False,
                ) and not silent:
                    from meerschaum.utils.misc import items_str
                    warn(
                        (
                            f"Failed to install {items_str(setup_packages_to_install)} for virtual "
                            + f"environment '{venv}'."
                        ),
                        color=False,
                    )

        _args, _packages = _install_options(
            _args, install_names, requirements_file_path, venv, ANSI, _uninstall, use_uv_pip, debug,
        )
        msg = "Installing packages:" if not _uninstall else "Uninstalling packages:"
        for p in _packages:
            msg += f'\n  - {p}'
        if not silent:
            print(msg)

        if _uninstall and not _from_completely_uninstall and not use_uv_pip:
            for install_name in _packages:
                _install_no_version = get_install_no_version(install_name)
                if _install_no_version in ('pip', 'wheel', 'uv'):
                    continue
                if not completely_uninstall_package(
                    _install_no_version,
                    venv=venv,
                    debug=debug,
                ) and not silent:
                    warn(
                        f"Failed to clean up package '{_install_no_version}'.",
                    )

        ### NOTE: Only append the `--prerelease=allow` flag if we explicitly depend on a prerelease.
        if use_uv_pip:
            _args.insert(0, 'pip')
            if not _uninstall and get_prerelease_dependencies(_packages):
                _args.append('--prerelease=allow')

        rc = run_python_package(
            ('pip' if not use_uv_pip else 'uv'),
            _args + _packages,
            venv=pip_venv,
            env=_get_pip_os_env(color=color),
            debug=debug,
        )
        if debug:
            print(f"{rc=}")
        success = rc == 0

    if success:
        with _locks['_is_installed_first_check']:
            _is_installed_first_check.clear()
        _update_request_ledger(_packages, venv, _uninstall)

    msg = (
        "Successfully " + ('un' if _uninstall else '') + "installed packages." if success
        else "Failed to " + ('un' if _uninstall else '') + "install packages."
    )
    if not silent:
        print(msg)
    if debug and not silent:
        print('pip ' + ('un' if _uninstall else '') + 'install returned:', success)
    return success


def run_python_package(
    package_name: str,
    args: Optional[List[str]] = None,
    venv: Optional[str] = 'mrsm',
    cwd: Optional[str] = None,
    env: Optional[Dict[str, str]] = None,
    foreground: bool = False,
    as_proc: bool = False,
    capture_output: bool = False,
    debug: bool = False,
    **kw: Any,
) -> Union[int, subprocess.Popen, None]:
    """
    Runs an installed python package.
    E.g. Translates to `/usr/bin/python -m [package]`

    Parameters
    ----------
    package_name: str
        The Python module to be executed.

    args: Optional[List[str]], default None
        Additional command line arguments to be appended after `-m [package]`.

    venv: Optional[str], default 'mrsm'
        If specified, execute the Python interpreter from a virtual environment.

    cwd: Optional[str], default None
        If specified, change directories before starting the process.
        Defaults to `None`.

    env: Optional[Dict[str, str]], default None
        If specified, only use the provided dictionary for the environment variables.
        Defaults to `os.environ`.

    as_proc: bool, default False
        If `True`, return a `subprocess.Popen` object.

    capture_output: bool, default False
        If `as_proc` is `True`, capture stdout and stderr.

    foreground: bool, default False
        If `True`, start the subprocess as a foreground process.
        Defaults to `False`.

    kw: Any
        Additional keyword arguments to pass to `meerschaum.utils.process.run_process()`
        and by extension `subprocess.Popen()`.

    Returns
    -------
    Either a return code integer or a `subprocess.Popen` object
    (or `None` if a `KeyboardInterrupt` occurs and as_proc is `True`).
    """
    import sys
    import subprocess
    import traceback
    import meerschaum.config.paths as paths
    from meerschaum.utils.process import run_process
    from meerschaum.utils.warnings import warn
    if args is None:
        args = []
    old_cwd = os.getcwd()
    if cwd is not None:
        os.chdir(cwd)
    executable = venv_executable(venv=venv)
    venv_path = (paths.VIRTENV_RESOURCES_PATH / venv) if venv is not None else None
    from meerschaum.config.environment import get_child_env
    env_dict = get_child_env(env if isinstance(env, dict) else (os.environ or {}))
    if venv_path is not None:
        env_dict.update({'VIRTUAL_ENV': venv_path.as_posix()})
    uv_bin = _get_uv_bin() if package_name == 'uv' else None
    command = (
        [uv_bin] if uv_bin is not None else [executable, '-m', str(package_name)]
    ) + [str(a) for a in args]
    if debug:
        print(command, file=sys.stderr)
    try:
        to_return = run_process(
            command,
            foreground=foreground,
            as_proc=as_proc,
            capture_output=capture_output,
            env=env_dict,
            **kw
        )
    except Exception:
        msg = f"Failed to execute {command}, will try again:\n{traceback.format_exc()}"
        warn(msg, color=False)
        stdout, stderr = (
            (None, None)
            if not capture_output
            else (subprocess.PIPE, subprocess.PIPE)
        )
        proc = subprocess.Popen(
            command,
            stdout=stdout,
            stderr=stderr,
            stdin=sys.stdin,
            env=env_dict,
        )
        to_return = proc if as_proc else proc.wait()
    except KeyboardInterrupt:
        to_return = 1 if not as_proc else None
    os.chdir(old_cwd)
    return to_return



def attempt_import(
    *names: str,
    lazy: bool = True,
    warn: bool = True,
    install: bool = True,
    venv: Optional[str] = 'mrsm',
    precheck: bool = True,
    split: bool = True,
    check_update: bool = False,
    check_pypi: bool = False,
    check_is_installed: bool = True,
    allow_outside_venv: bool = True,
    color: bool = True,
    debug: bool = False
) -> Any:
    """
    Raise a warning if packages are not installed; otherwise import and return modules.
    If `lazy` is `True`, return lazy-imported modules.

    Returns tuple of modules if multiple names are provided, else returns one module.

    Parameters
    ----------
    names: List[str]
        The packages to be imported.

    lazy: bool, default True
        If `True`, lazily load packages.

    warn: bool, default True
        If `True`, raise a warning if a package cannot be imported.

    install: bool, default True
        If `True`, attempt to install a missing package into the designated virtual environment.
        If `check_update` is True, install updates if available.

    venv: Optional[str], default 'mrsm'
        The virtual environment in which to search for packages and to install packages into.

    precheck: bool, default True
        If `True`, attempt to find module before importing (necessary for checking if modules exist
        and retaining lazy imports), otherwise assume lazy is `False`.

    split: bool, default True
        If `True`, split packages' names on `'.'`.

    check_update: bool, default False
        If `True` and `install` is `True`, install updates if the required minimum version
        does not match.

    check_pypi: bool, default False
        If `True` and `check_update` is `True`, check PyPI when determining whether
        an update is required.

    check_is_installed: bool, default True
        If `True`, check if the package is contained in the virtual environment.

    allow_outside_venv: bool, default True
        If `True`, search outside of the specified virtual environment
        if the package cannot be found.
        Setting to `False` will reinstall the package into a virtual environment, even if it
        is installed outside.

    color: bool, default True
        If `False`, do not print ANSI colors.

    Returns
    -------
    The specified modules. If they're not available and `install` is `True`, it will first
    download them into a virtual environment and return the modules.

    Examples
    --------
    >>> pandas, sqlalchemy = attempt_import('pandas', 'sqlalchemy')
    >>> pandas = attempt_import('pandas')

    """

    import importlib.util

    if os.environ.get('MRSM_API_EXECUTION') == '1':
        return _prepared_execution_import(names, lazy=lazy, precheck=precheck, warn=warn)

    global emitted_auto_install_warning
    no_auto_install_env_var = NO_AUTO_INSTALL_ENV_VAR
    if not _auto_install_allowed():
        install = False

    ### Cosmetic packages are never installed on import: without them output is plain text.
    if any(name.split('.')[0] in _NEVER_AUTO_INSTALLED for name in names):
        install = False
        warn = False

    ### to prevent recursion, check if parent Meerschaum package is being imported
    if names == ('meerschaum',):
        return _import_module('meerschaum')

    if venv == 'mrsm' and _import_hook_venv is not None:
        if debug:
            print(f"Import hook for virtual environment '{_import_hook_venv}' is active.")
        venv = _import_hook_venv

    _warnings = _import_module('meerschaum.utils.warnings')
    warn_function = _warnings.warn

    def do_import(_name: str, **kw) -> Union['ModuleType', None]:
        ### A fully-imported module resolves from `sys.modules` regardless of the active venv,
        ### so skip activating the venv (which resolves and creates its directories).
        import sys
        loaded_module = sys.modules.get(_name, None)
        if (
            loaded_module is not None
            and not getattr(getattr(loaded_module, '__spec__', None), '_initializing', False)
        ):
            return loaded_module

        with Venv(venv=venv, debug=debug):
            ### determine the import method (lazy vs normal)
            from meerschaum.utils.misc import filter_keywords
            import_method = (
                _import_module if not lazy
                else lazy_import
            )
            try:
                mod = import_method(_name, **(filter_keywords(import_method, **kw)))
            except Exception as e:
                if warn:
                    import traceback
                    traceback.print_exception(type(e), e, e.__traceback__)
                    warn_function(
                        f"Failed to import module '{_name}'.\nException:\n{e}",
                        ImportWarning,
                        stacklevel = (5 if lazy else 4),
                        color = False,
                    )
                mod = None
        return mod

    modules = []
    for name in names:
        ### Check if package is a declared dependency.
        root_name = name.split('.')[0] if split else name
        install_name = _import_to_install_name(root_name)

        if install_name is None:
            install_name = root_name
            if warn and root_name != 'plugins':
                warn_function(
                    f"Package '{root_name}' is not declared in meerschaum.utils.packages.",
                    ImportWarning,
                    stacklevel = 3,
                    color = False
                )

        ### Determine if the package exists.
        if precheck is False:
            found_module = (
                do_import(
                    name, debug=debug, warn=False, venv=venv, color=color,
                    check_update=False, check_pypi=False, split=split,
                ) is not None
            )
        else:
            installed_cache_key = (name, venv, split, allow_outside_venv)
            if check_is_installed:
                with _locks['_is_installed_first_check']:
                    if not _is_installed_first_check.get(installed_cache_key, False):
                        package_is_installed = is_installed(
                            name,
                            venv = venv,
                            split = split,
                            allow_outside_venv = allow_outside_venv,
                            debug = debug,
                        )
                        if package_is_installed:
                            _is_installed_first_check[installed_cache_key] = True
                    else:
                        package_is_installed = True
            else:
                package_is_installed = venv_contains_package(
                    name,
                    venv=venv,
                    split=split,
                    debug=debug,
                )
            found_module = package_is_installed

        if not found_module:
            if install:
                with _locks['emitted_auto_install_warning']:
                    if warn and not emitted_auto_install_warning:
                        emitted_auto_install_warning = True
                        warn_function(
                            "Meerschaum is installing a missing runtime dependency. "
                            + f"Set {no_auto_install_env_var}=1 to disable automatic downloads.",
                            ImportWarning,
                            stacklevel=3,
                            color=False,
                        )
                if not pip_install(
                    install_name,
                    venv = venv,
                    split = False,
                    check_update = check_update,
                    color = color,
                    debug = debug,
                    _implicit = True,
                ):
                    if warn:
                        warn_function(
                            f"Failed to install '{install_name}'.",
                            ImportWarning,
                            stacklevel = 3,
                            color = False,
                        )
                else:
                    _record_import_request(install_name, venv)
            elif warn:
                ### Raise a warning if we can't find the package and install = False.
                warn_function(
                    (f"\n\nMissing package '{name}' from virtual environment '{venv}'; "
                     + "some features will not work correctly."
                     + (
                         f"\n\nUnset {no_auto_install_env_var} to allow package installation.\n"
                         if no_auto_install_env_var in os.environ
                         else "\n\nSet install=True when calling attempt_import.\n"
                     )),
                    ImportWarning,
                    stacklevel = 3,
                    color = False,
                )

        elif found_module:
            _record_import_request(install_name, venv, only_plugins=True)

        ### Do the import. Will be lazy if lazy=True.
        m = do_import(
            name, debug=debug, warn=warn, venv=venv, color=color,
            check_update=check_update, check_pypi=check_pypi, install=install, split=split,
        )
        modules.append(m)

    modules = tuple(modules)
    if len(modules) == 1:
        return modules[0]
    return modules


emitted_pandas_warning: bool = False


def import_pandas(
    debug: bool = False,
    lazy: bool = False,
    **kw
) -> 'ModuleType':
    """
    Quality-of-life function to attempt to import the configured version of `pandas`.
    """
    pandas_module_name = pandas_name()
    global emitted_pandas_warning

    if pandas_module_name != 'pandas':
        with _locks['emitted_pandas_warning']:
            if not emitted_pandas_warning:
                from meerschaum.utils.warnings import warn
                emitted_pandas_warning = True
                warn(
                    (
                        "You are using an alternative Pandas implementation "
                        + f"'{pandas_module_name}'"
                        + "\n   Features may not work as expected."
                    ),
                    stack=False,
                )

    pandas, pyarrow = attempt_import('pandas', 'pyarrow', debug=debug, lazy=False, **kw)
    pd = attempt_import(pandas_module_name, debug=debug, lazy=lazy, **kw)
    _warn_if_pandas_is_too_old(pandas)
    return pd


_emitted_old_pandas_warning = False


def _warn_if_pandas_is_too_old(pandas: Any) -> None:
    """Warn once per process that the installed pandas is older than the `pandas` extra's."""
    global _emitted_old_pandas_warning
    version = getattr(pandas, '__version__', None)
    if _emitted_old_pandas_warning or not version:
        return
    from meerschaum.utils.packages._packages import all_packages
    required = (all_packages.get('pandas', 'pandas>=3.0.0').split(']')[-1]).strip()
    if _version_satisfies(version, required) is not False:
        return
    _emitted_old_pandas_warning = True
    from meerschaum.utils.warnings import warn
    warn(
        f"The installed pandas {version} is older than the {required} Meerschaum requires: "
        "results (dtypes, datetime units) may differ. Upgrade it with "
        "`mrsm upgrade packages pandas`.",
        stack=False,
    )


def ensure_readline() -> 'ModuleType':
    """Make sure that the `readline` package is able to be imported."""
    import sys
    try:
        import readline
    except ImportError:
        readline = None

    if readline is None:
        import platform
        rl_name = "gnureadline" if platform.system() != 'Windows' else "pyreadline3"
        try:
            rl = attempt_import(
                rl_name,
                lazy=False,
                install=True,
                venv=None,
                warn=False,
            )
        except (ImportError, ModuleNotFoundError):
            if not pip_install(
                rl_name,
                args=['--upgrade', '--ignore-installed'],
                venv=None,
                _implicit=True,
            ):
                print(f"Unable to import {rl_name}!", file=sys.stderr)
                sys.exit(1)

    sys.modules['readline'] = readline
    return readline
