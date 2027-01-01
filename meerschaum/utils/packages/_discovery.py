"""Resolve distribution names, locate modules and check virtual environments for packages."""

from __future__ import annotations

import importlib.util
import os
import pathlib

from meerschaum.utils.typing import Optional, Union
from ._packages import all_packages, get_install_names


def get_module_path(
    import_name: str,
    venv: Optional[str] = 'mrsm',
    debug: bool = False,
    _try_install_name_on_fail: bool = True,
) -> Union[pathlib.Path, None]:
    """
    Get a module's path without importing.
    """
    from meerschaum.utils import packages
    from meerschaum.utils.venv import inside_venv
    import site
    if debug:
        from meerschaum.utils.debug import dprint
    if not _try_install_name_on_fail:
        install_name = _import_to_install_name(import_name, with_version=False)
        install_name_lower = install_name.lower().replace('-', '_')
        import_name_lower = install_name_lower
    else:
        import_name_lower = import_name.lower().replace('-', '_')

    vtp = packages.venv_target_path(venv, allow_nonexistent=True, debug=debug)
    if not vtp.exists():
        if debug:
            dprint(
                (
                    "Venv '{venv}' does not exist, cannot import "
                    + f"'{import_name}'."
                ),
                color = False,
            )
        return None

    venv_target_candidate_paths = [vtp]
    if venv is None:
        site_user_packages_dirs = [
            pathlib.Path(site.getusersitepackages())
        ] if not inside_venv() else []
        site_packages_dirs = [pathlib.Path(path) for path in site.getsitepackages()]

        paths_to_add = [
            path
            for path in site_user_packages_dirs + site_packages_dirs
            if path not in venv_target_candidate_paths
        ]
        venv_target_candidate_paths += paths_to_add

    candidates = []
    for venv_target_candidate in venv_target_candidate_paths:
        try:
            file_names = os.listdir(venv_target_candidate)
        except FileNotFoundError:
            continue
        for file_name in file_names:
            file_name_lower = file_name.lower().replace('-', '_')
            if not file_name_lower.startswith(import_name_lower):
                continue
            if file_name.endswith('dist_info'):
                continue
            file_path = venv_target_candidate / file_name

            ### Most likely: Is a directory with __init__.py
            if file_name_lower == import_name_lower and file_path.is_dir():
                init_path = file_path / '__init__.py'
                if init_path.exists():
                    candidates.append(init_path)

            ### May be a standalone .py file.
            elif file_name_lower == import_name_lower + '.py':
                candidates.append(file_path)

            ### Compiled wheels (e.g. pyodbc)
            elif file_name_lower.startswith(import_name_lower + '.'):
                candidates.append(file_path)

    if len(candidates) == 1:
        return candidates[0]

    if not candidates:
        if _try_install_name_on_fail:
            return packages.get_module_path(
                import_name, venv=venv, debug=debug,
                _try_install_name_on_fail=False
            )
        return None

    specs_paths = []
    for candidate_path in candidates:
        spec = importlib.util.spec_from_file_location(import_name, str(candidate_path))
        if spec is not None:
            return candidate_path

    return None


def _import_to_install_name(import_name: str, with_version: bool = True) -> str:
    """
    Try to translate an import name to an installation name.
    """
    install_name = all_packages.get(import_name, import_name)
    if with_version:
        return install_name
    return get_install_no_version(install_name)


def _import_to_dir_name(import_name: str) -> str:
    """
    Translate an import name to the package name in the sites-packages directory.
    """
    import re
    return re.split(
        r'[<>=\[]', all_packages.get(import_name, import_name)
    )[0].replace('-', '_').lower()


def _install_to_import_name(install_name: str) -> str:
    """
    Translate an installation name to a package's import name.
    """
    _install_no_version = get_install_no_version(install_name)
    return get_install_names().get(_install_no_version, _install_no_version)


def get_install_no_version(install_name: str) -> str:
    """
    Strip the version information from the install name.
    """
    import re
    return re.split(r'[\[=<>,! \]]', install_name)[0]


def is_installed(
    import_name: str,
    venv: Optional[str] = 'mrsm',
    split: bool = True,
    allow_outside_venv: bool = True,
    debug: bool = False,
) -> bool:
    """
    Check whether a package is installed.

    Parameters
    ----------
    import_name: str
        The import name of the module.

    venv: Optional[str], default 'mrsm'
        The venv in which to search for the module.

    split: bool, default True
        If `True`, split on periods to determine the root module name.

    allow_outside_venv: bool, default True
        If `True`, search outside of the specified virtual environment
        if the package cannot be found.

    Returns
    -------
    A bool indicating whether a package may be imported.
    """
    from meerschaum.utils import packages
    if debug:
        from meerschaum.utils.debug import dprint
    root_name = import_name.split('.')[0] if split else import_name
    import importlib.util
    with packages.Venv(venv, debug=debug):
        try:
            spec_path = pathlib.Path(
                packages.get_module_path(root_name, venv=venv, debug=debug)
                or
                (
                    importlib.util.find_spec(root_name).origin
                    if venv is not None and allow_outside_venv
                    else None
                )
            )
        except (ModuleNotFoundError, ValueError, AttributeError, TypeError) as e:
            spec_path = None

        ### Whether the package is present, not whether it meets Meerschaum's minimum version:
        ### a too-old package is reported (`import_pandas()`, `attempt_import(check_update=True)`),
        ### never replaced by an implicit install.
        found = spec_path is not None

    return found


def venv_contains_package(
    import_name: str,
    venv: Optional[str] = 'mrsm',
    split: bool = True,
    debug: bool = False,
) -> bool:
    """
    Search the contents of a virtual environment for a package.
    """
    from meerschaum.utils import packages
    import site
    import pathlib
    root_name = import_name.split('.')[0] if split else import_name
    return packages.get_module_path(root_name, venv=venv, debug=debug) is not None


def package_venv(package: 'ModuleType') -> Union[str, None]:
    """
    Inspect a package and return the virtual environment in which it presides.
    """
    import os
    import meerschaum.config.paths as paths
    if str(paths.VIRTENV_RESOURCES_PATH) not in package.__file__:
        return None
    return package.__file__.split(str(paths.VIRTENV_RESOURCES_PATH))[1].split(os.path.sep)[1]
