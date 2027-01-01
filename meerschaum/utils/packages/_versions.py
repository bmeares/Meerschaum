"""
Check whether installed packages meet their requirements and whether updates are available.
`determine_version()`, which reads an installed package's version, is in the package's `__init__`.
"""

from __future__ import annotations

import pathlib
import re

from meerschaum.utils.typing import Dict, Optional
from ._discovery import _import_to_install_name, get_install_no_version
from ._install import _auto_install_allowed
from ._package_locks import _locks
from ._packages import _MRSM_PACKAGE_ARCHIVES_PREFIX


def _get_package_metadata(import_name: str, venv: Optional[str]) -> Dict[str, str]:
    """
    Read installed distribution metadata with the standard library.
    This is useful for getting a version when no `__version__` is defined
    and multiple versions are installed.

    Parameters
    ----------
    import_name: str
        The package's import or installation name.

    venv: Optional[str]
        The virtual environment which contains the package.

    Returns
    -------
    A dictionary of distribution metadata with lowercase keys.
    """
    from meerschaum.utils import packages
    from importlib import metadata
    install_name = _import_to_install_name(import_name, with_version=False)
    if install_name.startswith(_MRSM_PACKAGE_ARCHIVES_PREFIX):
        return {}
    if venv is None:
        try:
            distributions = [metadata.distribution(install_name)]
        except metadata.PackageNotFoundError:
            return {}
    else:
        target = packages.venv_target_path(venv, allow_nonexistent=True)
        if not target.exists():
            return {}
        distributions = metadata.distributions(path=[str(target)])

    normalize = lambda name: re.sub(r'[-_.]+', '-', name).lower()
    for distribution in distributions:
        meta = distribution.metadata
        if normalize(meta.get('Name', '')) != normalize(install_name):
            continue
        return {k.lower(): v for k, v in meta.items() if v and 'UNKNOWN' not in v}
    return {}


def _version_satisfies(
    version: str,
    required_version: str,
    debug: bool = False,
) -> Optional[bool]:
    """
    Match an installed version against a PEP 440 requirement without installing anything.

    Uses the Rust comparison (`meerschaum._core.version_satisfies`), then `packaging` if it is
    importable. Returns `None` when neither can answer.
    """
    from meerschaum.utils import packages
    if debug:
        from meerschaum.utils.debug import dprint
    required_version = required_version.strip()
    if not required_version:
        return True

    try:
        from meerschaum import _core
        satisfied = _core.version_satisfies(version, required_version)
    except (ImportError, AttributeError):
        satisfied = None
    if satisfied is not None:
        return satisfied

    specifiers, packaging_version = packages.attempt_import(
        'packaging.specifiers',
        'packaging.version',
        install=False,
        warn=False,
        lazy=False,
        check_update=False,
    )
    if specifiers is not None and packaging_version is not None:
        try:
            return specifiers.SpecifierSet(required_version, prereleases=True).contains(
                packaging_version.Version(version)
            )
        except Exception as e:
            if debug:
                dprint(f"`packaging` could not match '{version}' to '{required_version}': {e}")

    if debug:
        dprint(
            f"No version parser is available to match '{version}' to '{required_version}'; "
            + "assuming the requirement is satisfied."
        )
    return None


def need_update(
    package: Optional['ModuleType'] = None,
    install_name: Optional[str] = None,
    import_name: Optional[str] = None,
    version: Optional[str] = None,
    check_pypi: bool = False,
    split: bool = True,
    color: bool = True,
    debug: bool = False,
    _run_determine_version: bool = True,
) -> bool:
    """
    Check if a Meerschaum dependency needs an update.
    Returns a bool for whether or not a package needs to be updated.

    Parameters
    ----------
    package: 'ModuleType'
        The module of the package to be updated.

    install_name: Optional[str], default None
        If provided, use this string to determine the required version.
        Otherwise use the install name defined in `meerschaum.utils.packages._packages`.

    import_name:
        If provided, override the package's `__name__` string.

    version: Optional[str], default None
        If specified, override the package's `__version__` string.

    check_pypi: bool, default False
        If `True`, check pypi.org for updates.
        Defaults to `False`.

    split: bool, default True
        If `True`, split the module's name on periods to detrive the root name.
        Defaults to `True`.

    color: bool, default True
        If `True`, format debug output.
        Defaults to `True`.

    debug: bool, default True
        Verbosity toggle.

    Returns
    -------
    A bool indicating whether the package requires an update.

    """
    from meerschaum.utils import packages
    if debug:
        from meerschaum.utils.debug import dprint
    from meerschaum.utils.warnings import warn as warn_function
    import re
    root_name = (
        package.__name__.split('.')[0] if split else package.__name__
    ) if import_name is None else (
        import_name.split('.')[0] if split else import_name
    )
    install_name = install_name or _import_to_install_name(root_name)
    auto_install_allowed = _auto_install_allowed()
    ### Asking PyPI for the latest release is an implicit network request.
    check_pypi = check_pypi and auto_install_allowed
    with _locks['_checked_for_updates']:
        if install_name in packages._checked_for_updates:
            return False
        packages._checked_for_updates.add(install_name)

    _install_no_version = get_install_no_version(install_name)
    required_version = (
        install_name
        .replace(_install_no_version, '')
    )
    if ']' in required_version:
        required_version = required_version.split(']')[1]

    ### No minimum version was specified, and we're not going to check PyPI.
    if not required_version and not check_pypi:
        return False

    ### NOTE: Sometimes (rarely), we depend on a development build of a package.
    if '.dev' in required_version:
        required_version = required_version.split('.dev')[0]
    if version and '.dev' in version:
        version = version.split('.dev')[0]

    try:
        if not version:
            if not _run_determine_version:
                version = packages.determine_version(
                    pathlib.Path(package.__file__),
                    import_name=root_name, warn=False, debug=debug
                )
        if version is None:
            return False
    except Exception as e:
        if debug:
            dprint(str(e), color=color)
            dprint("No version could be determined from the installed package.", color=color)
        return False
    raw_version = version
    split_version = version.split('.')
    last_part = split_version[-1]
    if len(split_version) == 2:
        version = '.'.join(split_version) + '.0'
    elif 'dev' in last_part or 'rc' in last_part:
        tag = 'dev' if 'dev' in last_part else 'rc'
        last_sep = '-'
        if not last_part.startswith(tag):
            last_part = f'-{tag}'.join(last_part.split(tag))
            last_sep = '.'
        version = '.'.join(split_version[:-1]) + last_sep + last_part
    elif len(split_version) > 3:
        version = '.'.join(split_version[:3])

    if check_pypi:
        ### Check PyPI for updates
        update_checker, packaging_version = packages.attempt_import(
            'update_checker', 'packaging.version', lazy=False, check_update=False, debug=debug
        )
        checker = update_checker.UpdateChecker()
        result = checker.check(_install_no_version, version)
    else:
        ### Skip PyPI and assume we can't be sure.
        result = None

    ### Compare PyPI's version with our own.
    if result is not None:
        ### We have a result from PyPI and a stated required version.
        if required_version:
            satisfied = _version_satisfies(result.available_version, required_version, debug=debug)
            return (not satisfied) if satisfied is not None else False

        ### If `check_pypi` and we don't have a required version, check if PyPI's version
        ### is newer than the installed version.
        else:
            return (
                packaging_version.parse(result.available_version) >
                packaging_version.parse(version)
            )

    ### We might be depending on a prerelease.
    ### Sanity check that the required version is not greater than the installed version.
    required_version = (
        required_version.replace(_MRSM_PACKAGE_ARCHIVES_PREFIX, '')
        .replace(' @ ', '').replace('wheels', '').replace('+mrsm', '').replace('/-', '')
        .replace('-py3-none-any.whl', '')
    )

    ### An unknown answer (neither side parses as PEP 440) must not trigger an install.
    satisfied = _version_satisfies(raw_version, required_version, debug=debug)
    return (not satisfied) if satisfied is not None else False
