"""Plan pip and uv operations, lock installation targets and remove installed distributions."""

from __future__ import annotations

import os
import pathlib

from meerschaum.utils.typing import Any, Dict, List, Optional, Union
from meerschaum.utils.threading import RLock
from ._discovery import _import_to_install_name, _install_to_import_name, get_install_no_version
from ._package_locks import _locks, _install_thread_locks, _install_lock_depths
from ._packages import all_packages, _MRSM_PACKAGE_ARCHIVES_PREFIX

NO_AUTO_INSTALL_ENV_VAR = 'MRSM_NO_AUTO_INSTALL'


def _auto_install_allowed() -> bool:
    """
    Return whether Meerschaum may install packages on its own.

    This is the single guard behind `MRSM_NO_AUTO_INSTALL`. An install is *implicit* when it is
    reached from an import or a dependency precheck (`attempt_import()`, `is_installed()`,
    `need_update()`, bootstrapping `uv`, `pip`, `wheel`, ...) and *explicit* when the
    caller asked for it (`pip_install()` from user code, `mrsm install packages`,
    `install required`). Implicit installs call this; explicit ones are always allowed, but do not
    bootstrap installers of their own while the variable is set.
    """
    return os.environ.get(NO_AUTO_INSTALL_ENV_VAR, '').lower() not in ('1', 'true', 'yes')


def _get_uv_bin() -> Optional[str]:
    """Find uv without importing or installing any bootstrap dependencies."""
    import shutil
    from meerschaum._internal.team_scope import in_team_process
    if in_team_process():
        # The native Team launcher grants execution to uv on PATH.
        return shutil.which('uv')
    try:
        import uv
        return str(uv.find_uv_bin())
    except (ImportError, FileNotFoundError):
        return shutil.which('uv')


def _get_pip_install_target_path(venv: Optional[str] = 'mrsm') -> pathlib.Path:
    """Resolve an installation target without creating it."""
    from meerschaum.utils import packages
    if venv is not None:
        return packages.venv_target_path(venv, allow_nonexistent=True)

    import sys
    return pathlib.Path(sys.prefix)


def get_pip_install_lock_path(venv: Optional[str] = 'mrsm') -> pathlib.Path:
    """Return the cross-process package installation lock path for an environment."""
    import hashlib
    import tempfile
    target_path = _get_pip_install_target_path(venv).resolve()
    target_key = os.path.normcase(str(target_path))
    target_hash = hashlib.sha256(target_key.encode('utf-8')).hexdigest()[:16]
    return (
        pathlib.Path(tempfile.gettempdir())
        / 'meerschaum-package-installs'
        / (target_hash + '.lock')
    )


def _pip_install_lock(venv: Optional[str] = 'mrsm'):
    """Serialize package mutations across threads and processes for an environment."""
    from meerschaum.utils import packages
    from contextlib import contextmanager

    @contextmanager
    def _locked():
        from threading import get_ident
        from meerschaum.utils.locks import InterProcessLock

        lock_path = packages.get_pip_install_lock_path(venv)
        lock_key = str(lock_path)
        with _locks['_install_thread_locks']:
            thread_lock = _install_thread_locks.setdefault(lock_key, RLock())

        with thread_lock:
            depth_key = (get_ident(), lock_key)
            depth = _install_lock_depths.get(depth_key, 0)
            _install_lock_depths[depth_key] = depth + 1
            try:
                if depth:
                    yield
                    return
                lock_path.parent.mkdir(parents=True, exist_ok=True)
                with InterProcessLock(lock_path):
                    yield
            finally:
                if depth:
                    _install_lock_depths[depth_key] -= 1
                else:
                    _install_lock_depths.pop(depth_key, None)

    return _locked()


def _locked_pip_install(func):
    """Lock package mutations while preserving `pip_install()`'s public signature."""
    import functools

    @functools.wraps(func)
    def _wrapped(*args, **kw):
        from meerschaum.utils import packages
        if kw.get('dry_run', False):
            return func(*args, **kw)
        if kw.get('_implicit', False) and not _auto_install_allowed():
            return False
        with packages._pip_install_lock(kw.get('venv', 'mrsm')):
            return func(*args, **kw)

    return _wrapped


def get_pip_install_plan(
    *install_names: str,
    args: Optional[List[str]] = None,
    requirements_file_path: Union[pathlib.Path, str, None] = None,
    venv: Optional[str] = 'mrsm',
    _uninstall: bool = False,
    _install_uv_pip: bool = True,
    _use_uv_pip: bool = True,
    debug: bool = False,
) -> Dict[str, Any]:
    """Return a read-only summary of a package installation request."""
    from meerschaum.utils import packages
    try:
        import pip  # noqa: F401
        have_pip = True
    except ImportError:
        have_pip = False

    uv_bin = packages._get_uv_bin()

    use_uv_pip = bool(
        _use_uv_pip
        and uv_bin
        and packages.is_uv_enabled()
    )
    requested_packages = [
        (
            get_install_no_version(install_name)
            if _uninstall or install_name.startswith(_MRSM_PACKAGE_ARCHIVES_PREFIX)
            else install_name
        )
        for install_name in install_names
    ]
    auto_install_enabled = _auto_install_allowed()
    return {
        'operation': 'uninstall' if _uninstall else 'install',
        'environment': venv,
        'target': str(_get_pip_install_target_path(venv)),
        'packages': requested_packages,
        'requirements_file': (
            str(pathlib.Path(requirements_file_path).resolve())
            if requirements_file_path is not None
            else None
        ),
        'args': list(args if args is not None else ([] if _uninstall else ['--upgrade'])),
        'installer': 'uv' if use_uv_pip else 'pip',
        'installer_available': bool(use_uv_pip or have_pip),
        'pip_fallback': bool(use_uv_pip and have_pip),
        'auto_install_enabled': auto_install_enabled,
        'would_bootstrap_uv': bool(
            not use_uv_pip
            and not uv_bin
            and have_pip
            and _install_uv_pip
            and packages.is_uv_enabled()
        ),
        'lock_path': str(packages.get_pip_install_lock_path(venv)),
    }


def get_prerelease_dependencies(_packages: Optional[List[str]] = None):
    """
    Return a list of explicitly prerelease dependencies from a list of packages.
    """
    if _packages is None:
        _packages = list(all_packages.keys())
    prelrease_strings = ['dev', 'rc', 'a']
    prerelease_packages = []
    for install_name in _packages:
        _install_no_version = get_install_no_version(install_name)
        import_name = _install_to_import_name(install_name)
        install_with_version = _import_to_install_name(import_name)
        version_only = (
            install_with_version.lower().replace(_install_no_version.lower(), '')
            .split(']')[-1]
        )

        is_prerelease = False
        for prelrease_string in prelrease_strings:
            if prelrease_string in version_only:
                is_prerelease = True

        if is_prerelease:
            prerelease_packages.append(install_name)
    return prerelease_packages


def completely_uninstall_package(
    install_name: str,
    venv: str = 'mrsm',
    debug: bool = False,
) -> bool:
    """
    Continue calling `pip uninstall` until a package is completely
    removed from a virtual environment.
    This is useful for dealing with multiple installed versions of a package.
    """
    from meerschaum.utils import packages
    attempts = 0
    _install_no_version = get_install_no_version(install_name)
    clean_install_no_version = _install_no_version.lower().replace('-', '_')
    installed_versions = []
    vtp = packages.venv_target_path(venv, allow_nonexistent=True, debug=debug)
    if not vtp.exists():
        return True

    for file_name in os.listdir(vtp):
        if not file_name.endswith('.dist-info'):
            continue
        clean_dist_info = file_name.replace('-', '_').lower()
        if not clean_dist_info.startswith(clean_install_no_version):
            continue
        installed_versions.append(file_name)

    max_attempts = len(installed_versions)
    while attempts < max_attempts:
        if not packages.venv_contains_package(
            _install_to_import_name(_install_no_version),
            venv=venv, debug=debug,
        ):
            return True
        if not pip_uninstall(
            _install_no_version,
            venv = venv,
            silent = (not debug),
            _from_completely_uninstall = True,
            debug = debug,
        ):
            return False
        attempts += 1
    return False


def pip_uninstall(
    *args, **kw
) -> bool:
    """
    Uninstall Python packages.
    This function is a wrapper around `pip_install()` but with `_uninstall` enforced as `True`.
    """
    from meerschaum.utils import packages
    return packages.pip_install(
        *args, _uninstall=True, **{k: v for k, v in kw.items() if k != '_uninstall'}
    )


def _get_pip_os_env(color: bool = True):
    """
    Return the environment variables context in which `pip` should be run.
    See PEP 668 for why we are overriding the environment.
    """
    import os, sys, platform
    from meerschaum.config.environment import get_child_env
    python_bin_path = pathlib.Path(sys.executable)
    pip_os_env = get_child_env()
    path_str = pip_os_env.get('PATH', '') or ''
    path_sep = ':' if platform.system() != 'Windows' else ';'
    pip_os_env.update({
        'PIP_BREAK_SYSTEM_PACKAGES': 'true',
        'UV_BREAK_SYSTEM_PACKAGES': 'true',
        # Venv targets contain packages imported by this Python process. Resolve wheels
        # for its ABI even when uv discovers a project venv or inherits UV_PYTHON.
        'UV_PYTHON': sys.executable,
        ('FORCE_COLOR' if color else 'NO_COLOR'): '1',
    })
    if str(python_bin_path) not in path_str:
        pip_os_env['PATH'] = str(python_bin_path.parent) + path_sep + path_str

    return pip_os_env


def use_uv() -> bool:
    """
    Return whether `uv` is available and enabled.
    """
    from meerschaum.utils import packages
    from meerschaum.utils.misc import is_android
    if is_android():
        return False

    if not packages.is_uv_enabled():
        return False

    return packages._get_uv_bin() is not None


def is_uv_enabled() -> bool:
    """
    Return whether the user has disabled `uv`.
    """
    from meerschaum.utils.misc import is_android
    if is_android():
        return False

    from meerschaum.config import get_config
    enabled = get_config('system', 'experimental', 'uv_pip')
    return enabled


def _select_installer(
    auto_install_allowed, _install_uv_pip, _use_uv_pip, venv, check_wheel, silent, debug,
):
    """Bootstrap uv when allowed and check whether pip and wheel are available."""
    from meerschaum.utils import packages
    from meerschaum.utils.warnings import warn
    try:
        import pip
        have_pip = True
    except ImportError:
        have_pip = False
    uv_bin = packages._get_uv_bin()
    have_uv_pip = uv_bin is not None

    if (
        auto_install_allowed
        and have_pip
        and not have_uv_pip
        and _install_uv_pip
        and packages.is_uv_enabled()
    ):
        if not packages.pip_install(
            'uv',
            venv=None,
            debug=debug,
            _install_uv_pip=False,
            check_update=False,
            check_pypi=False,
            check_wheel=False,
        ) and not silent:
            warn(
                f"Failed to install `uv` for virtual environment '{venv}'.",
                color=False,
            )
        # The bootstrap may have made uv available in this interpreter or on PATH.
        uv_bin = packages._get_uv_bin()

    use_uv_pip = (
        _use_uv_pip
        and uv_bin is not None
        and packages.is_uv_enabled()
    )
    # uv does not need wheel, setuptools, or pip in either interpreter. Checking their
    # versions first recursively bootstraps the very installer we are trying to select.
    have_wheel = (
        packages.venv_contains_package('wheel', venv=venv, debug=debug)
        if check_wheel and not use_uv_pip else False
    )
    return have_pip, use_uv_pip, have_wheel


def _install_options(
    _args, install_names, requirements_file_path, venv, ANSI, _uninstall, use_uv_pip, debug,
):
    """Build installer flags, resolve the target directory and normalize package specs."""
    from meerschaum.utils import packages
    from meerschaum.utils.venv import inside_venv
    if requirements_file_path is not None:
        _args.append('-r')
        _args.append(pathlib.Path(requirements_file_path).resolve().as_posix())

    if not ANSI and '--no-color' not in _args:
        _args.append('--no-color')

    if '--no-input' not in _args and not use_uv_pip:
        _args.append('--no-input')

    if _uninstall and '-y' not in _args and not use_uv_pip:
        _args.append('-y')

    ### `uv pip uninstall` has no `-y` (it never prompts) and rejects it.
    if _uninstall and use_uv_pip:
        _args = [arg for arg in _args if arg not in ('-y', '--yes')]

    if '--no-warn-conflicts' not in _args and not _uninstall and not use_uv_pip:
        _args.append('--no-warn-conflicts')

    if '--disable-pip-version-check' not in _args and not use_uv_pip:
        _args.append('--disable-pip-version-check')

    if '--target' not in _args and '-t' not in _args and not (not use_uv_pip and _uninstall):
        if venv is not None:
            vtp = packages.venv_target_path(venv, allow_nonexistent=True, debug=debug)
            if not vtp.exists():
                if not packages.init_venv(venv, force=True):
                    vtp.mkdir(parents=True, exist_ok=True)
            _args += ['--target', packages.venv_target_path(venv, debug=debug).as_posix()]
    elif (
        '--target' not in _args
            and '-t' not in _args
            and not inside_venv()
            and not _uninstall
            and not use_uv_pip
    ):
        _args.append('--user')

    if venv is None and '--break-system-packages' not in _args:
        _args.append('--break-system-packages')

    if debug:
        if '-v' not in _args or '-vv' not in _args or '-vvv' not in _args:
            if use_uv_pip:
                _args.append('--verbose')
    else:
        if '-q' not in _args or '-qq' not in _args or '-qqq' not in _args:
            pass

    _packages = [
        (
            get_install_no_version(install_name)
            if _uninstall or install_name.startswith(_MRSM_PACKAGE_ARCHIVES_PREFIX)
            else install_name
        )
        for install_name in install_names
    ]
    return _args, _packages
