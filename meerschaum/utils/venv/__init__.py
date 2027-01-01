#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""Create, verify and locate virtual environments and own the process activation state."""

from __future__ import annotations

import sys
import pathlib

from meerschaum.utils.typing import Optional, Union, Dict, List, Tuple
from meerschaum.utils.threading import RLock
from meerschaum._internal.team_scope import in_prepared_team_scope
from meerschaum.utils.venv import _upgrade
from ._activation import LOCKS, activate_venv, ensure_default_venvs, deactivate_venv, is_venv_active
from ._execution import CREATE_NEW_PROCESS_GROUP, venv_executable, venv_exec

__all__ = sorted([
    'activate_venv', 'deactivate_venv', 'init_venv',
    'inside_venv', 'is_venv_active', 'venv_exec',
    'venv_executable', 'venv_exists', 'venv_target_path',
    'Venv', 'get_venvs', 'verify_venv', 'get_module_venv', 'ensure_default_venvs',
])
__pdoc__ = {'Venv': True}

# The read-only base and lifecycle tests replace these bindings on this module.
# Activation reads active_venvs, active_venvs_order, threads_active_venvs, inside_venv,
# init_venv, venv_exists and venv_target_path here at call time.
active_venvs = set()
active_venvs_counts: Dict[str, int] = {}
active_venvs_order: List[Optional[str]] = []
threads_active_venvs: Dict[int, 'set[str]'] = {}


def _venvs_cache_path() -> pathlib.Path:
    """
    Where the locks of virtual environments are kept: `<root>/.cache/venvs`, shared by every
    process of the root. An isolated team's sandboxed process (5.1) keeps the locks of its own
    environments in its cache directory (`XDG_CACHE_HOME`): it never takes, holds or writes a
    lock the server's processes take.
    """
    import os
    import meerschaum.config.paths as paths
    if in_prepared_team_scope() and os.environ.get('XDG_CACHE_HOME'):
        path = pathlib.Path(os.environ['XDG_CACHE_HOME']) / 'mrsm_venvs'
        path.mkdir(parents=True, exist_ok=True)
        return path
    return paths.VENVS_CACHE_RESOURCES_PATH


verified_venvs = set()
_venv_mutation_locks = {}
_venv_mutation_locks_guard = RLock()


def _locked_venv_mutation(func):
    """Serialize creation and verification, including recursive repair, for each environment."""
    from functools import wraps
    from inspect import signature
    call_signature = signature(func)

    @wraps(func)
    def locked(*args, **kwargs):
        import meerschaum.config.paths as paths
        from meerschaum.utils.locks import InterProcessLock

        arguments = call_signature.bind(*args, **kwargs)
        arguments.apply_defaults()
        venv = arguments.arguments['venv']
        # Already-verified activation performs no mutations and must keep working even
        # when its cache directory has become read-only.
        if (
            func.__name__ == 'init_venv'
            and not arguments.arguments['force']
            and venv in verified_venvs
        ):
            return func(*args, **kwargs)

        # Keep this distinct from the legacy existence-marker `<venv>.lock`: file locks
        # persist after release. Share the same object for recursive init / verify calls.
        lock_path = _venvs_cache_path() / (venv + '.mutation.lock')
        lock_key = str(lock_path.absolute())
        with _venv_mutation_locks_guard:
            thread_lock, process_lock = _venv_mutation_locks.setdefault(
                lock_key, (RLock(), InterProcessLock(lock_path)),
            )
        with thread_lock:
            with process_lock:
                return func(*args, **kwargs)

    return locked


@_locked_venv_mutation
def verify_venv(
    venv: str,
    debug: bool = False,
) -> None:
    """
    Verify that the virtual environment matches the expected state.
    """
    import platform
    import os
    import sys

    import meerschaum.config.paths as paths
    from meerschaum.utils.process import run_process
    from meerschaum.utils.misc import make_symlink, is_symlink
    from meerschaum.utils.warnings import warn

    venv_path = paths.VIRTENV_RESOURCES_PATH / venv
    bin_path = venv_path / (
        'bin' if platform.system() != 'Windows' else "Scripts"
    )
    current_python_versioned_name = (
        'python' + str(sys.version_info.major) + '.' + str(sys.version_info.minor)
        + ('' if platform.system() != 'Windows' else '.exe')
    )

    if not (bin_path / current_python_versioned_name).exists():
        init_venv(venv, verify=False, force=True, debug=debug)
        current_python_in_venv_path = pathlib.Path(venv_executable(venv=venv))
        current_python_in_sys_path = pathlib.Path(venv_executable(venv=None))
        if not current_python_in_venv_path.exists():
            if is_symlink(current_python_in_venv_path):
                try:
                    current_python_in_venv_path.unlink()
                except Exception as e:
                    print(f"Unable to remove symlink {current_python_in_venv_path}:\n{e}")
            try:
                make_symlink(current_python_in_sys_path, current_python_in_venv_path)
            except Exception:
                print(
                    f"Unable to create symlink {current_python_in_venv_path} "
                    + f"to {current_python_in_sys_path}."
                )
        files_to_inspect = sorted(os.listdir(bin_path), reverse=True)
    else:
        files_to_inspect = [current_python_versioned_name]

    def get_python_version(python_path: pathlib.Path) -> Union[str, None]:
        """
        Return the version for the python binary at the given path.
        """
        proc = None
        try:
            ### It might be a broken symlink, so skip on errors.
            if debug:
                print(f"Getting python version for {python_path}")
            from meerschaum.config.environment import get_child_env
            proc = run_process(
                [str(python_path), '-V'],
                as_proc=True,
                capture_output=True,
                env=get_child_env(),
            )
            stdout, stderr = proc.communicate(timeout=1.0)
        except Exception as e:
            # A loaded host may exceed the probe timeout with a valid interpreter. Reap
            # that child, and only remove aliases whose targets are actually missing.
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.communicate()
            if is_symlink(python_path) and not python_path.exists():
                try:
                    python_path.unlink()
                except Exception as _e:
                    print(f"Unable to remove broken symlink {python_path}:\n{e}\n{_e}")
            return None
        return stdout.decode('utf-8').strip().replace('Python ', '')

    ### Ensure the versions are symlinked correctly.
    for filename in files_to_inspect:
        if not filename.startswith('python'):
            continue
        python_path = bin_path / filename
        version = get_python_version(python_path)
        if version is None:
            continue
        try:
            major_version = version.split('.', maxsplit=1)[0]
            minor_version = version.split('.', maxsplit=2)[1]
        except IndexError:
            return
        python_versioned_name = (
            'python' + major_version + '.' + minor_version
            + ('' if platform.system() != 'Windows' else '.exe')
        )

        ### E.g. python3.10 actually links to Python 3.10.
        if filename == python_versioned_name:
            try:
                real_path = pathlib.Path(os.path.realpath(python_path))
                real_path_exists = real_path.exists()
            except Exception:
                real_path_exists = False

            if not real_path_exists:
                try:
                    python_path.unlink()
                except Exception:
                    pass
                init_venv(venv, verify=False, force=True, debug=debug)
                if not python_path.exists():
                    raise FileNotFoundError(f"Unable to verify Python symlink:\n{python_path}")

            if python_path == real_path:
                continue

            # Already-normalized aliases need no mutation. For indirect aliases, replace
            # atomically so another process may keep executing this interpreter throughout.
            if python_path.is_symlink() and python_path.readlink() == real_path:
                continue
            import uuid
            temporary_path = python_path.with_name('.' + filename + '.' + uuid.uuid4().hex)
            try:
                success, msg = make_symlink(real_path, temporary_path)
                if success:
                    os.replace(temporary_path, python_path)
                else:
                    warn(msg, color=False)
            except OSError as e:
                warn(str(e), color=False)
            finally:
                temporary_path.unlink(missing_ok=True)
            continue

        python_versioned_path = bin_path / python_versioned_name
        if python_versioned_path.exists():
            ### Avoid circular symlinks.
            if get_python_version(python_versioned_path) == version:
                continue
        os.replace(python_path, python_versioned_path)


tried_virtualenv = False
@_locked_venv_mutation
def init_venv(
    venv: str = 'mrsm',
    verify: bool = True,
    force: bool = False,
    debug: bool = False,
) -> bool:
    """
    Initialize the virtual environment.

    Parameters
    ----------
    venv: str, default 'mrsm'
        The name of the virtual environment to create.

    verify: bool, default True
        If `True`, verify that the virtual environment is in the expected state.

    force: bool, default False
        If `True`, recreate the virtual environment, even if already initalized.

    Returns
    -------
    A `bool` indicating success.
    """
    if not force and venv in verified_venvs:
        return True
    upgrading = not force and _upgrade.needed(venv, venv_exists(venv, debug=debug))
    if not force and not upgrading and venv_exists(venv, debug=debug):
        if verify:
            verify_venv(venv, debug=debug)
            verified_venvs.add(venv)
        return True

    import io
    from contextlib import redirect_stdout
    import sys
    import platform
    import os
    import shutil
    import time

    import meerschaum.config.paths as paths
    from meerschaum._internal.static import STATIC_CONFIG
    from meerschaum.utils.packages import is_uv_enabled

    venv_path = paths.VIRTENV_RESOURCES_PATH / venv
    docker_home_venv_path = pathlib.Path('/home/meerschaum/venvs/mrsm')
    lock_path = _venvs_cache_path() / (venv + '.lock')
    work_dir_env_var = STATIC_CONFIG['environment']['work_dir']

    def update_lock(active: bool):
        try:
            if not active:
                if debug:
                    print(f"Releasing lock: '{lock_path}'")
                lock_path.unlink()
            else:
                if debug:
                    print(f"Acquiring lock: '{lock_path}'")
                lock_path.touch()
        except Exception:
            pass

    def wait_for_lock():
        if platform.system() == 'Windows':
            return
        max_lock_seconds = 30.0
        sleep_message_seconds = 5.0
        step_sleep_seconds = 0.1
        init_venv_check_start = time.perf_counter()
        last_print = init_venv_check_start
        while ((time.perf_counter() - init_venv_check_start) < max_lock_seconds):
            if not lock_path.exists():
                break

            now = time.perf_counter()
            if debug or (now - last_print) > sleep_message_seconds:
                print(f"Lock exists for venv '{venv}', sleeping...")
                last_print = now
            time.sleep(step_sleep_seconds)
        update_lock(False)

    if (
        not (force or upgrading)
        and venv == 'mrsm'
        and os.environ.get(work_dir_env_var, None) is not None
        and docker_home_venv_path.exists()
    ):
        wait_for_lock()
        shutil.move(docker_home_venv_path, venv_path)
        if verify:
            verify_venv(venv, debug=debug)
            verified_venvs.add(venv)
        return True

    from meerschaum.utils.packages import (
        run_python_package, attempt_import, _get_pip_os_env, _get_uv_bin, _auto_install_allowed,
    )
    global tried_virtualenv
    try:
        import venv as _venv
        uv = _get_uv_bin() if is_uv_enabled() else None
        virtualenv = None
    except ImportError:
        _venv = None
        uv = None
        virtualenv = None

    _venv_success = False
    wait_for_lock()
    update_lock(True)
    try:
        if uv is not None:
            # Plugin imports run in this interpreter. Letting uv choose another version
            # makes verification recreate the venv while its creation lock is still held.
            _venv_success = run_python_package(
                'uv',
                [
                    'venv', venv_path.as_posix(), '--python', sys.executable,
                    '-q', '--no-project', '--allow-existing',
                ] + (
                    ### `--seed` downloads `pip`, `setuptools` and `wheel` into the new venv.
                    ['--seed'] if _auto_install_allowed() else []
                ),
                venv=None,
                env=_get_pip_os_env(),
                debug=debug,
            ) == 0

        if _venv is not None and not _venv_success:
            f = io.StringIO()
            with redirect_stdout(f):
                _venv_success = run_python_package(
                    'venv',
                    [venv_path.as_posix()] + (
                        ['--symlinks']
                        if platform.system() != 'Windows'
                        else []
                    ),
                    venv=None, debug=debug
                ) == 0
            if not _venv_success:
                print(f"Please install python3-venv.\n{f.getvalue()}\nFalling back to virtualenv...")
            if not venv_exists(venv, debug=debug):
                _venv = None
        if not _venv_success:
            virtualenv = attempt_import(
                'virtualenv',
                venv=None,
                lazy=False,
                install=(not tried_virtualenv),
                warn=False,
                check_update=False,
                color=False,
                debug=debug,
            )
            if virtualenv is None:
                print(
                    "Failed to import `venv` or `virtualenv`! "
                    + "Please install `virtualenv` via pip then restart Meerschaum."
                )
                return False

            tried_virtualenv = True
            try:
                python_folder = (
                    'python' + str(sys.version_info.major) + '.' + str(sys.version_info.minor)
                )
                dist_packages_path = (
                    paths.VIRTENV_RESOURCES_PATH /
                    venv / 'local' / 'lib' / python_folder / 'dist-packages'
                )
                local_bin_path = paths.VIRTENV_RESOURCES_PATH / venv / 'local' / 'bin'
                bin_path = paths.VIRTENV_RESOURCES_PATH / venv / 'bin'
                vtp = venv_target_path(venv=venv, allow_nonexistent=True, debug=debug)
                if bin_path.exists():
                    try:
                        shutil.rmtree(bin_path)
                    except Exception:
                        import traceback
                        traceback.print_exc()
                virtualenv.cli_run([venv_path.as_posix()])
                if dist_packages_path.exists():
                    vtp.mkdir(exist_ok=True, parents=True)
                    for file_path in dist_packages_path.glob('*'):
                        shutil.move(file_path, vtp)
                    shutil.rmtree(dist_packages_path)
                    #  shutil.move(dist_packages_path, vtp)
                    bin_path.mkdir(exist_ok=True, parents=True)
                    for file_path in local_bin_path.glob('*'):
                        shutil.move(file_path, bin_path)
                    #  shutil.move(local_bin_path, bin_path)
                    shutil.rmtree(local_bin_path)

            except Exception:
                import traceback
                traceback.print_exc()
                return False
    finally:
        update_lock(False)

    if upgrading:
        _upgrade.upgraded.add(venv)
    # The mutation lock is reentrant: verification may recreate an incompatible environment.
    if verify:
        verify_venv(venv, debug=debug)
        verified_venvs.add(venv)
    return True


def venv_exists(venv: Union[str, None], debug: bool = False) -> bool:
    """
    Determine whether a virtual environment has been created.
    """
    target_path = venv_target_path(venv, allow_nonexistent=True, debug=debug)
    return target_path.exists()


def venv_target_path(
    venv: Union[str, None],
    allow_nonexistent: bool = False,
    debug: bool = False,
) -> pathlib.Path:
    """
    Return a virtual environment's site-package path.

    Parameters
    ----------
    venv: Union[str, None]
        The virtual environment for which a path should be returned.

    allow_nonexistent: bool, default False
        If `True`, return a path even if it does not exist.

    Returns
    -------
    The `pathlib.Path` object for the virtual environment's path.

    """
    import os
    import sys
    import platform
    import site

    import meerschaum.config.paths as paths
    from meerschaum._internal.static import STATIC_CONFIG

    ### Check sys.path for a user-writable site-packages directory.
    if venv is None:
        from meerschaum._internal.team_scope import in_team_process
        if in_team_process() and inside_venv():
            # Team workers have access to the interpreter's site-packages without being
            # allowed to list its parent directories.
            import sysconfig
            return pathlib.Path(sysconfig.get_path('purelib'))

        ### Return the known value for the portable environment.
        environment_runtime = STATIC_CONFIG['environment']['runtime']
        if os.environ.get(environment_runtime, None) == 'portable':
            python_version_folder = (
                'python' + str(sys.version_info.major) + '.' + str(sys.version_info.minor)
            )
            executable_path = pathlib.Path(sys.executable)
            site_packages_path = (
                (
                    executable_path.parent.parent / 'lib' / python_version_folder / 'site-packages'
                ) if platform.system() != 'Windows' else (
                    executable_path.parent / 'Lib' / 'site-packages'
                )
            )
            if not site_packages_path.exists():
                raise EnvironmentError(f"Could not find '{site_packages_path}'. Does it exist?")
            return site_packages_path

        if not inside_venv():
            user_site_packages = site.getusersitepackages()
            if user_site_packages is None:
                raise EnvironmentError("Could not determine user site packages.")

            site_path = pathlib.Path(user_site_packages)
            if not site_path.exists():

                ### Windows does not have `os.geteuid()`.
                if platform.system() == 'Windows' or os.geteuid() != 0:
                    site_path.mkdir(parents=True, exist_ok=True)
                    return site_path

                ### Allow for dist-level paths (running as root).
                for possible_dist in site.getsitepackages():
                    dist_path = pathlib.Path(possible_dist)
                    if not dist_path.exists():
                        continue
                    return dist_path

                raise EnvironmentError("Could not determine the dist-packages directory.")

            return site_path

    venv_root_path = (
        (paths.VIRTENV_RESOURCES_PATH / venv)
        if venv is not None
        else pathlib.Path(sys.prefix)
    )
    target_path = venv_root_path

    ### Ensure 'lib' or 'Lib' exists.
    lib = 'lib' if platform.system() != 'Windows' else 'Lib'
    if not allow_nonexistent:
        if not venv_root_path.exists() or lib not in os.listdir(venv_root_path):
            print(f"Failed to find lib directory for virtual environment '{venv}'.")
            import traceback
            traceback.print_stack()
            sys.exit(1)
    target_path = target_path / lib

    ### Check if a 'python3.x' folder exists.
    python_folder = 'python' + str(sys.version_info.major) + '.' + str(sys.version_info.minor)
    if target_path.exists():
        target_path = (
            (target_path / python_folder)
            if python_folder in os.listdir(target_path)
            else target_path
        )
    else:
        target_path = (
            (target_path / python_folder)
            if platform.system() != 'Windows'
            else target_path
        )

    ### Ensure 'site-packages' exists.
    if allow_nonexistent or 'site-packages' in os.listdir(target_path): ### Windows
        target_path = target_path / 'site-packages'
    else:
        import traceback
        traceback.print_stack()
        print(f"Failed to find site-packages directory for virtual environment '{venv}'.")
        print("This may be because you are using a different Python version.")
        print("Try deleting the following directory and restarting Meerschaum:")
        print(paths.VIRTENV_RESOURCES_PATH)
        sys.exit(1)

    return target_path


def inside_venv() -> bool:
    """
    Determine whether current Python interpreter is running inside a virtual environment.
    """
    import sys
    return (
        hasattr(sys, 'real_prefix') or (
            hasattr(sys, 'base_prefix')
                and sys.base_prefix != sys.prefix
        )
    )


def get_venvs() -> List[str]:
    """
    Return a list of all the virtual environments.
    """
    import os
    import meerschaum.config.paths as paths
    venvs = []
    for filename in os.listdir(paths.VIRTENV_RESOURCES_PATH):
        path = paths.VIRTENV_RESOURCES_PATH / filename
        if not path.is_dir():
            continue
        if not venv_exists(filename):
            continue
        venvs.append(filename)
    return venvs


def get_module_venv(module) -> Union[str, None]:
    """
    Return the virtual environment where an imported module is installed.

    Parameters
    ----------
    module: ModuleType
        The imported module to inspect.

    Returns
    -------
    The name of a venv or `None`.
    """
    import meerschaum.config.paths as paths
    module_path = pathlib.Path(module.__file__).resolve()
    try:
        rel_path = module_path.relative_to(paths.VIRTENV_RESOURCES_PATH)
    except ValueError:
        return None

    return rel_path.as_posix().split('/', maxsplit=1)[0]


from meerschaum.utils.venv._Venv import Venv
