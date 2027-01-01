"""Activate and deactivate virtual environments on the interpreter search path."""

from __future__ import annotations

import pathlib

from meerschaum.utils.typing import List, Optional, Union
from meerschaum.utils.threading import RLock, get_ident
from meerschaum._internal.team_scope import in_prepared_team_scope
from . import _upgrade

LOCKS = {
    'sys.path': RLock(),
    'active_venvs': RLock(),
    'venvs_active_counts': RLock(),
}


def activate_venv(
    venv: Optional[str] = 'mrsm',
    color: bool = True,
    force: bool = False,
    init_if_not_exists: bool = True,
    debug: bool = False,
    **kw
) -> bool:
    """
    Create a virtual environment (if it doesn't exist) and add it to `sys.path` if necessary.

    Parameters
    ----------
    venv: Optional[str], default 'mrsm'
        The virtual environment to activate.

    color: bool, default True
        If `True`, include color in debug text.

    init_if_not_exists: bool, default True
        If `True`, create the virtual environment if it does not exist.

    force: bool, default False
        If `True`, do not exit early even if the venv is currently active.

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    A bool indicating whether the virtual environment was successfully activated.

    """
    from meerschaum.utils import venv as envs
    thread_id = get_ident()
    import sys
    import os
    # API-only execution uses host-prepared private sites. Import activation must never
    # verify/recreate interpreters or implicitly launch an installer. Explicit installation
    # remains a separate operation subject to the process's existing confinement.
    if os.environ.get('MRSM_API_EXECUTION') == '1':
        init_if_not_exists = False
    ### Isolated team processes keep their own venvs (`MRSM_VENVS_DIR`): skip creating missing ones,
    ### upgrade stale-interpreter copies.
    sandboxed_missing = (
        venv is not None
        and in_prepared_team_scope()
        and not (envs.venv_exists(venv, debug=debug) or _upgrade.config_path(venv).exists())
    )
    if venv is not None and init_if_not_exists and not sandboxed_missing:
        envs.init_venv(venv=venv, debug=debug)
        _upgrade.install_requirements_if_upgraded(venv, debug=debug)

    with LOCKS['active_venvs']:
        base_fallback = False
        try:
            target_path = envs.venv_target_path(venv, debug=debug, allow_nonexistent=True)
        except OSError as error:
            import errno
            import site
            from meerschaum._internal.static import STATIC_CONFIG
            if (
                venv is not None
                or envs.inside_venv()
                or os.environ.get(STATIC_CONFIG['environment']['runtime']) == 'portable'
                or error.errno not in (errno.EACCES, errno.EROFS)
            ):
                raise
            ### Activating the base interpreter does not install anything. If its user site
            ### cannot be created, reuse an existing global site already visible to it.
            ### Keep venv_target_path(None) strict for callers that need an install target.
            base_sites = set(site.getsitepackages())
            target_path = next((
                pathlib.Path(path)
                for path in sys.path
                if path in base_sites and pathlib.Path(path).is_dir()
            ), None)
            if target_path is None:
                raise
            base_fallback = True

        if (
            not target_path.exists()
            and venv is not None
            and init_if_not_exists
            and not sandboxed_missing
        ):
            envs.init_venv(venv=venv, force=True, debug=debug)

        if not target_path.exists():
            if init_if_not_exists:
                return False
            raise EnvironmentError(f"Could not activate virtual environment '{venv}'.")

        if thread_id not in envs.threads_active_venvs:
            envs.threads_active_venvs[thread_id] = {}
        envs.active_venvs.add(venv)
        if venv not in envs.threads_active_venvs[thread_id]:
            envs.threads_active_venvs[thread_id][venv] = 1
        else:
            envs.threads_active_venvs[thread_id][venv] += 1

        target = target_path.as_posix()
        if (
            envs.active_venvs_order
            and envs.active_venvs_order[0] == venv
            and target in sys.path
            and not force
        ):
            return True

        if venv in envs.active_venvs_order or base_fallback:
            try:
                sys.path.remove(target)
            except Exception:
                pass
            try:
                envs.active_venvs_order.remove(venv)
            except Exception:
                pass

        if venv is not None:
            sys.path.insert(0, target)
        else:
            if sys.path and sys.path[0] in (os.getcwd(), ''):
                sys.path.insert(1, target)
            else:
                sys.path.insert(0, target)
        try:
            envs.active_venvs_order.insert(0, venv)
        except Exception:
            pass

    return True


def ensure_default_venvs(debug: bool = False) -> bool:
    """
    Put the shared `'mrsm'` virtual environment on `sys.path` (when it exists and is not already
    there), the way v4 left it for plugin code.

    In v4 every process that ran plugin code had imported `meerschaum` and called
    `attempt_import(..., venv='mrsm')` long before the first plugin was imported, so the
    shared `mrsm` venv (where a dependency-free `pip install meerschaum` puts pandas and
    friends on first use) was always visible: a plugin with its own `required` venv could still
    `import pandas`. The order v4 produced is: the plugin's venv(s) first, then the base
    interpreter's site-packages, then `<root>/venvs/mrsm`, then the rest of `sys.path`. The
    plugin venv is activated later (on top), so this activates `'mrsm'` and then the base
    interpreter (`venv=None`), exactly as v4's `attempt_import` calls did.

    This never creates a virtual environment and never installs anything
    (`MRSM_NO_AUTO_INSTALL` is unaffected): without a `mrsm` venv there is nothing to expose.

    Returns
    -------
    A bool indicating whether the `mrsm` venv is on `sys.path` afterwards.
    """
    from meerschaum.utils import venv as envs
    import sys
    try:
        target_path = envs.venv_target_path('mrsm', allow_nonexistent=True, debug=debug)
        target = target_path.as_posix()
        if not target_path.exists():
            return False
        with LOCKS['sys.path']:
            if target not in sys.path:
                activate_venv('mrsm', init_if_not_exists=False, debug=debug)
            if target not in sys.path:
                return False
            try:
                base = envs.venv_target_path(None, debug=debug).as_posix()
            except (Exception, SystemExit):
                return True
            ### The base interpreter's site-packages come before the `mrsm` venv (v4:
            ### `activate_venv(None)` ran after `activate_venv('mrsm')`).
            index = sys.path.index(target)
            if base != target and base not in sys.path[:index]:
                sys.path.insert(index, base)
                envs.active_venvs.add(None)
            return True
    except (Exception, SystemExit):
        return False


def deactivate_venv(
    venv: str = 'mrsm',
    color: bool = True,
    debug: bool = False,
    previously_active_venvs: Union['set[str]', List[str], None] = None,
    force: bool = False,
    **kw
) -> bool:
    """
    Remove a virtual environment from `sys.path` (if it's been activated).

    Parameters
    ----------
    venv: str, default 'mrsm'
        The virtual environment to deactivate.

    color: bool, default True
        If `True`, include color in debug text.

    debug: bool, default False
        Verbosity toggle.

    previously_active_venvs: Union[Set[str], List[str], None]
        If provided, skip deactivating if a virtual environment is in this iterable.

    force: bool, default False
        If `True`, forcibly deactivate the virtual environment.
        This may cause issues with other threads, so be careful!

    Returns
    -------
    Return a bool indicating whether the virtual environment was successfully deactivated.

    """
    from meerschaum.utils import venv as envs
    import sys
    thread_id = get_ident()
    if venv is None:
        if venv in envs.active_venvs:
            envs.active_venvs.remove(venv)
        return True

    if previously_active_venvs and venv in previously_active_venvs and not force:
        return True

    with LOCKS['active_venvs']:
        if venv in envs.threads_active_venvs.get(thread_id, {}):
            new_count = envs.threads_active_venvs[thread_id][venv] - 1
            if new_count > 0 and not force:
                envs.threads_active_venvs[thread_id][venv] = new_count
                return True
            else:
                del envs.threads_active_venvs[thread_id][venv]

        if not force:
            for other_thread_id, other_venvs in envs.threads_active_venvs.items():
                if other_thread_id == thread_id:
                    continue
                if venv in other_venvs:
                    return True
        else:
            to_delete = [other_thread_id for other_thread_id in envs.threads_active_venvs]
            for other_thread_id in to_delete:
                del envs.threads_active_venvs[other_thread_id]

        if venv in envs.active_venvs:
            envs.active_venvs.remove(venv)

    if sys.path is None:
        return False

    target = envs.venv_target_path(venv, allow_nonexistent=True, debug=debug).as_posix()
    with LOCKS['sys.path']:
        if target in sys.path:
            try:
                sys.path.remove(target)
            except Exception:
                pass
            try:
                envs.active_venvs_order.remove(venv)
            except Exception:
                pass

    return True


def is_venv_active(
    venv: str = 'mrsm',
    color : bool = True,
    debug: bool = False
) -> bool:
    """
    Check if a virtual environment is active.

    Parameters
    ----------
    venv: str, default 'mrsm'
        The virtual environment to check.

    color: bool, default True
        If `True`, include color in debug text.

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    A bool indicating whether the virtual environment `venv` is active.

    """
    from meerschaum.utils import venv as envs
    return venv in envs.active_venvs
