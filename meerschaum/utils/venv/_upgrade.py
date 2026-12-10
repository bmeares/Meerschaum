#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Upgrading a virtual environment made for another interpreter (the server's Python was upgraded
since, or a copy came from another one) for the running interpreter, the way `verify_venv`
recreates one without this interpreter: `init_venv` makes the environment again over itself
(the other interpreter's packages stay in its own `lib/pythonX.Y`), and `activate_venv` then
installs its plugin's requirements for this interpreter.
"""

from __future__ import annotations

import os
import pathlib
import sys

### Environments `init_venv` upgraded whose plugin's requirements are still to be installed
### again (outside the environment's mutation lock).
upgraded = set()


def config_path(venv: str) -> pathlib.Path:
    """The `pyvenv.cfg` of the environment `venv`."""
    import meerschaum.config.paths as paths
    return paths.VIRTENV_RESOURCES_PATH / venv / 'pyvenv.cfg'


def interpreter_stale(venv: str) -> bool:
    """
    Whether the virtual environment `venv` was made for another interpreter than this one: its
    `pyvenv.cfg` names another Python minor version, or — inside a prepared team scope — its
    `home` does not hold this interpreter (e.g. a seeded copy from another Python installation).
    `False` when it has no `pyvenv.cfg`.
    """
    try:
        text = config_path(venv).read_text(encoding='utf-8', errors='replace')
    except OSError:
        return False
    values = {}
    for line in text.splitlines():
        key, sep, value = line.partition('=')
        if sep:
            values[key.strip().lower()] = value.strip()
    version = (values.get('version_info') or values.get('version') or '').split('.')
    if version[:2] != [str(sys.version_info.major), str(sys.version_info.minor)]:
        return True
    from meerschaum._internal.team_scope import in_prepared_team_scope
    if not in_prepared_team_scope():
        return False
    home = values.get('home')
    base = getattr(sys, '_base_executable', None) or sys.executable
    if not home or not base:
        return False
    ours = os.path.realpath(base)
    names = {
        os.path.basename(base),
        f'python{sys.version_info.major}.{sys.version_info.minor}',
        f'python{sys.version_info.major}',
        'python',
    }
    return not any(
        os.path.realpath(os.path.join(home, name)) == ours
        for name in names
        if os.path.exists(os.path.join(home, name))
    )


def writable(venv: str) -> bool:
    """
    Whether this process may rewrite the environment `venv`: not a link out of its own
    environments in an isolated team's sandboxed process (its link to the server's `mrsm`
    environment), and writable by this user.
    """
    import meerschaum.config.paths as paths
    from meerschaum._internal.team_scope import in_prepared_team_scope
    path = paths.VIRTENV_RESOURCES_PATH / venv
    if in_prepared_team_scope() and path.is_symlink():
        return False
    return os.access(path, os.W_OK) and os.access(config_path(venv), os.W_OK)


def needed(venv: str, exists: bool) -> bool:
    """
    Whether `init_venv` should upgrade the existing environment `venv` (`exists`: it has this
    interpreter's `site-packages`): it was made for another interpreter, or has no
    `site-packages` of this one, and this process may rewrite it.
    """
    return (
        config_path(venv).exists()
        and (not exists or interpreter_stale(venv))
        and writable(venv)
    )


def install_requirements_if_upgraded(venv: str, debug: bool = False) -> None:
    """
    After `init_venv` upgraded the environment of the plugin `venv`, install the packages the
    plugin requires into it (the old interpreter's are not importable by this one). Nothing for
    an environment that is not an installed plugin's, or when installing on our own is disabled
    (`MRSM_NO_AUTO_INSTALL`).
    """
    try:
        upgraded.remove(venv)
    except KeyError:
        return
    from meerschaum.utils.packages import _auto_install_allowed, pip_install
    from meerschaum.utils.warnings import warn
    if venv == 'mrsm' or not _auto_install_allowed():
        return
    try:
        from meerschaum.plugins import Plugin
        plugin = Plugin(venv)
        if not plugin.is_installed():
            return
        packages = plugin.get_required_packages(debug=debug)
        if packages and not pip_install(*packages, venv=venv, debug=debug):
            warn(
                f"Failed to install the requirements of plugin '{venv}' for this Python "
                f"({sys.version_info.major}.{sys.version_info.minor}). "
                f"Install them with `mrsm install required {venv}`.",
                stack=False,
            )
    except Exception as e:
        warn(f"Failed to install the requirements of plugin '{venv}':\n{e}", stack=False)
