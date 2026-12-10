#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Define file paths
"""

from __future__ import annotations

from pathlib import Path
import contextlib
import os
import platform
import re
import sys
import json

from typing import Union, List

from meerschaum._internal.static import STATIC_CONFIG


DOT_CONFIG_DIR_PATH = Path(
    os.environ.get('XDG_CONFIG_HOME', Path.home() / '.config')
    if platform.system() != 'Windows'
    else os.environ.get('AppData', Path.home() / 'AppData' / 'Roaming')
)

DEFAULT_ROOT_DIR_PATH = (
    (DOT_CONFIG_DIR_PATH / 'meerschaum')
    if platform.system() != 'Windows'
    else (DOT_CONFIG_DIR_PATH / 'Meerschaum')
)


ENVIRONMENT_ROOT_DIR = STATIC_CONFIG['environment']['root']
if ENVIRONMENT_ROOT_DIR in os.environ:
    _ROOT_DIR_PATH = Path(os.environ[ENVIRONMENT_ROOT_DIR]).resolve()
    if not _ROOT_DIR_PATH.exists():
        print(
            f"Invalid root directory '{str(_ROOT_DIR_PATH)}' set for " +
            f"environment variable '{ENVIRONMENT_ROOT_DIR}'.\n" +
            f"Please enter a valid path for {ENVIRONMENT_ROOT_DIR}.",
            file=sys.stderr,
        )
        sys.exit(1)
else:
    _ROOT_DIR_PATH = DEFAULT_ROOT_DIR_PATH


ENVIRONMENT_CONFIG_DIR = STATIC_CONFIG['environment']['config_dir']
if ENVIRONMENT_CONFIG_DIR in os.environ:
    _CONFIG_DIR_PATH = Path(os.environ[ENVIRONMENT_CONFIG_DIR]).resolve()
    if not _CONFIG_DIR_PATH.exists():
        print(
            (
                f"Invalid configuration directory '{_CONFIG_DIR_PATH}' set"
                + f" for environment variable '{ENVIRONMENT_CONFIG_DIR}'\n"
                + f"Please enter a valid path for {ENVIRONMENT_CONFIG_DIR}."
            ),
            file=sys.stderr,
        )
        sys.exit(1)
else:
    _CONFIG_DIR_PATH = _ROOT_DIR_PATH / 'config'


def _split_plugins_dir_list(value: str, windows: bool) -> list[str]:
    """Keep drive letters intact while the config bootstrap runs before the extension loads."""
    if not windows:
        return value.split(':')
    paths = []
    start = 0
    for match in re.finditer('[:;]', value):
        i = match.start()
        field = value[start:i]
        if (
            match[0] == ':'
            and value[i + 1:i + 2] in ('/', '\\')
            and re.fullmatch(r'(?:[\\/]{2}[?.][\\/])?[A-Za-z]', field)
        ):
            continue
        paths.append(field)
        start = i + 1
    paths.append(value[start:])
    return paths


def _resolve_plugins_dir_list(value: str, *, skip_empty: bool) -> list[Path]:
    """Resolve entries at the time of the call. Only the environment skips empty list fields."""
    if value.lstrip().startswith('['):
        entries = json.loads(value)
    else:
        entries = _split_plugins_dir_list(value, os.name == 'nt')
        if skip_empty:
            entries = filter(None, entries)
    return [Path(entry).resolve() for entry in entries]


ENVIRONMENT_PLUGINS_DIR = STATIC_CONFIG['environment']['plugins']
if ENVIRONMENT_PLUGINS_DIR in os.environ:
    try:
        PLUGINS_DIR_PATHS = _resolve_plugins_dir_list(
            os.environ[ENVIRONMENT_PLUGINS_DIR], skip_empty=True,
        )
    except Exception:
        PLUGINS_DIR_PATHS = []

    if not PLUGINS_DIR_PATHS:
        print(
            "Invalid plugins directories set for "
            f"environment variable '{ENVIRONMENT_PLUGINS_DIR}'.\n\n"
            f"Set this to a colon-separated path string:\n\n"
            f"`export {ENVIRONMENT_PLUGINS_DIR}=./plugins:/another/path/to/plugins`\n\n"
            "or a JSON-encoded path list:\n\n"
            f"`export {ENVIRONMENT_PLUGINS_DIR}=" + "'[\"./plugins\", \"/another/path/to/plugins\"]'`"
            "",
        )
        sys.exit(1)
else:
    PLUGINS_DIR_PATHS = [_ROOT_DIR_PATH / 'plugins']

### Remove duplicate plugins paths.
def _process_plugins_dir_paths(plugins_dir_paths: List[Path]):
    _seen_plugins_paths, _plugins_paths_to_remove = set(), set()
    for _plugin_path in plugins_dir_paths:
        if _plugin_path in _seen_plugins_paths:
            _plugins_paths_to_remove.add(_plugin_path)
        _seen_plugins_paths.add(_plugin_path)
    for _plugin_path in _plugins_paths_to_remove:
        plugins_dir_paths.remove(_plugin_path)
_process_plugins_dir_paths(PLUGINS_DIR_PATHS)


ENVIRONMENT_VENVS_DIR = STATIC_CONFIG['environment']['venvs']
if ENVIRONMENT_VENVS_DIR in os.environ:
    _VENVS_DIR_PATH = Path(os.environ[ENVIRONMENT_VENVS_DIR]).resolve()
    if not _VENVS_DIR_PATH.exists():
        try:
            _VENVS_DIR_PATH.mkdir(parents=True, exist_ok=True)
        except Exception:
            print(
                f"Invalid path set for environment variable '{ENVIRONMENT_VENVS_DIR}':\n"
                + f"{_VENVS_DIR_PATH}"
            )
            _VENVS_DIR_PATH = (_ROOT_DIR_PATH / 'venvs').resolve()
            print(f"Will use the following path for venvs instead:\n{_VENVS_DIR_PATH}")
else:
    _VENVS_DIR_PATH = _ROOT_DIR_PATH / 'venvs'

### When MRSM_VENVS_DIR is unset, keep the venvs path derived from the root so
### `set_root()` (e.g. compose running actions in-process) re-derives it too.
_VENVS_DIR_PATH_VALUE = (
    _VENVS_DIR_PATH.as_posix()
    if ENVIRONMENT_VENVS_DIR in os.environ
    else ('{ROOT_DIR_PATH}', 'venvs')
)

paths = {
    'PACKAGE_ROOT_PATH'              : Path(__file__).parent.parent.resolve().as_posix(),
    'ROOT_DIR_PATH'                  : _ROOT_DIR_PATH.as_posix(),
    'VIRTENV_RESOURCES_PATH'         : _VENVS_DIR_PATH_VALUE,
    'CONFIG_DIR_PATH'                : _CONFIG_DIR_PATH.as_posix(),
    'DEFAULT_CONFIG_DIR_PATH'        : ('{ROOT_DIR_PATH}', 'default_config'),
    'PATCH_DIR_PATH'                 : ('{ROOT_DIR_PATH}', 'patch_config'),
    'PERMANENT_PATCH_DIR_PATH'       : ('{ROOT_DIR_PATH}', 'permanent_patch_config'),
    'INTERNAL_RESOURCES_PATH'        : ('{ROOT_DIR_PATH}', '.internal'),

    'CONFIG_BACKUPS_RESOURCES_PATH'  : ('{INTERNAL_RESOURCES_PATH}', 'config_backups'),

    'STACK_RESOURCES_PATH'           : ('{ROOT_DIR_PATH}', 'stack'),
    'STACK_COMPOSE_FILENAME'         : 'docker-compose.yaml',
    'STACK_COMPOSE_PATH'             : ('{STACK_RESOURCES_PATH}', '{STACK_COMPOSE_FILENAME}'),
    'STACK_ENV_FILENAME'             : '.env',
    'STACK_ENV_PATH'                 : ('{STACK_RESOURCES_PATH}', '{STACK_ENV_FILENAME}'),

    'SHELL_RESOURCES_PATH'           : ('{ROOT_DIR_PATH}', ),
    'SHELL_HISTORY_PATH'             : ('{SHELL_RESOURCES_PATH}', '.mrsm_history'),
    'PYTHON_RESOURCES_PATH'          : ('{INTERNAL_RESOURCES_PATH}', 'python'),

    'API_RESOURCES_PATH'             : ('{PACKAGE_ROOT_PATH}', 'api', 'resources'),
    'API_STATIC_PATH'                : ('{API_RESOURCES_PATH}', 'static'),
    'API_TEMPLATES_PATH'             : ('{API_RESOURCES_PATH}', 'templates'),
    'API_CONFIG_RESOURCES_PATH'      : ('{ROOT_DIR_PATH}', 'api'),
    'API_SECRET_KEY_PATH'            : ('{API_CONFIG_RESOURCES_PATH}', '.api_secret_key'),
    'API_UVICORN_RESOURCES_PATH'     : ('{API_CONFIG_RESOURCES_PATH}', 'uvicorn'),
    'API_UVICORN_CONFIG_PATH'        : ('{API_UVICORN_RESOURCES_PATH}', '.thread_config.json'),
    
    'WEBTERM_INTERNAL_RESOURCES_PATH': ('{INTERNAL_RESOURCES_PATH}', 'webterm'),

    'CACHE_RESOURCES_PATH'           : ('{ROOT_DIR_PATH}', '.cache'),
    'PIPES_CACHE_RESOURCES_PATH'     : ('{CACHE_RESOURCES_PATH}', 'pipes'),
    'USERS_CACHE_RESOURCES_PATH'     : ('{CACHE_RESOURCES_PATH}', 'users'),
    'VENVS_CACHE_RESOURCES_PATH'     : ('{CACHE_RESOURCES_PATH}', 'venvs'),
    'SQL_CONN_CACHE_RESOURCES_PATH'  : ('{CACHE_RESOURCES_PATH}', 'sql'),

    'UPDATES_RESOURCES_PATH'         : ('{CACHE_RESOURCES_PATH}', 'updates'),
    'UPDATES_CACHE_PATH'             : ('{UPDATES_RESOURCES_PATH}', 'cache.json'),
    'PLUGIN_UPDATES_CACHE_PATH'      : ('{UPDATES_RESOURCES_PATH}', 'plugins.json'),
    'UPDATES_LOCK_PATH'              : ('{UPDATES_RESOURCES_PATH}', '.updates.lock'),

    'CLI_RESOURCES_PATH'             : ('{INTERNAL_RESOURCES_PATH}', 'cli'),
    'CLI_LOGS_RESOURCES_PATH'        : ('{CLI_RESOURCES_PATH}', 'logs'),

    'PLUGINS_RESOURCES_PATH'         : ('{INTERNAL_RESOURCES_PATH}', 'plugins'),
    'PLUGINS_INTERNAL_LOCK_PATH'     : ('{INTERNAL_RESOURCES_PATH}', 'plugins.lock'),
    'PLUGINS_PACKAGES_INTERNAL_PATH' : ('{INTERNAL_RESOURCES_PATH}', 'packaged_plugins'),
    'PLUGINS_ARCHIVES_RESOURCES_PATH': ('{PLUGINS_RESOURCES_PATH}', '.archives'),
    'PLUGINS_TEMP_RESOURCES_PATH'    : ('{PLUGINS_RESOURCES_PATH}', '.tmp'),
    'PLUGINS_INIT_PATH'              : ('{PLUGINS_RESOURCES_PATH}', '__init__.py'),
    'PLUGINS_INJECTED_RESOURCES_PATH': ('{PLUGINS_RESOURCES_PATH}', '.injected'),

    'DB_RESOURCES_PATH'              : ('{ROOT_DIR_PATH}', 'db'),
    'DB_INIT_RESOURCES_PATH'         : ('{DB_RESOURCES_PATH}', 'initdb'),
    'DB_CREATE_EXTENSIONS_PATH'      : ('{DB_INIT_RESOURCES_PATH}', 'create-extensions.sql'),

    'SQLITE_RESOURCES_PATH'          : ('{ROOT_DIR_PATH}', 'sqlite'),
    'SQLITE_DB_PATH'                 : ('{SQLITE_RESOURCES_PATH}', 'mrsm_local.db'),

    'BACKUP_RESOURCES_PATH'          : ('{ROOT_DIR_PATH}', 'backup'),
    'BACKUP_DATABASE_PATH'           : ('{BACKUP_RESOURCES_PATH}', 'backup.sql'),

    'DUCKDB_RESOURCES_PATH'          : ('{ROOT_DIR_PATH}', 'duckdb'),
    'DUCKDB_PATH'                    : ('{DUCKDB_RESOURCES_PATH}', 'duck.db'),

    'GRAFANA_RESOURCES_PATH'         : ('{STACK_RESOURCES_PATH}', 'grafana', 'resources'),
    'GRAFANA_DATASOURCE_PATH'        : (
        '{GRAFANA_RESOURCES_PATH}', 'provisioning', 'datasources', 'datasource.yaml'
    ),
    'GRAFANA_DASHBOARD_PATH'         : (
        '{GRAFANA_RESOURCES_PATH}', 'provisioning', 'dashboards', 'dashboard.yaml'
    ),
    'MOSQUITTO_RESOURCES_PATH'       : ('{STACK_RESOURCES_PATH}', 'mosquitto', 'resources'),
    'MOSQUITTO_CONFIG_PATH'          : ('{MOSQUITTO_RESOURCES_PATH}', 'mosquitto.conf'),

    'PORTABLE_CHECK_READLINE_PATH'   : ('{SHELL_RESOURCES_PATH}', '.readline_attempted_install'),

    'DAEMON_RESOURCES_PATH'          : ('{ROOT_DIR_PATH}', 'jobs'),
    'LOGS_RESOURCES_PATH'            : ('{ROOT_DIR_PATH}', 'logs'),
    'DAEMON_ERROR_LOG_PATH'          : ('{ROOT_DIR_PATH}', 'daemon_errors.log'),
    'CHECK_JOBS_LOCK_PATH'           : ('{INTERNAL_RESOURCES_PATH}', 'check-jobs.lock'),
    
    'SYSTEMD_RESOURCES_PATH'         : ('{DOT_CONFIG_DIR_PATH}', 'systemd'),
    'SYSTEMD_USER_RESOURCES_PATH'    : ('{SYSTEMD_RESOURCES_PATH}', 'user'),
    'SYSTEMD_ROOT_RESOURCES_PATH'    : ('{ROOT_DIR_PATH}', 'systemd'),
    'SYSTEMD_JOBS_RESOURCES_PATH'    : ('{SYSTEMD_ROOT_RESOURCES_PATH}', 'services'),
    'SYSTEMD_LOGS_RESOURCES_PATH'    : ('{SYSTEMD_ROOT_RESOURCES_PATH}', 'logs'),
}

# A credentialed Team keeps its durable root and resource paths. Only source discovery uses
# the namespace captured by its native launcher before interpreter site hooks. This is a
# fixed projection, not an environment-selected path or additional API authorization.
# The Team launcher loads this module and captures its namespace before site hooks.
# An ordinary SDK import has no namespace to query and keeps the extension lazy.
_paths_native_module = sys.modules.get('meerschaum._core._native')
_team_source_json = getattr(_paths_native_module, 'team_sources_namespace', lambda: None)()
_TEAM_SOURCE_NAMESPACE = json.loads(_team_source_json) if _team_source_json else None
if _TEAM_SOURCE_NAMESPACE is not None:
    PLUGINS_DIR_PATHS = [Path(_TEAM_SOURCE_NAMESPACE['view'])]
    _team_source_package = Path(_TEAM_SOURCE_NAMESPACE['package'])
    _team_source_cache = Path(_TEAM_SOURCE_NAMESPACE['cache'])
    paths['PLUGINS_RESOURCES_PATH'] = _team_source_package.as_posix()
    paths['PLUGINS_INTERNAL_LOCK_PATH'] = (_team_source_package.parent / 'plugins.lock').as_posix()
    paths['PLUGINS_PACKAGES_INTERNAL_PATH'] = (_team_source_cache / 'packaged_plugins').as_posix()
elif (
    (os.environ.get('MRSM_TEAM_SANDBOX') or os.environ.get('MRSM_TEAM_SCOPE'))
    and len(PLUGINS_DIR_PATHS) == 1
    and PLUGINS_DIR_PATHS[0].name == 'plugins'
    and (PLUGINS_DIR_PATHS[0].parent / 'package' / 'plugins' / '__init__.py').exists()
):
    ### In a prepared team scope, import plugins from the team's own private plugins package
    ### (`team_scopes/<key>/package/plugins`) rather than `<root>/.internal/plugins`, so unpacked
    ### team plugins stay isolated from the server's shared plugins package.
    paths['PLUGINS_RESOURCES_PATH'] = (
        PLUGINS_DIR_PATHS[0].parent / 'package' / 'plugins'
    ).as_posix()

def set_root(root: Union[Path, str]):
    """Modify the value of `ROOT_DIR_PATH`."""
    paths['ROOT_DIR_PATH'] = Path(root).resolve().as_posix()
    for path_name, path_parts in paths.items():
        if isinstance(path_parts, tuple) and path_parts[0] == '{ROOT_DIR_PATH}':
            globals()[path_name] = __getattr__(path_name)

def set_plugins_dir_paths(plugins_dir_paths: Union[List[Path], Path, str]):
    """Modify the value of `PLUGINS_DIR_PATHS`."""
    global PLUGINS_DIR_PATHS
    if isinstance(plugins_dir_paths, str):
        plugins_dir_paths = _resolve_plugins_dir_list(plugins_dir_paths, skip_empty=False)
    if isinstance(plugins_dir_paths, Path):
        plugins_dir_paths = [plugins_dir_paths.resolve()]

    if _TEAM_SOURCE_NAMESPACE is not None:
        selected = [Path(_TEAM_SOURCE_NAMESPACE['view'])]
        if list(plugins_dir_paths) != selected:
            raise PermissionError('A Team source namespace cannot be replaced by later paths.')

    PLUGINS_DIR_PATHS = plugins_dir_paths
    _process_plugins_dir_paths(plugins_dir_paths)

def set_venvs_dir_path(venvs_dir_path: Union[str, Path]):
    """Modify the value of `VIRTENV_RESOURCES_PATH`."""
    paths['VIRTENV_RESOURCES_PATH'] = Path(venvs_dir_path).resolve().as_posix()
    ### `set_root()` may have cached the resolved path as a module global,
    ### which shadows `__getattr__` — drop it so lookups hit `paths` again.
    globals().pop('VIRTENV_RESOURCES_PATH', None)

def set_config_dir_path(config_dir_path: Union[str, Path]):
    paths['CONFIG_DIR_PATH'] = Path(config_dir_path).resolve().as_posix()


@contextlib.contextmanager
def replace_root_dir(root_dir_path: Union[str, Path, None]):
    """
    Temporarily replace the root directory path.
    """
    if root_dir_path is None:
        try:
            yield
        except Exception:
            pass
        return

    old_root = paths.get('ROOT_DIR_PATH', _ROOT_DIR_PATH)
    set_root(root_dir_path)

    try:
        yield
    finally:
        set_root(old_root)

@contextlib.contextmanager
def replace_venvs_dir_path(venvs_dir_path: Union[Path, None]):
    """
    Temporarily replace the virtual environments directory path.
    """
    if venvs_dir_path is None:
        try:
            yield
        except Exception:
            pass
        return

    old_venvs_dir_path = paths.get('VIRTENV_RESOURCES_PATH', _VENVS_DIR_PATH)
    set_venvs_dir_path(venvs_dir_path)

    try:
        yield
    finally:
        ### Restore the raw value — it may be a ('{ROOT_DIR_PATH}', 'venvs')
        ### template, which `set_venvs_dir_path` would mangle via `Path()`.
        paths['VIRTENV_RESOURCES_PATH'] = old_venvs_dir_path
        globals().pop('VIRTENV_RESOURCES_PATH', None)

def __getattr__(name: str) -> Path:
    if name not in paths:
        if name not in globals():
            raise AttributeError(f"Could not import '{name}'.")
        return globals()[name]

    if isinstance(paths[name], (list, tuple)) and len(paths[name]) > 0:
        ### recurse through paths to create resource directories.
        parts = []
        for p in paths[name]:
            if str(p).startswith('{') and str(p).endswith('}'):
                parts.append(__getattr__(p[1:-1]))
            else:
                parts.append(p)
        path = Path(os.path.join(*parts))
    else:
        path = Path(paths[name])

    ### Create directories or touch files.
    if name.endswith('RESOURCES_PATH') or name == 'CONFIG_DIR_PATH':
        try:
            path.mkdir(parents=True, exist_ok=True)
        except PermissionError:
            ### 5.1: an isolated team's sandboxed process may not create the server's resource
            ### directories; the path is still returned (using it fails where it is denied).
            if not os.environ.get('MRSM_TEAM_SANDBOX'):
                raise
    elif 'FILENAME' in name:
        path = path.as_posix()

    return path
