"""Select Python namespace entries and find the plugin names visible in a team scope."""

from __future__ import annotations

import json
import os

from meerschaum._internal.team_scope import in_prepared_team_scope as _in_prepared_team_scope
from meerschaum.utils.typing import List, Union

# The Rust host supplies the native implementations that opened successfully.
shadowed_plugins = frozenset(json.loads(os.environ.get('MRSM_SHADOWED_PYTHON_PLUGINS', '[]')))


def native_only(path):
    """Whether a path belongs only to the native loader."""
    return path.suffix == '.rs' or (
        (path / 'plugin.toml').is_file() and not (path / '__init__.py').is_file()
    )


def namespace_entry(path):
    """Whether the host exposes this directory entry through its Python namespace."""
    return (not path.name.startswith('.') and path.name not in ('__pycache__', '__init__.py')
            and not native_only(path))


def python_namespace_paths(directories):
    """List configured paths that may be exposed in the Python plugins package."""
    return [
        path.resolve()
        for directory in directories if directory.is_dir()
        for path in directory.iterdir()
        if namespace_entry(path)
    ]


def sandboxed_plugins_names() -> Union[List[str], None]:
    """
    In a process prepared for an isolated team's scope, the names of the team's own plugins
    (its `MRSM_PLUGINS_DIR` links them); the shared plugins package names every team's, which the
    process cannot read. `None` in any other process.
    """
    import os
    import meerschaum.config._paths as native_paths
    namespace = native_paths._TEAM_SOURCE_NAMESPACE
    if namespace is not None:
        return sorted(namespace['names'])
    executor_grants = os.environ.get('MRSM_EXECUTOR_PLUGINS')
    if executor_grants is not None:
        import json
        names = json.loads(executor_grants)
        if not isinstance(names, list) or not all(
            isinstance(name, str) and name and len(name) <= 128
            and all(c.isascii() and (c.isalnum() or c in '_-') for c in name)
            for name in names
        ):
            raise ValueError('Invalid executor plugin grants.')
        return sorted(set(names))
    if not _in_prepared_team_scope():
        return None
    import meerschaum.config.paths as paths
    return [
        (item[:-3] if item.endswith('.py') else item)
        for plugins_path in paths.PLUGINS_DIR_PATHS
        if plugins_path.exists()
        for item in sorted(os.listdir(plugins_path))
        if not item.startswith('.') and item not in ('__pycache__', '__init__.py')
    ]
