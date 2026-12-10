"""Choose where the console may write source for the current author."""

from pathlib import Path

from ._fs import is_safe_plugin_name, plugin_paths
from ._teams import _team_attributes, runs_in_isolated_team, writing_team


def team_authoring_store(rights, conn=None, *, existing=None):
    """Return the isolated author's store, or None for a confirmed open team or administrator."""
    if rights.manages_everything:
        return None
    viewer = rights.viewer
    team = writing_team(viewer, conn)
    if team is None:
        raise ValueError('The writing team is unavailable.')
    _, attributes = _team_attributes(team, conn)
    if attributes is None or attributes.get('plugins_write') is not True:
        raise ValueError('The writing team may no longer author plugins.')
    isolated = attributes.get('isolated', False)
    if isolated in (False, None, 'false', '0') and not runs_in_isolated_team(viewer, conn):
        return None

    if existing is not None and existing not in (attributes.get('plugins') or []):
        raise ValueError(f"Plugin '{existing}' does not belong to your writing team.")
    import meerschaum.config.paths as paths
    store = paths.ROOT_DIR_PATH / 'team_plugins'
    shared = [Path(directory).resolve() for directory in paths.PLUGINS_DIR_PATHS]
    resolved = store.resolve()
    if store.is_symlink() or any(
        resolved.is_relative_to(directory) or directory.is_relative_to(resolved)
        for directory in shared
    ):
        raise ValueError('The team plugin store must be separate from server plugin directories.')
    return store


def check_team_source(store, name, directory=None):
    """Refuse a shared or ambiguous source before creating, replacing or editing it."""
    import meerschaum.config.paths as paths
    if not is_safe_plugin_name(name):
        raise ValueError('Invalid plugin name.')
    if directory is not None and str(directory) != str(store):
        raise ValueError('Choose the team plugin store for this plugin.')
    for shared in paths.PLUGINS_DIR_PATHS:
        for candidate in plugin_paths(Path(shared), name):
            try:
                candidate.lstat()
            except FileNotFoundError:
                continue
            raise ValueError('Server-installed plugin source may only be changed by an administrator.')
    present = []
    for candidate in plugin_paths(store, name):
        try:
            candidate.lstat()
        except FileNotFoundError:
            continue
        present.append(candidate)
        if candidate.is_symlink():
            raise ValueError('A team plugin source must not be a symlink.')
    if len(present) > 1:
        raise ValueError('The team store contains multiple sources with this name.')


def can_edit_source(rights, name):
    """Whether the console can edit this installed plugin at its current location."""
    if not rights.can_author(name):
        return False
    try:
        store = team_authoring_store(rights, existing=name)
        if store is not None:
            check_team_source(store, name)
    except (ValueError, OSError):
        return False
    return True


def authoring_lock(name):
    """Serialize writes and grant recording for one console plugin name across API hosts."""
    from meerschaum.config import paths
    from meerschaum.utils.locks import InterProcessLock
    if not is_safe_plugin_name(name):
        raise ValueError('Invalid plugin name.')
    return InterProcessLock(paths.API_CONFIG_RESOURCES_PATH / 'plugin-authoring' / (name + '.lock'))


def new_plugin_choices(name=None, rights=None):
    """
    What New plugin offers, from `bootstrap plugins` itself (`_core.bootstrap_plugin_choices`):
    `languages`, `features` (`[(key, label, example)]`), `default_features`, `packaging`
    (`{language: [single file, package]}` for `name`) and `directories`.
    """
    from meerschaum import _core
    name = str(name or '').strip() or 'my_plugin'
    choices = dict(_core.bootstrap_plugin_choices(name))
    store = team_authoring_store(rights) if rights is not None else None
    if store is not None:
        choices['directories'] = [str(store)]
    features = []
    for key, description in choices.get('features', []):
        lines = [line.strip() for line in str(description).strip().splitlines() if line.strip()]
        label = lines[0] if lines else str(key)
        example = ' '.join(lines[1:]).strip()
        if example.startswith('(') and example.endswith(')'):
            example = example[1:-1]
        features.append((str(key), label, example))
    choices['features'] = features
    return choices
