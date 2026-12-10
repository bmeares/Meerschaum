"""Choose where the console may write source for the current author."""

from pathlib import Path
from typing import Optional
from urllib.parse import urlencode

from ._fs import is_safe_plugin_name, plugin_paths
from meerschaum.api import get_api_connector
from meerschaum.core.access import team_grants


def authoring_target(rights, conn=None, *, name=None, existing=False, records=None):
    """Select the writing team by its current record and check exact grants before a write."""
    if rights.manages_everything:
        return None, None
    viewer = rights.viewer
    if records is None:
        records = (conn if conn is not None else get_api_connector()).get_teams()
    teams = list(viewer.own_teams)
    if viewer.primary_team in teams:
        teams.remove(viewer.primary_team)
        teams.insert(0, viewer.primary_team)
    catalog = {record['name']: record for record in records}
    grants = {
        team: team_grants([(team, 'member')], [record], team)
        for team, record in catalog.items()
    }
    selected = next((t for t in teams if grants.get(t, {}).get('plugins_write')), None)
    if selected is None or not catalog[selected].get('id'):
        raise ValueError('The writing team is unavailable.')
    if not viewer.is_real_admin and viewer.username not in catalog[selected]['members']:
        raise ValueError('You are no longer a member of the writing team.')
    identifier = (selected, catalog[selected]['id'])
    isolated = grants[selected]['isolated']
    if not isolated and (viewer.real_is_isolated or grants.get(viewer.primary_team, {}).get('isolated')):
        raise ValueError('Select the writing team before authoring plugins.')
    if name and any(name in g['plugins'] for team, g in grants.items() if team != selected):
        raise ValueError(f"Plugin '{name}' does not belong to your team exclusively.")
    if existing and name not in grants[selected]['plugins']:
        raise ValueError(f"Plugin '{name}' does not belong to your writing team.")
    if not isolated:
        return None, identifier
    import meerschaum.config.paths as paths
    store = paths.ROOT_DIR_PATH / 'team_plugins'
    shared = [Path(directory).resolve() for directory in paths.PLUGINS_DIR_PATHS]
    resolved = store.resolve()
    if store.is_symlink() or any(
        resolved.is_relative_to(directory) or directory.is_relative_to(resolved)
        for directory in shared
    ):
        raise ValueError('The team plugin store must be separate from server plugin directories.')
    return store, identifier


def check_team_source(store, name, directory=None):
    """Refuse a shared or ambiguous source before creating, replacing or editing it."""
    import meerschaum.config.paths as paths
    if not is_safe_plugin_name(name):
        raise ValueError('Invalid plugin name.')
    if directory is not None and str(directory) != str(store):
        raise ValueError('Choose the team plugin store for this plugin.')
    destinations = [p.resolve() for p in plugin_paths(store, name)]
    for shared in paths.PLUGINS_DIR_PATHS:
        _check_host_aliases(Path(shared), store.resolve(), destinations)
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


def _check_host_aliases(shared, store, destinations):
    """Reject links from the host's import tree to this team's source, including package members."""
    from meerschaum.plugins._discovery import namespace_entry
    pending = [shared] if shared.is_dir() else []
    seen = set()
    while pending:
        parent = pending.pop()
        identity = parent.stat()
        key = (identity.st_dev, identity.st_ino)
        if key in seen:
            continue
        seen.add(key)
        for entry in parent.iterdir():
            if entry.is_symlink():
                target = entry.resolve()
                if store.is_relative_to(target) or any(target.is_relative_to(p) for p in destinations):
                    raise ValueError('The plugin source overlaps a server plugin directory entry.')
            if entry.is_dir() and (parent != shared or namespace_entry(entry)):
                pending.append(entry)


def can_edit_source(rights, name):
    """Whether the console can edit this installed plugin at its current location."""
    if not rights.can_author(name):
        return False
    try:
        store, _ = authoring_target(rights, name=name, existing=True)
        if store is not None:
            check_team_source(store, name)
    except Exception:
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
    store, _ = authoring_target(rights) if rights is not None else (None, None)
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


def plugin_url(
    name: str,
    source: Optional[str] = None,
    edit: bool = False,
    created: bool = False,
) -> str:
    """An installed plugin's page, with a file of its source (opened for editing when `edit`)."""
    query = {}
    if source:
        query['file'] = source
    if edit:
        query['edit'] = '1'
    if created:
        query['created'] = '1'
    return '/dash/plugins/installed/' + name + (('?' + urlencode(query)) if query else '')
