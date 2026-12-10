"""Acknowledgment of a newly created isolated-team scaffold."""

from meerschaum.config import paths
from ._placement import authoring_target, check_team_source, plugin_url
from ._teams import refresh_plugin_scope


def _receipt(name):
    return paths.API_CONFIG_RESOURCES_PATH / 'plugin-authoring' / (name + '.pending-create')


def pending_create(name, conn):
    """Drop an orphan receipt once its source and its original team's grant are gone."""
    from ._fs import existing_plugin_paths
    from meerschaum.api import get_api_connector
    from meerschaum.core.access import team_grants
    receipt = _receipt(name)
    if not receipt.is_file():
        return False
    if existing_plugin_paths(paths.ROOT_DIR_PATH / 'team_plugins', name):
        return True
    owner_id = receipt.read_text(encoding='ascii')
    catalog = (conn if conn is not None else get_api_connector()).get_teams()
    for record in catalog:
        if record['id'] == owner_id:
            team = record['name']
            if name in team_grants([(team, 'member')], [record], team)['plugins']:
                return True
    receipt.unlink()
    return False


def publish_created(name, team, source=None):
    """Keep a receipt until publication succeeds so Create can retry without writing the scaffold."""
    receipt = _receipt(name)
    receipt.write_text(team[1], encoding='ascii')
    success, detail = refresh_plugin_scope(team[0])
    if not success:
        return False, f"Created plugin '{name}'. {detail} Retry Create to publish the grant.", None
    receipt.unlink()
    return True, f"Created plugin '{name}'.", plugin_url(name, source, edit=True, created=True)


def retry_create(name, rights, conn, directory):
    """Retry a recorded publication for the same team and an existing editable team source."""
    receipt = _receipt(name)
    if receipt.exists():
        store, team = authoring_target(rights, conn, name=name, existing=True)
        if store is not None and receipt.read_text(encoding='ascii') == team[1]:
            check_team_source(store, name, directory)
            from ._fs import existing_plugin_paths
            if existing_plugin_paths(store, name):
                return publish_created(name, team)
            receipt.unlink()
            raise ValueError('The pending scaffold no longer exists. Retry Create.')
    return False, f"Plugin '{name}' already exists.", None
