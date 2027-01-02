"""Availability and private results of Rust plugin builds started by the source editor."""

from __future__ import annotations

import json
import re

from ._fs import installed_plugin_location, read_file_no_follow

RESTART = 'New processes use this build. Restart the API and running jobs to load it.'
NO_BUILD_HOST = (
    'It was not built here; Meerschaum builds it the next time the plugin is loaded.'
)
NO_BUILD_DELEGATED = (
    "It was not built here; publish this plugin to use the change on the team's executor."
)


def _uses_delegated_executor(name, rights, *, in_team_store=False, conn=None) -> bool:
    """Whether the plugin's owning team delegates runs to a separate executor."""
    try:
        from meerschaum.api import get_api_connector
        api_conn = conn if conn is not None else get_api_connector()
        records = api_conn.get_teams() or []
    except Exception:
        return False
    candidates = []
    if rights.manages_everything:
        if in_team_store:
            candidates = [
                record for record in records
                if isinstance(record, dict)
                and name in ((record.get('attributes') or {}).get('plugins') or [])
            ]
    else:
        try:
            from ._placement import authoring_target
            _, team = authoring_target(
                rights, conn=conn, name=name, existing=True, records=records,
            )
            if team:
                candidates = [
                    record for record in records
                    if isinstance(record, dict) and record.get('id') == team[1]
                ]
        except Exception:
            pass
    for record in candidates:
        execution = (record.get('attributes') or {}).get('execution') or {}
        mode = str(execution.get('mode') or '').strip().lower()
        if mode and mode != 'host':
            return True
    return False


def build_on_save_note(name, rights, *, plugins_dirs=None, conn=None):
    """
    Return `None` when saving `name` should start a server build, or an informational
    sentence explaining why no build was started here.
    """
    from meerschaum.config import paths
    root, _, _ = installed_plugin_location(name, plugins_dirs)
    in_team_store = root == (paths.ROOT_DIR_PATH / 'team_plugins').resolve()
    who = rights.viewer
    if (
        not in_team_store
        and who is not None
        and rights.manages_everything
        and (who.no_auth or who.is_admin)
    ):
        return None
    if _uses_delegated_executor(name, rights, in_team_store=in_team_store, conn=conn):
        return NO_BUILD_DELEGATED
    return NO_BUILD_HOST


def build_result(job_name, rights, *, job_loader=None):
    """Poll only the author's own build. Compiler output is private even from other job readers."""
    from meerschaum.api.dash._plugins._lifecycle import plugin_run_record
    from meerschaum.api.dash._support import get_job
    from meerschaum.config import paths
    denied = (False, 'This build is unavailable.', None)
    who = rights.viewer
    if not who or not who.active or not re.fullmatch(r'execute-[0-9a-f]{8}', str(job_name)):
        return denied
    try:
        job = (job_loader or get_job)(job_name)
        record = plugin_run_record(job, who.username) if job.exists() else None
        if not record or record['action'] != 'build':
            return denied
        name = record['plugin']
        if not rights.can_read_source('installed', name):
            return denied
        if job.status in ('running', 'paused', 'starting'):
            return None
        result = job.result
        if result and result[0]:
            return True, f"Built plugin '{name}'. {RESTART}", None
        previous = f"The previous version of '{name}' is still in use."
        message = f"Failed to build plugin '{name}'."
        if result and previous in str(result[1]):
            message += ' ' + previous
    except Exception:
        return denied
    try:
        diagnostic = json.loads(read_file_no_follow(
            paths.DAEMON_RESOURCES_PATH, f'{job_name}/plugin-build.json',
        ))
        if diagnostic.get('plugin') == name and isinstance(diagnostic.get('detail'), str):
            return False, message, diagnostic['detail']
    except (ValueError, OSError, AttributeError):
        pass
    return False, message, None
