"""Availability and private results of Rust plugin builds started by the source editor."""

from __future__ import annotations

import json
import re

from ._fs import read_file_no_follow

RESTART = 'New processes use this build. Restart the API and running jobs to load it.'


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
