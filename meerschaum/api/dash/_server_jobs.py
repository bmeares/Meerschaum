#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Console job starts through the Main API (the native server). Dash-free.

The console never creates or starts a job in the API host's process: a team's job needs the
native host's pre-start confinement (its sandbox is installed before any team code runs), which
Python embedding cannot provide. Every job the console starts is admitted and started by the
server on the session user's identity, through the same execute policy and admission as any API
client: `POST /jobs/{name}` (New job, Pipeline schedules), `POST /jobs/{name}/start|stop|pause`,
`POST /execute/plugins/{name}` (the plugin actions) and `POST /execute` (a plugin's packages). Read-only job lookups stay local.
A plugin card's Delete is `DELETE /plugins/{name}` on the session's own credential, so the server
alone decides who owns the plugin.
"""

from __future__ import annotations

import urllib.parse

from meerschaum.utils.typing import Any, List, Optional, SuccessTuple, Tuple

#: What a member sees instead of an internal launcher error.
LAUNCHER_REFUSAL: str = (
    "The server could not start this job in your team's sandbox. "
    "Ask an administrator to check the server's sandbox (`mrsm doctor`)."
)

_LAUNCHER_MARKERS = (
    'sandbox probe',
    'registered native mrsm host',
    'pre-startup confinement',
)


def actionable(message: Any) -> str:
    """
    The server's message, or `LAUNCHER_REFUSAL` (followed by the detail) when it is only an
    internal launcher error.
    """
    text = str(message or '').strip()
    if any(marker in text.lower() for marker in _LAUNCHER_MARKERS):
        return f"{LAUNCHER_REFUSAL}\n({text})"
    return text


def _quote(name: str) -> str:
    return urllib.parse.quote(str(name), safe='')


def _request(
    method: str,
    path: str,
    username: Optional[str],
    body: Any = None,
    *,
    session_id: Optional[str] = None,
) -> Tuple[bool, str, Any]:
    """
    Ask the server as `username`, or with the bearer bound to the console session `session_id`.
    Returns `(success, message, body)`; a failure says why (the server's refusal, or why the
    server could not be asked).
    """
    from meerschaum.api.host._server_client import (
        ServerAuthError, ServerHTTPError, SessionBoundBearerAuth, UserBearerAuth, get_client,
    )
    client = get_client()
    if not client.available:
        return False, "The console has no server to ask (`server_url` is not set).", None
    auth = (
        SessionBoundBearerAuth(str(session_id or ''))
        if session_id is not None
        else UserBearerAuth(username)
    )
    try:
        answer = client.request_json(
            method,
            path,
            auth=auth,
            json_body=body,
            timeout=60,
        )
    except PermissionError:
        return False, "Your console session has ended. Sign in again.", None
    except ServerAuthError as e:
        return False, f"Could not authorize the request: {e}", None
    except ServerHTTPError as e:
        return False, actionable(e.message), None
    except Exception as e:
        return False, f"Could not reach the server: {e}", None
    ### `[success, message]` (the jobs routes) or `{"success", "message", ...}` (v5 routes).
    if isinstance(answer, list) and len(answer) == 2:
        return bool(answer[0]), actionable(answer[1]), answer
    if isinstance(answer, dict) and isinstance(answer.get('success'), bool):
        return answer['success'], actionable(answer.get('message', '')), answer
    return False, "The server answered with something unexpected.", answer


def start_plugin_action(
    action: str, plugin: str, username: Optional[str], *, session_id: Optional[str] = None,
) -> Tuple[SuccessTuple, Optional[str]]:
    """
    Ask the server to start the plugin `action` (`install`, `reinstall`, `update`, `uninstall`, `build`)
    on `plugin` as `username`'s console run. Returns `((success, message), job name)`.
    """
    success, message, body = _request(
        'POST',
        f"/execute/plugins/{_quote(plugin)}",
        username,
        {'action': str(action)},
        session_id=session_id,
    )
    job = body.get('job') if isinstance(body, dict) else None
    if success and not job:
        return (False, "The server did not name the plugin run."), None
    return (success, message), (str(job) if success else None)


def start_package_install(plugin: str, username: Optional[str]) -> Tuple[SuccessTuple, Optional[str]]:
    """
    Ask the server to install the packages the installed `plugin` requires (`install required`),
    as `username`'s console run (`POST /execute`, whose policy lets administrators install only).
    Returns `((success, message), job name)`.
    """
    success, message, body = _request(
        'POST', '/execute', username, {'sysargs': ['install', 'required', str(plugin)]},
    )
    job = body.get('job') if isinstance(body, dict) else None
    if success and not job:
        return (False, "The server did not name the plugin run."), None
    return (success, message), (str(job) if success else None)


def create_job(name: str, sysargs: List[str], username: Optional[str]) -> SuccessTuple:
    """
    Ask the server to create and start the job `name` running `sysargs`, as `username`'s
    (in their primary team; the server decides team execution).
    """
    success, message, _ = _request(
        'POST',
        f"/jobs/{_quote(name)}",
        username,
        {'sysargs': [str(arg) for arg in sysargs], 'properties': {}},
    )
    return success, message


def job_action(name: str, action: str, username: Optional[str]) -> SuccessTuple:
    """
    Ask the server to `start`, `stop`, `pause` or `restart` the job `name` as `username`.
    """
    if action == 'restart':
        from meerschaum.api.dash._support import get_job
        try:
            running = get_job(name).status in ('running', 'paused')
        except Exception:
            running = True
        if running:
            stopped = job_action(name, 'stop', username)
            if not stopped[0]:
                return stopped
        started = job_action(name, 'start', username)
        if not started[0]:
            return started
        return True, f"Restarted job '{name}'."
    if action not in ('start', 'stop', 'pause'):
        return False, f"Invalid action '{action}'."
    success, message, _ = _request('POST', f"/jobs/{_quote(name)}/{action}", username)
    return success, message


def delete_plugin(plugin: str, session_id: Optional[str]) -> SuccessTuple:
    """
    Ask the server to delete the published `plugin` (and its team grants) as the console
    session `session_id`'s user. The server checks ownership and answers as it does the CLI.
    """
    success, message, _ = _request(
        'DELETE',
        f"/plugins/{_quote(plugin)}",
        None,
        session_id=str(session_id or ''),
    )
    return success, message
