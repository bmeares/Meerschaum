"""Resolve a fresh viewer and check administrator rights for the Users and Teams dialogs."""

from __future__ import annotations

from meerschaum.api.dash import access
from meerschaum.api.dash.components import alert_from_success_tuple


def fresh_viewer(session_store_data) -> access.Viewer:
    """Resolve the callback's viewer with the current team selection."""
    return access.resolve_viewer(session_store_data, fresh=True)


def is_admin(who: access.Viewer) -> bool:
    return bool(who.no_auth or (who.signed_in and who.is_admin))


def admin_or_refusal(session_store_data):
    """The viewer when they are an administrator, else the alert of a refusal."""
    who = fresh_viewer(session_store_data)
    if not is_admin(who):
        return None, alert_from_success_tuple((False, "Only administrators can change users."))
    return who, None
