"""Check Pipeline page access, changes to a saved definition, and permissions on all members."""

from __future__ import annotations

from dash.exceptions import PreventUpdate

from meerschaum.api.dash import access


def require_session(data):
    """A Pipeline's page is for viewers who may read pipes (`pipes:read`)."""
    if not access.resolve_viewer(data).can_read_pipes:
        raise PreventUpdate


def viewer_of(session):
    return access.resolve_viewer(session)


def require_pipeline_rights(session, name, instance, permission='pipes:write'):
    """
    Raise `PermissionError` unless the viewer may change the saved Pipeline `name` (its
    registry pipe's access) within `permission`.
    """
    viewer = viewer_of(session)
    if viewer.no_auth or viewer.is_admin:
        return viewer
    parameters = access.pipeline_registry_parameters(name, instance)
    if not parameters or not access.can_see_pipe(viewer, parameters, instance=instance):
        raise PermissionError(f"Pipeline '{name}' is not available.")
    if not access.can_edit_pipe(viewer, parameters, permission, instance=instance):
        raise PermissionError(f"You may not change Pipeline('{name}').")
    return viewer


def require_members_rights(session, name, instance, permission):
    """Raise `PermissionError` unless the viewer may `permission` every member of a Pipeline."""
    viewer = viewer_of(session)
    if viewer.no_auth or viewer.is_admin:
        return viewer
    if not viewer.can(permission):
        raise PermissionError(f"Your account may not do this (`{permission}`).")
    allowed, reason = access.may_sync_pipeline(viewer, name, instance)
    if not allowed:
        raise PermissionError(reason)
    return viewer
