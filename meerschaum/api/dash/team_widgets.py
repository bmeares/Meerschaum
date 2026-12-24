"""The credential control of a row on the Teams page."""
from typing import Any, Dict, Optional

from dash import html


def team_secrets_button(team: Dict[str, Any], username: Optional[str]) -> Any:
    """Show the editor only to an eligible team's manager."""
    settings = team.get('attributes') or {}
    if team['members'].get(username) != 'manager' or not settings.get('isolated'):
        return None
    return html.Button(
        'Secrets', className='dropdown-item', type='button',
        **{'data-team-secret-manager': team['name']},
    )
