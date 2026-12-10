"""Badges and credential controls for a row on the Teams page."""
from typing import Any, Dict, List, Optional

import dash_bootstrap_components as dbc
from dash import html


def team_badges(team: Dict[str, Any]) -> List[Any]:
    """A team's settings at a glance: `isolated`, and its default instance."""
    attributes = team.get('attributes', None) or {}
    badges = []
    if attributes.get('isolated', False) and not team.get('builtin'):
        badges.append(dbc.Badge('isolated', color='warning', text_color='dark', class_name='ms-1'))
    if attributes.get('instance', None):
        badges.append(dbc.Badge(str(attributes['instance']), color='info', text_color='dark',
                                class_name='ms-1 team-instance-badge'))
    return badges


def team_secrets_button(team: Dict[str, Any], username: Optional[str]) -> Any:
    """Show the editor only to an eligible team's manager."""
    settings = team.get('attributes') or {}
    execution = settings.get('execution') or {}
    if (team['members'].get(username) != 'manager' or not settings.get('isolated')
        or not settings.get('plugins_write') or not isinstance(execution, dict)
        or execution.get('mode', 'host') != 'host'):
        return None
    return html.Button(
        'Secrets', className='dropdown-item', type='button',
        **{'data-team-secret-manager': team['name']},
    )
