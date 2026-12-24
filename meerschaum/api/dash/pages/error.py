#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Layouts for the error page and for a console page the viewer may not use.
"""

from meerschaum.api import endpoints
from meerschaum.api.dash import ui
import dash_bootstrap_components as dbc


def _notice(title, title_id):
    from meerschaum.api.dash.components import build_pages_navbar
    return [
        build_pages_navbar(),
        ui.html.Main(
            ui.empty_state(
                ui.html.Span(title, id=title_id),
                dbc.Button('Overview', href=endpoints['dash'], color='primary'),
                heading=True,
            ),
            className='mrsm-page',
        ),
    ]


def not_found(pathname=None, href=None):
    """An address the console does not serve."""
    return _notice('Page not found', 'page-not-found')


def not_available(pathname=None, href=None):
    """A console page the viewer's permissions do not include."""
    return _notice('This page is not available to your account', 'page-not-available')
