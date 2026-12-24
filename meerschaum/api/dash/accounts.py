#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""The card of the pages a visitor sees before signing in: login, first administrator, register."""

from __future__ import annotations

from meerschaum.api import endpoints, CHECK_UPDATE
from meerschaum.api.dash.ui import field
from meerschaum.utils.packages import import_html
from meerschaum.utils.typing import Any, List, Optional
html = import_html(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc


def build_account_card(title: str, children: List[Any], title_id: Optional[str] = None, **kwargs: Any) -> Any:
    """
    The one card of the pages a visitor sees (login, first administrator, registration): the logo,
    a title and `children`. The logo's size is set here, so nothing moves while it loads.
    """
    return html.Main(
        html.Div(
            [
                html.Img(src=endpoints['dash'] + '/assets/logo_500x500.png', width=72, height=72, alt=''),
                html.H1(title, className='account-title', **({'id': title_id} if title_id else {})),
            ] + children,
            className='mrsm-panel account-card',
            **kwargs
        ),
        className='account-page',
    )


def build_account_input(label: str, input_id: str, **kwargs: Any) -> Any:
    """A labelled field of an account card."""
    return field(label, dbc.Input(id=input_id, n_submit=0, **kwargs), input_id)
