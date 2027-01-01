#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Pipes navbar and the connector, metric, location and tag dropdowns for a viewer's pipes.
"""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import connectors
from meerschaum.api.dash.components import build_logo_row, build_sign_out_button
from meerschaum.connectors import instance_types
from meerschaum.utils.misc import get_connector_labels
from meerschaum.utils.packages import attempt_import, import_dcc, import_html
from meerschaum.utils.typing import List, Optional

dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)


def build_pipes_dropdown_keys_row(
    connector_keys: List[str],
    metric_keys: List[str],
    location_keys: List[str],
    tags: List[str],
    pipes: List[mrsm.Pipe],
    instance_connector: mrsm.connectors.InstanceConnector,
) -> dbc.Row:
    """
    Return the dropdown keys row for the dedicated pipes page.
    """
    ck_alone = connector_keys and not any([str(x) for x in (tags + metric_keys + location_keys)])
    mk_alone = metric_keys and not any([str(x) for x in (connector_keys + tags + location_keys)])
    lk_alone = location_keys and not any([str(x) for x in (connector_keys + metric_keys + tags)])
    from meerschaum.api.dash import access
    viewer = access.current_viewer()
    all_keys = [
        (ck, mk, lk) for ck, mk, lk, _ in access.visible_registrations(viewer, instance_connector)
    ]
    pipes = access.visible_pipes(viewer, pipes)

    ck_options_source = (
        {keys_tuple[0] for keys_tuple in all_keys}
        if ck_alone
        else {p.connector_keys for p in pipes}
    )
    ck_options = sorted(ck_options_source.union(connector_keys))

    mk_options_source = (
        {keys_tuple[1] for keys_tuple in all_keys}
        if mk_alone
        else {p.metric_key for p in pipes}
    )
    mk_options = sorted(mk_options_source.union(metric_keys))

    lk_options_source = (
        {str(keys_tuple[2]) for keys_tuple in all_keys}
        if lk_alone
        else {str(p.location_key) for p in pipes}
    )
    lk_options = sorted(lk_options_source.union({str(lk) for lk in location_keys}))

    return dbc.Row(
        [
            dbc.Col(
                html.Div(
                    [
                        dcc.Dropdown(
                            id='pipes-connector-keys-dropdown',
                            options=ck_options,
                            value=[str(ck) for ck in connector_keys],
                            placeholder='Connectors',
                            multi=True,
                        ),
                    ],
                    className='dbc_dark',
                ),
                lg=4,
                md=12,
                sm=12,
            ),
            dbc.Col(
                html.Div(
                    [
                        dcc.Dropdown(
                            id='pipes-metric-keys-dropdown',
                            options=mk_options,
                            value=[str(mk) for mk in metric_keys],
                            placeholder='Metrics',
                            multi=True,
                        ),
                    ],
                    className='dbc_dark'
                ),
                lg=4,
                md=12,
                sm=12,
            ),
            dbc.Col(
                html.Div(
                    [
                        dcc.Dropdown(
                            id='pipes-location-keys-dropdown',
                            options=lk_options,
                            value=[str(lk) for lk in location_keys],
                            placeholder='Locations',
                            multi=True,
                        ),
                    ],
                    className='dbc_dark'
                ),
                lg=4,
                md=12,
                sm=12,
            ),
        ] ### end of filters row children
    )


def build_pipes_tags_dropdown(
    connector_keys: List[str],
    metric_keys: List[str],
    location_keys: List[str],
    tags: List[str],
    instance: str,
) -> dbc.Row:
    """
    Build the tags dropdown for the dedicated pipes page.
    """
    from meerschaum.api.dash import access
    viewer = access.current_viewer()

    def _visible_tags(**keys) -> List[str]:
        rows = access.visible_registrations(viewer, instance, **keys)
        return sorted({str(tag) for _, _, _, parameters in rows for tag in (parameters.get('tags') or [])})

    _tags_alone = tags and not any([str(x) for x in (connector_keys + metric_keys + location_keys)])
    _tags_pipes = _visible_tags(
        connector_keys=connector_keys,
        metric_keys=metric_keys,
        location_keys=location_keys,
        tags=tags,
    )

    _all_tags = _visible_tags() if _tags_alone else []

    tags_options = [
        str(tag)
        for tag in (_all_tags if _tags_alone else _tags_pipes)
    ]
    if tags:
        tags_options += [tag for tag in tags if tag not in tags_options]

    return dbc.Row(
        [
            dbc.Col(
                html.Div(
                    dcc.Dropdown(
                        id='pipes-tags-dropdown',
                        options=tags_options,
                        value=tags,
                        placeholder='Tags',
                        multi=True,
                        searchable=True,
                    ),
                    className="dbc_dark",
                    id="pipes-tags-dropdown-div",
                ),
                width=True,
            ),
            dbc.Col(
                dbc.Button(
                    "Clear all",
                    color='link',
                    size='sm',
                    style={'text-decoration': 'none'},
                    id='pipes-clear-all-button',
                ),
                width='auto',
            ),
        ],
        className='g-0',
        align='center',
    )


def build_pipes_navbar(instance_keys: Optional[str] = None, with_instance_select: bool = True):
    """
    Build the navbar from the selected instance keys, else the console's default instance.
    """
    instance_select = dbc.Select(
        id='pipes-instance-select',
        size='sm',
        value=instance_keys or connectors.default_instance_keys(),
        options=[
            {'label': (i[:32] + '…') if len(i) > 32 else i, 'value': i}
            for i in get_connector_labels(*instance_types)
        ],
        class_name='dbc_dark custom-select custom-select-sm instance-select',
    )
    instance_select_div_style = {} if with_instance_select else {'visibility': 'hidden'}
    instance_select_div = html.Div(instance_select, style=instance_select_div_style)
    return html.Div(
        [
            dbc.Navbar(
                dbc.Container(
                    [
                        build_logo_row(),
                        dbc.NavbarToggler(id="navbar-toggler", n_clicks=0),
                        dbc.Collapse(
                            dbc.Row(
                                [
                                    dbc.Col(instance_select_div, width='auto'),
                                    dbc.Col(build_sign_out_button(), width='auto'),
                                ],
                                className="g-0 ms-auto flex-nowrap mt-3 mt-md-0",
                                align='center',
                            ),
                            id='navbar-collapse',
                            is_open=False,
                            navbar=True,
                        ),
                    ]
                ),
                dark=True,
                color='dark'
            ),
        ],
        id='pages-navbar-div',
    )
