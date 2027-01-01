"""Sync performance on the selected instance, filtered by Pipe, Pipeline, and time window."""

from dash import html, dcc
import dash_bootstrap_components as dbc

from meerschaum.api.dash.components import build_icon, build_pages_navbar
from meerschaum.api.dash import performance, ui


def _label(text, control):
    """A filter's name, for screen readers: its value says what it filters."""
    return html.Label(text, htmlFor=control, className='visually-hidden')


def route(pathname=None, href=None):
    from meerschaum.api.dash.instances import page_instance
    selected = performance.selection(href)
    requested = selected['instance']
    instance, problem, _ = page_instance(requested)
    window = selected['window']
    return [
        build_pages_navbar(instance_keys=instance),
        dcc.Location(id='performance-location', refresh=False),
        dcc.Store(id='performance-instance', data=requested or instance),
        dcc.Interval(id='performance-interval', interval=30000, n_intervals=0),
        ### What `performance-body` lays out now (`performance.body_shape()`).
        ### (Empty, not left out: a page updated in place keeps the old value of a store without `data`.)
        dcc.Store(id='performance-shape', data=[]),
        ### What `performance-engine` lays out now (`performance.engine_shape()`).
        dcc.Store(id='performance-engine-shape', data=[]),
        ### A refresh's update of the mounted parts, graphs and breakdowns, by key.
        dcc.Store(id='performance-live-data', data={}),
        ### Counts the changes of theme (`assets/performance.js`): the charts are drawn again.
        dcc.Store(id='performance-theme', data=0),
        ui.page('Performance', [
            dbc.Alert(problem, color='danger') if problem else None,
            ui.filters(
                html.Div([_label('Time window', 'performance-window'), dbc.Select(
                    id='performance-window', value=window,
                    options=[{'label': label, 'value': value} for value, label in performance.WINDOWS])]),
                html.Div([_label('Pipe', 'performance-pipe'), dcc.Dropdown(
                    id='performance-pipe', value=selected['pipe'],
                    options=performance.filter_options(value=selected['pipe']),
                    placeholder='All pipes', clearable=True)]),
                html.Div([_label('Pipeline', 'performance-pipeline'), dcc.Dropdown(
                    id='performance-pipeline', value=selected['pipeline'],
                    options=performance.filter_options(value=selected['pipeline'], kind='Pipeline'),
                    placeholder='All Pipelines', clearable=True)]),
                className='performance-filters',
            ),
            html.Div(html.Div(dbc.Spinner(size='sm'), className='performance-loading', role='status',
                              **{'aria-label': 'Loading performance'}), id='performance-body'),
            html.Nav([_label('Rows per page', 'performance-history-page-size'),
                dbc.Select(id='performance-history-page-size', value='10',
                           options=[{'label': f'{n} per page', 'value': str(n)} for n in (10, 25, 50)]),
                dbc.Pagination(
                id='performance-history-page', active_page=1, max_value=1,
                first_last=True, previous_next=True, fully_expanded=False, size='sm')],
                id='performance-history-controls', hidden=True,
                **{'aria-label': 'Sync history pages'}),
            html.Section(html.H2('Engine', id='performance-engine-heading', className='mrsm-section-title'),
                         id='performance-engine', className='mrsm-section performance-engine',
                         **{'aria-labelledby': 'performance-engine-heading'}),
        ], actions=[
            html.Span('Refreshing…', id='performance-refresh-status', role='status',
                      className='performance-refresh-status'),
            dbc.Button([build_icon('refresh'), ' Refresh'], id='performance-refresh', color='secondary'),
        ], id='performance-page', class_name='performance-page'),
    ]
