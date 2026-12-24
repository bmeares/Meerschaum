#! /usr/bin/env python3
# vim:fenc=utf-8

"""
Callbacks of a pipe page's Data tab (`pipe_data.py`, `pipe_rows.py`). The controls are read in
the browser (`assets/pipe_data.js`), which asks for a chart and a page of rows; each request is
checked here again: who asks, whether they may see this registered pipe, and every column named.
Also the run chosen in the Runs tab, whether the page's Runs and Definition tabs show, and where Lineage opens.
"""

from typing import Any, Dict, Optional

from dash import dcc, no_update
from dash.dependencies import ClientsideFunction, Input, Output, State
from dash.exceptions import PreventUpdate
import dash_bootstrap_components as dbc

import meerschaum as mrsm
from meerschaum.api.dash import access, pipe_data, pipe_facts, pipe_rows, ui


def readable_pipe(meta: Optional[Dict[str, Any]], session_data: Optional[Dict[str, Any]]) -> mrsm.Pipe:
    """
    The pipe whose rows the session's viewer may read: one they may see, on an instance the API
    allows, and registered.
    """
    viewer = access.resolve_viewer(session_data)
    if not viewer.can_read_pipes:
        raise PreventUpdate
    pipe = access.visible_pipe_from_meta(meta, viewer=viewer)
    if pipe is None or pipe_facts.registration(pipe)[0] is not True:
        raise PreventUpdate
    return pipe


def _problem(pipe: mrsm.Pipe, error: Exception) -> Any:
    text = str(error) if isinstance(error, ValueError) else pipe_facts.read_error(pipe, error)
    return dbc.Alert(text, color='danger', className='pipes-read-error')


def load_pipe_data_chart(query, meta, session_data):
    """The chart's figure and the range it draws."""
    if not query:
        raise PreventUpdate
    pipe = readable_pipe(meta, session_data)
    try:
        return pipe_data.read_chart(pipe, query), []
    except Exception as e:
        return {'figure': None, 'rows': 0, 'cut': False, 'failed': True}, _problem(pipe, e)


def load_pipe_data_table(query, meta, session_data):
    """One page of rows."""
    if not query:
        raise PreventUpdate
    pipe = readable_pipe(meta, session_data)
    try:
        table = pipe_rows.read_table(pipe, query)
    except Exception as e:
        return '', _problem(pipe, e), '', True, True
    if not table['docs']:
        return '', ui.empty_state('No rows match'), '', table['page'] <= 1, True
    exact = pipe_rows.count_rows(pipe, query, table['facts']) if table['total'] is None else None
    return (
        pipe_rows.table_html(table), [], pipe_rows.summary_text(table, exact),
        table['page'] <= 1, not table['more'],
    )


def download_pipe_data(clicks, query, meta, session_data):
    """The rows the table shows, all pages of them, as a CSV; and what the caps left out of it."""
    ### Dash also runs this when the tab arrives, with the new button's `n_clicks`.
    if isinstance(clicks, bool) or not isinstance(clicks, int) or clicks < 1 or not query:
        raise PreventUpdate
    pipe = readable_pipe(meta, session_data)
    try:
        csv = pipe_rows.read_csv(pipe, query)
    except Exception as e:
        return no_update, _problem(pipe, e)
    notice = dbc.Alert(csv['notice'], color='warning', dismissable=True) if csv['notice'] else []
    return dcc.send_string(csv['content'], csv['filename']), notice


def load_pipe_run(run_id, meta, session_data):
    """The run chosen in the Runs tab: its timeline and its pipes, those the viewer may see named."""
    from meerschaum.api.dash import engine, pipeline_runs
    if not run_id or not isinstance(run_id, str):
        raise PreventUpdate
    pipe = readable_pipe(meta, session_data)
    try:
        detail = engine.get_run_detail(
            pipe.instance_connector, run_id, viewer=access.resolve_viewer(session_data),
        )
    except Exception as e:
        return _problem(pipe, e)
    ref = access.pipe_ref(pipe.instance_keys, pipe.connector_keys, pipe.metric_key, pipe.location_key)
    ### The address names the run: one without this pipe is not among its runs.
    if not detail or all(node.get('pipe_ref') != ref for node in detail.get('nodes') or []):
        return ui.empty_state('This run is not available')
    return pipeline_runs.build_gantt_children(detail)


def show_runs_tab(meta, session_data):
    """Runs appears only on instances that keep engine runs."""
    pipe = readable_pipe(meta, session_data)
    return {} if pipe_facts.runs_available(pipe.instance_connector) else {'display': 'none'}


def show_definition_tab(meta, edit, active_tab, session_data):
    """
    Definition appears for a pipe that has one, in Edit mode, where it can be written, and while
    it is the tab shown.
    """
    pipe = readable_pipe(meta, session_data)
    if edit or active_tab == 'definition':
        return {}
    try:
        defined = any(pipe_facts.definition_of(pipe).values())
    except Exception:
        ### The tab itself says what could not be read.
        defined = True
    return {} if defined else {'display': 'none'}


def register_callbacks(app: Any) -> None:
    """Register the Data tab's callbacks on `app` once."""
    if getattr(app, '_mrsm_pipe_data_registered', False):
        return
    setattr(app, '_mrsm_pipe_data_registered', True)

    app.callback(
        Output('pipe-data-chart-result', 'data'),
        Output('pipe-data-chart-alert', 'children'),
        Input('pipe-data-chart-query', 'data'),
        State('pipe-detail-meta', 'data'),
        State('session-store', 'data'),
        prevent_initial_call=True,
    )(load_pipe_data_chart)

    app.callback(
        Output('pipe-data-table', 'children'),
        Output('pipe-data-table-alert', 'children'),
        Output('pipe-data-summary', 'children'),
        Output('pipe-data-previous', 'disabled'),
        Output('pipe-data-next', 'disabled'),
        Input('pipe-data-table-query', 'data'),
        State('pipe-detail-meta', 'data'),
        State('session-store', 'data'),
        prevent_initial_call=True,
    )(load_pipe_data_table)

    app.callback(
        Output('pipe-data-csv', 'data'),
        Output('pipe-data-download-alert', 'children'),
        Input('pipe-data-download', 'n_clicks'),
        State('pipe-data-table-query', 'data'),
        State('pipe-detail-meta', 'data'),
        State('session-store', 'data'),
        prevent_initial_call=True,
        running=[(Output('pipe-data-download', 'disabled'), True, False)],
    )(download_pipe_data)

    ### One reader of the controls: it writes both queries, the view (kept across tabs and in the
    ### URL) and whether Begin and End show.
    app.clientside_callback(
        ClientsideFunction('mrsmPipeData', 'collect'),
        Output('pipe-data-chart-query', 'data'),
        Output('pipe-data-table-query', 'data'),
        Output('pipe-data-custom', 'hidden'),
        Output('pipe-data-view', 'data'),
        Output('pipe-data-zoom-out', 'style'),
        Input('pipe-data-y', 'value', allow_optional=True),
        Input('pipe-data-split', 'value', allow_optional=True),
        Input('pipe-data-agg', 'value', allow_optional=True),
        Input('pipe-data-kind', 'value', allow_optional=True),
        Input('pipe-data-range', 'value', allow_optional=True),
        Input('pipe-data-begin', 'value', allow_optional=True),
        Input('pipe-data-end', 'value', allow_optional=True),
        Input('pipe-data-params', 'data'),
        Input('pipe-data-columns', 'value'),
        Input('pipe-data-sort', 'data'),
        Input('pipe-data-page', 'data'),
        State('pipe-data-chart-query', 'data'),
        State('pipe-data-table-query', 'data'),
    )

    ### A drag across the chart is a Custom range, and Zoom out is the range before it: the three
    ### controls change together, so the rows are read once.
    app.clientside_callback(
        ClientsideFunction('mrsmPipeData', 'zoom'),
        Output('pipe-data-range', 'value'),
        Output('pipe-data-begin', 'value'),
        Output('pipe-data-end', 'value'),
        Input('pipe-data-graph', 'relayoutData'),
        Input('pipe-data-zoom-out', 'n_clicks'),
        prevent_initial_call=True,
    )

    ### The filters as chips and as the JSON of the Filter menu.
    app.clientside_callback(
        ClientsideFunction('mrsmPipeData', 'chips'),
        Output('pipe-data-chips', 'children'),
        Output('pipe-data-params-text', 'value'),
        Output('pipe-data-filter-error', 'children'),
        Input('pipe-data-params', 'data'),
    )

    ### The figure's colors are tokens: painted again when the theme changes (`pipe-data-theme`).
    app.clientside_callback(
        ClientsideFunction('mrsmPipeData', 'paint'),
        Output('pipe-data-graph', 'figure'),
        Output('pipe-data-drawn', 'children'),
        Output('pipe-data-chart', 'data-panels'),
        Input('pipe-data-chart-result', 'data'),
        Input('pipe-data-theme', 'data'),
        prevent_initial_call=True,
    )

    app.clientside_callback(
        ClientsideFunction('mrsmPipeData', 'turn'),
        Output('pipe-data-page', 'data'),
        Input('pipe-data-previous', 'n_clicks'),
        Input('pipe-data-next', 'n_clicks'),
        State('pipe-data-table-query', 'data'),
        prevent_initial_call=True,
    )

    ### The run chosen (or the URL's, `?tab=runs&run_id=`), marked in the table and shown under it.
    app.clientside_callback(
        ClientsideFunction('mrsmPipeData', 'openedRun'),
        Output('pipe-run-selected', 'data'),
        Input('pipe-runs-table', 'id'),
    )
    app.clientside_callback(
        ClientsideFunction('mrsmPipeData', 'markRun'),
        Output('pipe-runs-table', 'data-run'),
        Input('pipe-run-selected', 'data'),
    )
    app.callback(
        Output('pipe-run-detail', 'children'),
        Input('pipe-run-selected', 'data'),
        State('pipe-detail-meta', 'data'),
        State('session-store', 'data'),
        prevent_initial_call=True,
    )(load_pipe_run)
    app.clientside_callback(
        ClientsideFunction('mrsmPipeData', 'showRun'),
        Output('pipe-run-detail', 'data-shown'),
        Input('pipe-run-detail', 'children'),
        prevent_initial_call=True,
    )
    app.clientside_callback(
        ClientsideFunction('mrsmPipeData', 'leaveRuns'),
        Output('pipe-detail-dummy', 'title'),
        Input('pipe-detail-tabs', 'active_tab'),
    )

    app.callback(
        Output('pipe-detail-tab-runs', 'tab_style'),
        Input('pipe-detail-meta', 'data'),
        State('session-store', 'data'),
    )(show_runs_tab)

    app.callback(
        Output('pipe-detail-tab-definition', 'tab_style'),
        Input('pipe-detail-meta', 'data'),
        Input('pipe-detail-edit', 'data'),
        State('pipe-detail-tabs', 'active_tab'),
        State('session-store', 'data'),
    )(show_definition_tab)

    ### A graph larger than its frame opens on this pipe.
    app.clientside_callback(
        """
        function(id) {
            let tries = 30;
            const center = () => {
                const frame = document.getElementById(id);
                const item = frame && frame.querySelector('.pipe-lineage-this');
                if (item) {
                    frame.scrollTop = item.offsetTop - (frame.clientHeight - item.offsetHeight) / 2;
                    frame.scrollLeft = item.offsetLeft - (frame.clientWidth - item.offsetWidth) / 2;
                } else if (tries-- > 0) window.setTimeout(center, 50);
            };
            center();
            return 'true';
        }
        """,
        Output('pipe-lineage', 'data-opened'),
        Input('pipe-lineage', 'id'),
    )
