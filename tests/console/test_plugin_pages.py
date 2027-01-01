"""Plugin pages in Chromium, including figures, maps, callbacks, routes and shared sessions."""

import pytest

from tests.console._page_interactions import _errors, _wait_text
from tests.console.conftest import USERNAME, PASSWORD, Tab

pytestmark = pytest.mark.console

#: The figure both `w7_pyfig` (Python) and `w7_native_fig` (Rust) emit.
FIGURE = {
    'data': [{'type': 'bar', 'x': ['a', 'b', 'c'], 'y': [3, 1, 2], 'name': 'w7'}],
    'layout': {'title': {'text': 'W7 figure'}},
}


def _frame(page, selector: str = 'iframe.mrsm-contract-frame'):
    """The frame of a page-contract page (an iframe of the host's `/_pages/<path>?frame=1`)."""
    page.wait_for_selector(selector, timeout=30000)
    frame = page.query_selector(selector).content_frame()
    assert frame is not None
    return frame


def test_page_contract_page_renders_a_figure_in_its_frame(server, tab):
    tab.login()
    tab.goto('/dash/w7-figure')
    frame = _frame(tab.page)
    frame.wait_for_selector('#w7-figure[data-rendered=true]')
    figure = frame.eval_on_selector('#w7-figure', 'el => ({data: el.data, layout: el.layout})')
    assert _strip(figure) == FIGURE
    assert frame.locator('#w7-figure .trace.bars .point').count() == 3
    assert frame.locator('h2:has-text("W7 Python page")').is_visible()
    ### The console's navbar stays around the page.
    assert tab.page.locator('#pages-navbar-div #logo-img').count() == 1

    ### HTMX: a page element requests a plugin API route and swaps the fragment.
    frame.click('#w7-load')
    frame.wait_for_selector('#w7-fragment')
    assert 'Fragment from a Python plugin route' in frame.inner_text('#w7-slot')
    assert _errors(tab) == [], _errors(tab)


def _strip(figure: dict) -> dict:
    ### Plotly adds defaults (uid, xaxis ranges, ...) to what `newPlot` keeps; compare the
    ### parts the plugin sent.
    data = [
        {k: v for k, v in trace.items() if k in ('type', 'x', 'y', 'name')}
        for trace in figure['data']
    ]
    return {'data': data, 'layout': {'title': {'text': figure['layout']['title']['text']}}}


def _rendered_figure(frame, selector: str = '#w7-figure'):
    frame.wait_for_selector(f"{selector}[data-rendered=true]")
    return frame.eval_on_selector(selector, 'el => ({data: el.data, layout: el.layout})')


@pytest.mark.smoke
def test_native_page_renders_the_same_figure(server, tab):
    if not server.native_built:
        from tests._binary import skip_or_fail
        skip_or_fail(f"The native plugin was not built: {(server.root / 'native_build.log').read_text()[-800:]}")
    tab.login()
    tab.goto('/dash/w7-figure')
    python_figure = _rendered_figure(_frame(tab.page))
    tab.goto('/dash/w7-native-figure')
    frame = _frame(tab.page)
    rust_figure = _rendered_figure(frame)
    assert frame.locator('h2:has-text("W7 Rust page")').is_visible()
    assert frame.locator('#w7-figure .trace.bars .point').count() == 3
    assert rust_figure == python_figure
    assert _strip(rust_figure) == FIGURE
    assert _errors(tab) == [], _errors(tab)


def _mount(frame, attribute: str, spec: dict, element_id: str, extra_style: str = '') -> None:
    ### Add a page-contract element the way an HTMX swap does, then let the page draw it.
    frame.evaluate(
        """([attribute, spec, id, style]) => {
            const el = document.createElement('div');
            el.id = id;
            el.style.cssText = 'width:420px;height:300px;' + style;
            el.setAttribute(attribute, JSON.stringify(spec));
            document.querySelector('main').append(el);
            document.body.dispatchEvent(new Event('htmx:afterSwap', {bubbles: true}));
        }""",
        [attribute, spec, element_id, extra_style],
    )


#: A figure as plotly.js 2 / plotly.py 5 wrote it: string titles, `titlefont`, a mapbox trace.
LEGACY_FIGURE = {
    'data': [
        {'type': 'bar', 'x': ['a', 'b'], 'y': [1, 2], 'name': 'bars'},
    ],
    'layout': {
        'title': 'Legacy title',
        'xaxis': {'title': 'Legacy x', 'titlefont': {'size': 18}},
        'yaxis': {'title': {'text': 'Already current'}},
    },
}
LEGACY_MAP_FIGURE = {
    'data': [{'type': 'scattermapbox', 'lat': [10], 'lon': [20], 'mode': 'markers'}],
    'layout': {'title': 'Legacy map', 'mapbox': {'style': 'white-bg', 'zoom': 2}},
}


def test_legacy_plotly_figures_are_rewritten_for_plotly_4(server, tab):
    tab.login()
    tab.goto('/dash/w7-figure')
    frame = _frame(tab.page)
    _rendered_figure(frame)
    _mount(frame, 'data-mrsm-figure', LEGACY_FIGURE, 'legacy-bars')
    figure = _rendered_figure(frame, '#legacy-bars')
    assert figure['layout']['title']['text'] == 'Legacy title'
    assert figure['layout']['xaxis']['title']['text'] == 'Legacy x'
    assert figure['layout']['xaxis']['title']['font']['size'] == 18
    assert 'titlefont' not in figure['layout']['xaxis']
    assert figure['layout']['yaxis']['title']['text'] == 'Already current'
    assert frame.locator('#legacy-bars .trace.bars .point').count() == 2

    ### A mapbox trace becomes the maplibre-based `scattermap`; the `mapbox` subplot becomes `map`.
    _mount(frame, 'data-mrsm-figure', LEGACY_MAP_FIGURE, 'legacy-map')
    figure = _rendered_figure(frame, '#legacy-map')
    assert figure['data'][0]['type'] == 'scattermap'
    assert 'mapbox' not in figure['layout'] and figure['layout']['map']['zoom'] == 2
    assert figure['layout']['title']['text'] == 'Legacy map'
    assert _errors(tab) == [], _errors(tab)


def test_plotly_figures_have_no_cloud_button_unless_they_ask(server, tab):
    tab.login()
    tab.goto('/dash/w7-figure')
    frame = _frame(tab.page)
    _rendered_figure(frame)
    frame.hover('#w7-figure')
    assert frame.locator('#w7-figure .modebar-btn').count() > 0
    assert frame.locator('#w7-figure .modebar-btn[data-title="Share chart..."]').count() == 0
    optin = dict(FIGURE, config={'showSendToCloud': True, 'displayModeBar': True})
    _mount(frame, 'data-mrsm-figure', optin, 'cloud-optin')
    _rendered_figure(frame, '#cloud-optin')
    assert frame.locator('#cloud-optin .modebar-btn[data-title="Share chart..."]').count() == 1


def test_maps_load_maplibre_on_demand_and_render(server, tab):
    requested = []
    tab.page.on('request', lambda r: requested.append(r.url.rsplit('/', 1)[-1].split('?')[0]))
    tab.login()
    tab.goto('/dash/w7-figure')
    frame = _frame(tab.page)
    _rendered_figure(frame)
    ### MapLibre is an ES module (and a module worker): a page without a map never fetches it.
    assert 'maplibre-gl.mjs' not in requested and 'maplibre-gl-worker.mjs' not in requested

    geojson = {
        'type': 'FeatureCollection',
        'features': [
            {'type': 'Feature', 'properties': {}, 'geometry': {'type': 'Point', 'coordinates': [-82.4, 34.85]}},
        ],
    }
    with tab.page.expect_response(lambda r: r.url.split('?')[0].endswith('/maplibre-gl-worker.mjs')) as worker:
        _mount(frame, 'data-mrsm-map', dict(geojson, center=[-82.4, 34.85], zoom=6), 'geo-map')
        frame.wait_for_selector('#geo-map[data-rendered=true]')
    assert worker.value.status == 200
    assert 'javascript' in worker.value.headers['content-type']
    frame.wait_for_selector('#geo-map canvas.maplibregl-canvas')
    assert frame.locator('#geo-map .maplibregl-ctrl-zoom-in').count() == 1

    ### A layer spec: any style document (here one with no network sources).
    style = {
        'version': 8, 'sources': {},
        'layers': [{'id': 'bg', 'type': 'background', 'paint': {'background-color': '#dde7ee'}}],
    }
    _mount(frame, 'data-mrsm-map', {'style': style, 'center': [0, 0], 'zoom': 2}, 'style-map')
    frame.wait_for_selector('#style-map[data-rendered=true]')
    frame.wait_for_selector('#style-map canvas.maplibregl-canvas')
    assert 'Map could not be displayed' not in frame.inner_text('main')
    assert requested.count('maplibre-gl.mjs') == 1
    assert _errors(tab) == [], _errors(tab)


@pytest.mark.smoke
def test_plugin_dash_page_fires_a_callback_on_the_core_app(server, tab):
    tab.login()
    tab.goto('/dash/w7-dash', '#w7-dash-title')
    ### The core stores are the console's: `session-store` carries the login.
    _wait_text(tab.page, '#w7-session', 'session: active')
    tab.page.click('#w7-btn')
    _wait_text(tab.page, '#w7-out', 'clicked 1')
    tab.page.click('#w7-btn')
    _wait_text(tab.page, '#w7-out', 'clicked 2')
    ### The page has the console's navbar.
    assert tab.page.locator('#pages-navbar-div #logo-img').count() == 1
    assert _errors(tab) == [], _errors(tab)


def test_rc1_plugin_paths_redirect_to_the_v4_paths(server, tab):
    tab.login()
    response = tab.page.request.get(f"{server.base_url}/dash/w7_dashapp/w7-dash?x=1", max_redirects=0)
    assert response.status in (302, 307), response.status
    assert response.headers['location'] == '/dash/w7-dash?x=1'
    tab.page.goto(f"{server.base_url}/dash/w7_dashapp/w7-dash?x=1")
    tab.page.wait_for_selector('#w7-dash-title')
    assert tab.page.url == f"{server.base_url}/dash/w7-dash?x=1"


def test_session_is_shared_by_console_and_api_plugin(server, context):
    anonymous = Tab(context.new_page(), server.base_url)
    response = anonymous.page.request.get(f"{server.base_url}/w7/session")
    assert response.json() == {'active': False, 'username': None}
    ### A page that needs a login is the login page for an anonymous visitor.
    anonymous.goto('/dash/w7-dash', '#username-input')

    tab = Tab(context.new_page(), server.base_url)
    tab.login()
    ### The API plugin route (served by the Python host) reads the console's session.
    response = tab.page.request.get(f"{server.base_url}/w7/session")
    assert response.json() == {'active': True, 'username': USERNAME}
    tab.goto('/dash/w7-dash', '#w7-dash-title')
    _wait_text(tab.page, '#w7-session', 'session: active')
    ### Logging out in the console ends it everywhere.
    tab.page.click('#sign-out-button')
    tab.page.wait_for_selector('#username-input')
    assert tab.page.request.get(f"{server.base_url}/w7/session").json()['active'] is False
    tab.goto('/dash/w7-dash', '#username-input')


def test_plugins_page_lists_hosted_plugins(server, tab):
    tab.login()
    ### The Installed tab: the plugins on the server.
    tab.goto('/dash/plugins', '#installed-plugins-table')
    _wait_text(tab.page, '#installed-plugins-table', 'w7_pyfig')
    _wait_text(tab.page, '#installed-plugins-table', 'w7_dashapp')
    ### The Repository tab: the plugins published to this API (a table, or the empty state).
    tab.page.click('#plugins-tabs .nav-link:text-is("Repository")')
    tab.page.wait_for_selector('#plugins-content-div .mrsm-empty, #repository-plugins-table')
    assert _errors(tab) == [], _errors(tab)


def test_dash_route_group_hides_console_pages_only(gated_server, context):
    base = gated_server.base_url
    tab = Tab(context.new_page(), base)
    ### The login page is always served so plugin pages requiring a login keep an entrypoint.
    tab.goto('/dash/login', '#username-input')
    tab.goto('/dash', '#username-input')
    tab.page.fill('#username-input', USERNAME)
    tab.page.fill('#password-input', PASSWORD)
    tab.page.click('#login-button')
    tab.page.wait_for_selector('#logo-img, #page-not-found', timeout=30000)
    ### The console's own pages are gone (v4's error page); other route groups keep working.
    for hidden in ('/dash/pipes', '/dash/jobs', '/dash/users', '/dash/tokens'):
        tab.goto(hidden, '#page-not-found')
    ### Plugin pages are always served.
    tab.goto('/dash/w7-figure')
    _rendered_figure(_frame(tab.page))
    assert tab.page.request.get(f"{base}/version").status == 200
