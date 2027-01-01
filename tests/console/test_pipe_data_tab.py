"""A pipe page's Data tab in Chromium: the chart, the filters, the rows and the shared URL."""

import pytest

from tests.console._page_interactions import _errors, _wait_text

pytestmark = pytest.mark.console

PIPE = '/dash/pipes/w7data/w7orders?instance=sql:w7console'
SETUP = """
from datetime import datetime, timedelta, timezone
import meerschaum as mrsm
pipe = mrsm.Pipe('w7data', 'w7orders', instance='sql:w7console', columns={'datetime': 'ts', 'id': 'order'})
if not pipe.exists():
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    success, message = pipe.sync([
        {'ts': start + timedelta(minutes=17 * i), 'order': i, 'total': float(i % 50), 'status': ('paid', 'void')[i % 2]}
        for i in range(900)
    ])
    assert success, message
"""


def _drawn(page) -> list:
    """The traces of the chart, once it has some."""
    page.wait_for_function(
        "() => { const plot = document.querySelector('#pipe-data-graph .js-plotly-plot');"
        " return plot && plot.data && plot.data.length && plot.data[0].x.length; }", timeout=30000,
    )
    return page.evaluate(
        "() => document.querySelector('#pipe-data-graph .js-plotly-plot').data"
        ".map(trace => [trace.name, trace.x.length, (trace.line || trace.marker).color])"
    )


@pytest.mark.smoke
def test_the_data_tab_draws_filters_pages_and_keeps_its_view_in_the_url(server, tab):
    result = server.python(SETUP)
    assert result.returncode == 0, result.stderr[-2000:]
    page, plotly = tab.page, []
    page.on('request', lambda request: plotly.append(request.url) if 'plotly' in request.url else None)
    tab.login()
    tab.goto(PIPE, '#pipe-overview')
    assert plotly == []
    page.click('#pipe-detail-tabs .nav-link:text-is("Data")')

    ### With no clicks: the newest rows as a line over a range that holds them.
    first = _drawn(page)
    assert plotly and len(first) == 1 and first[0][1] > 10
    _wait_text(page, '#pipe-data-summary', '1–50 of 593')
    assert page.input_value('#pipe-data-range') == 'week'

    page.click('#pipe-data-filter-menu > summary')
    page.select_option('#pipe-data-filter-column', 'status')
    page.fill('#pipe-data-filter-value', 'paid')
    page.keyboard.press('Enter')
    _wait_text(page, '#pipe-data-chips', 'status is paid')
    page.wait_for_function("!document.getElementById('pipe-data-table').textContent.includes('void')", timeout=30000)
    page.click('#pipe-data-table button[data-sort="total"]')
    page.wait_for_selector('#pipe-data-table th[aria-sort="descending"] button[data-sort="total"]')
    page.click('#pipe-data-next')
    _wait_text(page, '#pipe-data-summary', '51–100 of')
    summary = page.inner_text('#pipe-data-summary')

    ### Another tab leaves the view out of the URL, and Data brings it back.
    shared = page.url[len(server.base_url):]
    for part in ('range=week', 'sort=-total', 'page=2', 'params='):
        assert part in shared, shared
    page.click('#pipe-detail-tabs .nav-link:text-is("Overview")')
    page.wait_for_function("!location.search.includes('range=')", timeout=30000)
    page.click('#pipe-detail-tabs .nav-link:text-is("Data")')
    _wait_text(page, '#pipe-data-summary', summary)
    ### The link opens the same view.
    tab.goto(shared, '#pipe-data-table table')
    _wait_text(page, '#pipe-data-summary', summary)
    _wait_text(page, '#pipe-data-chips', 'status is paid')

    ### Custom starts from the range drawn; the theme repaints the chart.
    _drawn(page)
    page.select_option('#pipe-data-range', 'custom')
    page.wait_for_function("document.getElementById('pipe-data-begin').value.startsWith('2026-01-')", timeout=30000)
    before = _drawn(page)[0][2]
    page.evaluate("mrsmTheme.set(mrsmTheme.resolved() === 'dark' ? 'light' : 'dark')")
    page.wait_for_function(
        "before => document.querySelector('#pipe-data-graph .js-plotly-plot').data[0].line.color !== before",
        arg=before, timeout=30000,
    )
    ### Removing the filter shows every status again; Escape closes a menu.
    page.click('[data-remove-filter="status"]')
    _wait_text(page, '#pipe-data-table', 'void')
    page.click('#pipe-data-columns-menu > summary')
    page.keyboard.press('Escape')
    assert page.locator('.pipe-data-menu[open]').count() == 0
    assert _errors(tab) == [], _errors(tab)


STEPS = """
import meerschaum as mrsm
pipe = mrsm.Pipe('w7data', 'w7steps', instance='sql:w7console', columns={'datetime': 'n'}, dtypes={'n': 'int'})
success, message = pipe.sync([{'n': i, 'value': float(i % 7)} for i in range(400)])
assert success, message
"""
#: The data requests of the page; one drag is one read of each.
READS = ('pipe-data-chart-result.data', 'pipe-data-table.children')


def _drag(page, start: float, end: float) -> None:
    box = page.locator('#pipe-data-graph .nsewdrag').first.bounding_box()
    middle = box['y'] + box['height'] / 2
    page.mouse.move(box['x'] + box['width'] * start, middle)
    page.mouse.down()
    page.mouse.move(box['x'] + box['width'] * end, middle, steps=6)
    page.mouse.up()


def _scope(page) -> list:
    return page.evaluate("['range', 'begin', 'end'].map(name => document.getElementById('pipe-data-' + name).value)")


def test_a_drag_zooms_the_chart_the_rows_and_the_csv(server, tab):
    result = server.python(SETUP + STEPS)
    assert result.returncode == 0, result.stderr[-2000:]
    page, reads = tab.page, []

    def read(request):
        if '_dash-update-component' in request.url and request.method == 'POST':
            output = (request.post_data_json or {}).get('output', '')
            reads.extend(name for name in READS if name in output)

    tab.login()
    tab.goto(PIPE + '&tab=data', '#pipe-data-table table')
    _drawn(page)
    _wait_text(page, '#pipe-data-summary', '1–50 of 593')
    page.wait_for_load_state('networkidle')
    before = _scope(page)
    assert not page.locator('#pipe-data-zoom-out').is_visible()
    page.on('request', read)

    _drag(page, 0.3, 0.6)
    page.wait_for_function("document.getElementById('pipe-data-range').value === 'custom'", timeout=30000)
    page.wait_for_function("!document.getElementById('pipe-data-summary').textContent.endsWith('593')", timeout=30000)
    page.wait_for_timeout(1500)
    ### The redraw names a range too: it is not a drag, so nothing is read again.
    assert sorted(reads) == sorted(READS)
    zoomed, rows = _scope(page), int(page.inner_text('#pipe-data-summary').rpartition(' ')[2])
    assert before[1] != zoomed[1] < zoomed[2] and 100 < rows < 250
    assert 'range=custom' in page.url and 'begin=' in page.url and 'end=' in page.url
    with page.expect_download() as download:
        page.click('#pipe-data-download')
    with open(download.value.path(), encoding='utf-8') as file:
        assert len(file.read().splitlines()) == rows + 1

    ### A drag within it goes one step back, then to the range before.
    _drag(page, 0.2, 0.7)
    page.wait_for_function("begin => document.getElementById('pipe-data-begin').value !== begin", arg=zoomed[1], timeout=30000)
    page.click('#pipe-data-zoom-out')
    page.wait_for_function("begin => document.getElementById('pipe-data-begin').value === begin", arg=zoomed[1], timeout=30000)
    page.click('#pipe-data-zoom-out')
    _wait_text(page, '#pipe-data-summary', '1–50 of 593')
    assert _scope(page)[0] == before[0] == 'week'
    page.locator('#pipe-data-zoom-out').wait_for(state='hidden')

    ### An integer axis zooms to whole numbers.
    tab.goto('/dash/pipes/w7data/w7steps?instance=sql:w7console&tab=data&range=all', '#pipe-data-table table')
    _drawn(page)
    page.wait_for_load_state('networkidle')
    _drag(page, 0.25, 0.5)
    page.wait_for_function("document.getElementById('pipe-data-range').value === 'custom'", timeout=30000)
    _, begin, end = _scope(page)
    assert 80 <= int(begin) <= 120 and 180 <= int(end) <= 220
    assert _errors(tab) == [], _errors(tab)


def test_on_a_phone_runs_open_in_place_and_the_chart_lets_the_page_scroll(server, browser):
    from tests.console.conftest import Tab
    result = server.python(SETUP + """
from meerschaum.core.Pipeline._saved import save_pipeline
save_pipeline('w7-phone', ['sql:w7console|w7data|w7orders|None'], 'sql:w7console')
""")
    assert result.returncode == 0, result.stderr[-2000:]
    for target in (('pipelines', 'w7-phone'), ('pipes', '-c', 'w7data', '-m', 'w7orders')):
        server.mrsm('sync', *target, '-i', 'sql:w7console', '--nopretty')
    context = browser.new_context(viewport={'width': 375, 'height': 812}, has_touch=True, is_mobile=True)
    try:
        page = context.new_page()
        tab = Tab(page, server.base_url)
        tab.login()
        tab.goto(PIPE + '&tab=runs', '#pipe-runs-table')
        ### The strip scrolls to the open tab, here its last.
        page.wait_for_function("""() => {
            const tab = document.querySelector('.mrsm-page .nav-tabs .nav-link.active');
            const box = tab.getBoundingClientRect(), strip = tab.closest('.nav-tabs').getBoundingClientRect();
            return tab.innerText.trim() === 'Runs' && box.left >= strip.left && box.right <= strip.right + 1;
        }""", timeout=10000)
        links = page.locator('#pipe-runs-table a[data-run-id]')
        assert links.count() >= 1
        for index in range(links.count()):
            run = links.nth(index).get_attribute('data-run-id')
            links.nth(index).click()
            _wait_text(page, '#pipeline-run-title', run)
            assert f'run_id={run}' in page.url and page.locator('#pipe-runs-table tr[aria-current=true]').count() == 1
        ### Nothing passes the edge of the screen, and the times are level.
        assert page.evaluate('document.documentElement.scrollWidth - window.innerWidth') <= 0
        assert page.evaluate("""() => [...document.querySelectorAll('.mrsm-table-frame')]
            .filter(frame => frame.querySelector('.mrsm-table-list') && frame.scrollWidth > frame.clientWidth + 1).length""") == 0
        if page.locator('#pipelines-gantt').count():
            page.wait_for_selector('#pipelines-gantt .barlayer .point', state='attached', timeout=30000)
            ticks = page.evaluate("""() => [...document.querySelectorAll('#pipelines-gantt .xaxislayer-above text')]
                .map(tick => tick.getAttribute('transform') || '')""")
            assert ticks and all('rotate(' not in tick or 'rotate(0' in tick for tick in ticks), ticks

        tab.goto(PIPE + '&tab=data', '#pipe-data-table table')
        _drawn(page)
        before = _scope(page)
        page.evaluate("document.getElementById('pipe-data-graph').scrollIntoView({block: 'center'})")
        page.wait_for_timeout(300)
        box, top = page.locator('#pipe-data-graph').bounding_box(), page.evaluate('window.scrollY')
        x, y = box['x'] + box['width'] / 2, box['y'] + box['height'] / 2
        touch = context.new_cdp_session(page)
        send = lambda kind, *points: touch.send('Input.dispatchTouchEvent', {
            'type': kind, 'touchPoints': [{'x': x, 'y': point} for point in points]})
        send('touchStart', y)
        for step in range(1, 9):
            send('touchMove', y - 20 * step)
        send('touchEnd')
        page.wait_for_function('top => window.scrollY > top + 60', arg=top, timeout=10000)
        assert _scope(page) == before
        assert _errors(tab) == [], _errors(tab)
    finally:
        context.close()
