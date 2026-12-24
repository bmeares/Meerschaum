"""A pipe page's Data tab in Chromium: the chart, the filters, the rows and the shared URL."""

import pytest

from tests.console.test_console import _errors, _wait_text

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
