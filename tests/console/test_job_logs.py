"""Starting and deleting jobs, following live logs and viewing logs on the Jobs page."""

import time

import pytest

from tests.console._page_interactions import _errors, _wait_text

pytestmark = pytest.mark.console


def test_jobs_page_starts_and_deletes_a_job(server, tab):
    started = server.mrsm('show', 'version', '-d', '--name', 'w7job', '--yes', '--nopretty')
    assert started.returncode == 0, started.stdout + started.stderr
    tab.login()
    tab.goto('/dash/jobs', '#jobs-table')
    row = tab.page.locator('#jobs-table tr.job-row:has(.job-name-link:text-is("w7job"))')
    row.wait_for()
    began = lambda: server.python(
        "from meerschaum.jobs import Job\n"
        "job = Job('w7job', executor_keys='local')\n"
        "print(job.began, job.status)"
    ).stdout.strip()
    first_began = began().rsplit(' ', 1)[0]
    ### Wait until the job really started again (a new `began`) and ended, or deleting it below
    ### would race the start.
    current = ''
    for attempt in range(4):
        row.locator('.job-row-button:text-is("Start")').click()
        deadline = time.time() + 20
        while time.time() < deadline:
            current = began()
            if current.rsplit(' ', 1)[0] != first_began and current.endswith('stopped'):
                break
            time.sleep(0.5)
        if current.rsplit(' ', 1)[0] != first_began:
            break
    assert current.rsplit(' ', 1)[0] != first_began and current.endswith('stopped'), current
    ### The row shows the job's status as of its last refresh (after the action, then every
    ### few seconds).
    tab.page.wait_for_function(
        "() => { const tr = [...document.querySelectorAll('#jobs-table tr.job-row')]"
        ".find(tr => tr.innerText.includes('w7job'));"
        " return tr && tr.classList.contains('job-group-stopped')"
        " && tr.querySelector('.job-status').innerText === 'Stopped'; }",
        timeout=30000,
    )
    row.locator('.job-row-menu-toggle').click()
    tab.page.click('.dropdown-menu.show .dropdown-item:text-is("Delete")')
    tab.page.wait_for_selector('.modal.show #jobs-delete-name-input', timeout=15000)
    ### Delete is enabled once the job's name is typed.
    assert tab.page.locator('.modal.show button:text-is("Delete")').is_disabled()
    tab.page.fill('.modal.show input', 'w7job')
    ### A job that is still winding down cannot be deleted yet: the modal stays open and says so,
    ### so confirm again (deleting is idempotent) before calling it a failure.
    for attempt in range(3):
        tab.page.click('.modal.show button:text-is("Delete")')
        try:
            tab.page.wait_for_selector('.modal.show', state='detached', timeout=15000)
            break
        except Exception:
            if attempt == 2:
                raise AssertionError(
                    f"The job was not deleted: {tab.page.locator('.modal.show').inner_text()!r}"
                )
            time.sleep(2)
    ### Gone from the server, then from the table.
    deadline = time.time() + 30
    while time.time() < deadline:
        listing = server.mrsm('show', 'jobs', '--nopretty')
        if 'w7job' not in listing.stdout:
            break
        time.sleep(1)
    assert 'w7job' not in listing.stdout
    tab.page.wait_for_function(
        "() => ![...document.querySelectorAll('#jobs-table tr.job-row')]"
        ".some(tr => tr.innerText.includes('w7job') && tr.offsetParent !== null)",
        timeout=30000,
    )
    tab.goto('/dash/jobs')
    tab.page.wait_for_load_state('networkidle')
    assert tab.page.locator('.job-name-link:text-is("w7job")').count() == 0
    assert _errors(tab) == [], _errors(tab)


def test_follow_logs_streams_a_running_job(server, tab):
    started = server.mrsm(
        'sync', 'pipes', '-i', 'sql:w7console', '--loop', '--min-seconds', '3',
        '-d', '--name', 'w7loop', '--yes', '--nopretty',
    )
    assert started.returncode == 0, started.stdout + started.stderr
    try:
        tab.login()
        card = tab.page.locator('.card:has(.card-title:has-text("w7loop"))').first
        ### The console lists the jobs at most every two seconds, and the CLI started this one.
        tab.click_until('#get-jobs-button', card)
        card.locator('.dropdown-toggle:has-text("Logs")').click()
        tab.page.click('.dropdown-menu.show .dropdown-item:text-is("Follow logs")')
        tab.page.wait_for_selector('#exec-div', state='visible')
        _wait_text(tab.page, '#exec-header', 'show logs w7loop')
        tab.page.wait_for_function(
            "document.querySelector('#exec-view').textContent.trim().length > 0", timeout=60000,
        )
        assert _errors(tab) == [], _errors(tab)
    finally:
        server.mrsm('stop', 'jobs', 'w7loop', '--nopretty')
        server.mrsm('delete', 'jobs', 'w7loop', '--yes', '--nopretty')


def test_jobs_page_tabs_and_logs_modal_follow_a_running_job(server, tab):
    started = server.mrsm(
        'sync', 'pipes', '-i', 'sql:w7console', '--loop', '--min-seconds', '1',
        '-d', '--name', 'w7view', '--yes', '--nopretty',
    )
    assert started.returncode == 0, started.stdout + started.stderr
    try:
        tab.login()
        ### `/dash/runs` is the Runs tab of the Jobs page.
        tab.goto('/dash/runs', '#jobs-page-tabs')
        tab.page.wait_for_selector('#jobs-page-tabs .nav-link.active:text-is("Runs")')
        tab.page.click('#jobs-page-tabs .nav-link:text-is("Jobs")')
        row = tab.page.locator('#jobs-table tr.job-row:has(.job-name-link:text-is("w7view"))')
        row.wait_for()
        row.locator('.job-row-menu-toggle').click()
        items = tab.page.locator('.dropdown-menu.show .dropdown-item').all_inner_texts()
        assert items == ['Pause', 'Restart', 'View logs', 'Download logs', 'Delete'], items
        tab.page.click('.dropdown-menu.show .dropdown-item:text-is("View logs")')
        tab.page.wait_for_selector('.modal.show #job-logs-view')
        ### ANSI colors are rendered, not printed.
        tab.page.wait_for_function(
            "document.querySelector('#job-logs-view').textContent.trim().length > 0", timeout=60000,
        )
        assert '\x1b[' not in tab.page.inner_text('#job-logs-view')
        at_bottom = (
            "(() => { const v = document.querySelector('#job-logs-view');"
            " return v.scrollHeight - v.scrollTop - v.clientHeight < 40; })()"
        )
        ### Opened at the end, and still there as the running job writes more (past the renderer's
        ### 40 px "at the end" margin, so the top is clearly not the end).
        tab.page.wait_for_function(
            "document.querySelector('#job-logs-view').scrollHeight >"
            " document.querySelector('#job-logs-view').clientHeight + 80", timeout=60000,
        )
        assert tab.page.evaluate(at_bottom)
        ### Scrolled up, the view stays put while new lines arrive. The renderer learns that the
        ### view left the bottom from its `scroll` event, which comes after `scrollTop` is set (and
        ### a render landing first scrolls back down): scroll up until it has seen it, as a
        ### reader's scrolling would.
        tab.page.wait_for_function(
            "(() => { const v = document.querySelector('#job-logs-view');"
            " if (v._mrsmFollow !== false || v.scrollTop !== 0) v.scrollTop = 0;"
            " return v._mrsmFollow === false && v.scrollTop === 0; })()",
            timeout=30000,
        )
        length = tab.page.evaluate("document.querySelector('#job-logs-view').textContent.length")
        tab.page.wait_for_function(
            f"document.querySelector('#job-logs-view').textContent.length > {length}", timeout=60000,
        )
        assert tab.page.evaluate("document.querySelector('#job-logs-view').scrollTop") == 0
        assert _errors(tab) == [], _errors(tab)
    finally:
        server.mrsm('stop', 'jobs', 'w7view', '--nopretty')
        server.mrsm('delete', 'jobs', 'w7view', '--yes', '--nopretty')
