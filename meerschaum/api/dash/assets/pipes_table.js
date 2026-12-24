/* The Pipes table (`/dash/pipes`).
 *
 * - A row opens its pipe's page (the Pipe link in its first cell does the same for the keyboard;
 *   Ctrl/Cmd-click opens a new tab).
 * - The table is HTML (one `dcc.Markdown`, see `pipes_table_html.py`): a header's sort button sets
 *   `pipes-sort-click`, which the sort callback reads.
 * - The selected pipes are kept here, so they survive sorting and paging (each render draws new
 *   rows), and are dropped when the filters change. `pipes-selection` tells the callbacks.
 * - `activeFilters()` draws a button per active filter; each one takes its filter back.
 */
(function () {
    'use strict';

    var DROPDOWNS = {
        'pipes-connector-keys-dropdown': 'Connector', 'pipes-metric-keys-dropdown': 'Metric',
        'pipes-location-keys-dropdown': 'Location', 'pipes-tags-dropdown': 'Tag',
    };
    var DEFAULTS = {'pipes-status-select': 'any', 'pipes-scope-select': 'all'};
    var selected = new Set();
    var revision = 0;        // Counts the changes of the selection.
    var asked = null;        // What Select all was asked for: the filters and the revision.
    var shown = {filters: null, matching: 0, most: 0, page: null};
    var anchor = null;       // The row a Shift-click selects from.
    var observed = null;
    var filterValues = {};
    var source = null;
    var bulk = null;         // The job being followed.
    var bulkTimer = null;

    function setProps(id, props) {
        if (document.getElementById(id) || id.indexOf('pipes-') === 0) {
            window.dash_clientside.set_props(id, props);
        }
    }

    function byId(id) { return document.getElementById(id); }

    function boxes() { return Array.from(document.querySelectorAll('#pipes-table .pipes-select')); }

    function refOf(box) { return box.closest('tr').getAttribute('data-ref'); }

    function plural(count) { return count.toLocaleString('en-US') + (count === 1 ? ' pipe' : ' pipes'); }

    // The rows' checkboxes, the header's and the bar, as the selection is.
    function draw() {
        var onPage = boxes();
        var checked = 0;
        onPage.forEach(function (box) {
            box.checked = selected.has(refOf(box));
            box.closest('tr').classList.toggle('pipes-row-selected', box.checked);
            checked += box.checked ? 1 : 0;
        });
        var all = document.querySelector('#pipes-table .pipes-select-page');
        if (all) {
            all.checked = checked > 0 && checked === onPage.length;
            all.indeterminate = checked > 0 && checked < onPage.length;
        }
        if (!byId('pipes-bulk-bar')) return;
        setProps('pipes-bulk-bar', {hidden: selected.size === 0});
        if (selected.size) setProps('pipes-selected-count', {children: plural(selected.size) + ' selected'});
        var most = Math.min(shown.matching, shown.most || shown.matching);
        byId('pipes-select-matching').hidden = selected.size >= most;
        setProps('pipes-select-matching', {
            children: (most < shown.matching ? 'Select the first ' : 'Select all ') + most.toLocaleString('en-US'),
        });
    }

    function changed() {
        revision += 1;
        setProps('pipes-selection', {data: {refs: Array.from(selected)}});
        draw();
    }

    function clear() {
        anchor = null;
        if (!selected.size) return;
        selected.clear();
        changed();
    }

    function toggle(box, range) {
        var list = boxes();
        var index = list.indexOf(box);
        var from = range && anchor !== null ? list.findIndex(function (other) { return refOf(other) === anchor; }) : -1;
        if (from < 0) from = index;
        list.slice(Math.min(from, index), Math.max(from, index) + 1).forEach(function (other) {
            if (box.checked) selected.add(refOf(other));
            else selected.delete(refOf(other));
        });
        anchor = refOf(box);
        changed();
    }

    function removeFilter(button) {
        var id = button.getAttribute('data-filter');
        var value = button.getAttribute('data-value');
        setProps(id, {value: id in DEFAULTS ? DEFAULTS[id] : (filterValues[id] || []).filter(function (item) {
            return String(item) !== value;
        })});
        byId('pipes-search').focus();
    }

    document.addEventListener('click', function (event) {
        var target = event.target;
        if (!target || !target.closest || !byId('pipes-page')) return;
        var button = target.closest('button');
        if (button && button.hasAttribute('data-sort')) {
            setProps('pipes-sort-click', {data: {column: button.getAttribute('data-sort'), at: Date.now()}});
            return;
        }
        if (button && button.hasAttribute('data-filter')) return removeFilter(button);
        if (button && button.id === 'pipes-filters-button') {
            button.setAttribute('aria-expanded', String(button.getAttribute('aria-expanded') !== 'true'));
            return;
        }
        if (button && button.id === 'pipes-clear-selection') return clear();
        if (button && button.id === 'pipes-select-matching') asked = {filters: shown.filters, revision: revision};
        var link = target.closest('a[href]');
        // "Skip to content" only moves the focus.
        if (link && link.getAttribute('href').charAt(0) !== '#' && link.pathname === window.location.pathname && link.origin === window.location.origin
            && !event.ctrlKey && !event.metaKey && !event.shiftKey) window.setTimeout(navigated, 0);
        var cell = target.closest('.pipes-col-select');
        if (cell) {
            // The whole cell is the checkbox's target.
            var box = cell.querySelector('input');
            if (target !== box) box.checked = !box.checked;
            if (box.classList.contains('pipes-select')) return toggle(box, event.shiftKey);
            boxes().forEach(function (other) {
                if (box.checked) selected.add(refOf(other));
                else selected.delete(refOf(other));
            });
            return changed();
        }
        var row = target.closest('tr.pipes-table-row[data-href]');
        if (!row || target.closest('a, button, input, select, textarea, summary, label')) return;
        if (window.getSelection && String(window.getSelection())) return;
        var href = row.getAttribute('data-href');
        if (event.metaKey || event.ctrlKey) window.open(href, '_blank', 'noopener');
        else window.mrsmNavigate(href);
    });

    // A Shift-click would also select the text between the two rows.
    document.addEventListener('mousedown', function (event) {
        if (event.shiftKey && event.target.closest && event.target.closest('.pipes-col-select')) event.preventDefault();
    });

    // The table's address changed by other means than its filters: they follow it, and the
    // selection (made from the old rows) is dropped before they do.
    function navigated() {
        var page = byId('pipes-page');
        if (!page || window.location.pathname.replace(/\/+$/, '') !== '/dash/pipes') return;
        clear();
        var instance = new URLSearchParams(window.location.search).get('instance') || page.getAttribute('data-global');
        if (instance !== page.getAttribute('data-instance')) { window.location.reload(); return; }
        setProps('pipes-navigated', {data: {search: window.location.search, at: Date.now()}});
    }
    window.addEventListener('mrsm-navigate', navigated);
    window.addEventListener('popstate', navigated);

    // Ask the server how the job stands: only its answer says that it succeeded.
    function checkBulk(check) {
        window.clearTimeout(bulkTimer);
        if (source) source.close();
        source = null;
        if (bulk && byId('pipes-page')) {
            setProps('pipes-bulk-check', {data: Object.assign({job: bulk.job, attempt: 0, checks: 0}, check, {at: Date.now()})});
        }
    }

    window.mrsmPipes = Object.assign(window.mrsmPipes || {}, {
        // After each render (`pipes-render-done`): the rows are drawn a moment later.
        rendered: function (rendered) {
            var page = byId('pipes-page');
            if (!rendered || !page) return;
            var kept = shown.filters === rendered.filters && shown.page === page;
            shown = {filters: rendered.filters, matching: rendered.matching, most: rendered.most, page: page};
            if (!kept) clear();
            var table = byId('pipes-table-markdown');
            if (table && table !== observed) {
                observed = table;
                new MutationObserver(function () { if (selected.size) draw(); })
                    .observe(table, {childList: true, subtree: true});
            }
            draw();
        },
        // The answer to Select all, unless the filters or the selection have changed since.
        selectMatching: function (refs) {
            if (!asked || asked.filters !== shown.filters || asked.revision !== revision) return;
            asked = null;
            selected.clear();
            refs.forEach(function (ref) { selected.add(ref); });
            changed();
        },
        // The job an action started: its log's event stream says when to ask how it ended. Without
        // a stream, when it closes early or after half a minute, the page asks again and again (`checkBulkLater`).
        followBulk: function (job) {
            clear();
            window.clearTimeout(bulkTimer);
            if (source) source.close();
            source = null;
            bulk = job.job ? job : null;
            if (!bulk) return;
            if (!job.stream) return checkBulk();
            var started = source = new EventSource(job.stream);
            function ended() { if (source === started) checkBulk(); }
            started.addEventListener('stopped', ended);
            started.onerror = function () { if (started.readyState === 2) ended(); };
            // A stream that never says so (it reconnects without end) is not waited for.
            bulkTimer = window.setTimeout(ended, 30000);
        },
        checkBulkLater: function (wait) {
            if (!bulk || wait.job !== bulk.job) return;
            window.clearTimeout(bulkTimer);
            var seconds = wait.attempt ? wait.attempt : Math.min(30, 2 * wait.checks);
            bulkTimer = window.setTimeout(function () { checkBulk(wait); }, seconds * 1000);
        },
        activeFilters: function (values) {
            filterValues = values;
            var chips = [];
            function chip(id, label, value) {
                chips.push({namespace: 'dash_html_components', type: 'Button', props: {
                    children: label, type: 'button', className: 'mrsm-tag pipes-active-filter', title: 'Remove this filter',
                    'aria-label': 'Remove the filter ' + label, 'data-filter': id, 'data-value': String(value),
                }});
            }
            Object.keys(DROPDOWNS).forEach(function (id) {
                (values[id] || []).forEach(function (value) { chip(id, DROPDOWNS[id] + ': ' + value, value); });
            });
            Object.keys(DEFAULTS).forEach(function (id) {
                var value = values[id];
                if (!value || value === DEFAULTS[id]) return;
                var option = document.querySelector('#' + id + ' option[value="' + value + '"]');
                chip(id, option ? option.textContent : {mine: 'Mine', teams: 'My teams'}[value] || value, value);
            });
            return [chips, !chips.length, 'Filters' + (chips.length ? ' (' + chips.length + ')' : '')];
        },
    });
})();
