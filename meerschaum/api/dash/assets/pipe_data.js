/* The Data tab of a pipe's page (`pipe_data.py`, `callbacks/pipe_data.py`).
 *
 * The controls are read here into a chart query and a table query; the server checks both and
 * reads the rows. The view is in the URL (`?range=week&split=status`), so it can be shared.
 * `params` is the pipe's filter (`pipe.get_data(params=)`): the chips, the Filter menu and its
 * JSON all edit that one object. */
(function () {
    'use strict';
    window.dash_clientside = window.dash_clientside || {};
    const KEYS = ['y', 'split', 'agg', 'chart', 'range', 'begin', 'end', 'params', 'columns', 'sort', 'page'];
    /* What the chart last drew, and the one change of the range control that only names it. */
    let drawn = null, naming = false;
    /* The ranges chosen by dragging over the chart, the last one on top: `from` is the range before. */
    let zooms = [];
    let scopeNow = {};

    const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);
    const byId = (id) => document.getElementById(id);
    const setProps = (id, props) => window.dash_clientside.set_props(id, props);

    function writeUrl(view) {
        const url = new URL(window.location.href);
        if (url.searchParams.get('tab') !== 'data' && !byId('pipe-data')) return;
        KEYS.forEach((key) => url.searchParams.delete(key));
        for (const [key, value] of Object.entries(view)) {
            if (value === null || value === undefined || value === '') continue;
            if (Array.isArray(value)) (value.length || key !== 'y' ? value : ['']).forEach((item) => url.searchParams.append(key, item));
            else if (typeof value === 'object') { if (Object.keys(value).length) url.searchParams.set(key, JSON.stringify(value)); }
            else url.searchParams.set(key, value);
        }
        if (url.href !== window.location.href) window.history.replaceState(window.history.state, '', url.href);
    }

    function collect(y, split, agg, kind, range, begin, end, params, columns, sort, page, chartNow, tableNow) {
        const no = window.dash_clientside.no_update;
        const triggered = (window.dash_clientside.callback_context.triggered || []).map((item) => item.prop_id);
        /* A tab just opened has drawn nothing yet. */
        if (!tableNow) { drawn = null; naming = false; }
        const custom = range === 'custom';
        const typed = (value) => (custom && text(value) !== '' ? value : null);
        scopeNow = {range: range, begin: begin, end: end};
        /* Choosing another range (or pipe) ends the zoom. */
        const top = zooms[zooms.length - 1];
        if (top && !(custom && top.pipe === pipeRef() && text(top.begin) === text(begin) && text(top.end) === text(end))) zooms = [];
        const zoomOut = {display: zooms.length ? null : 'none'};
        if (custom && typed(begin) === null && typed(end) === null && drawn) {
            /* Custom starts from the range on screen. */
            setProps('pipe-data-begin', {value: drawn.begin});
            setProps('pipe-data-end', {value: drawn.end});
            return [no, no, false, no, no];
        }
        const scope = {range: range || null, begin: typed(begin), end: typed(end), params: params || {}};
        const order = {...scope, columns: columns || [], sort: sort || ''};
        const turned = triggered.length === 1 && triggered[0] === 'pipe-data-page.data';
        const before = tableNow && {...tableNow, page: undefined, columns: undefined};
        const stays = !tableNow || turned;
        const kept = before && same(before, {...order, page: undefined, columns: undefined}) ? tableNow.page : 1;
        const table = {...order, page: stays ? (page || 1) : kept};
        /* A pipe with nothing to draw over has no chart controls. */
        const graph = agg ? byId('pipe-data-graph') : null;
        const width = chartNow ? chartNow.width : (graph && graph.clientWidth) || window.innerWidth;
        const chart = graph ? {...scope, y: y || [], split: split || null, agg: agg, chart: kind, width: Math.round(width)} : null;
        const view = {
            ...(graph ? {y: chart.y, split: chart.split, agg: agg, chart: kind} : {}),
            ...scope, columns: urlColumns(table.columns), sort: table.sort,
            page: table.page > 1 ? table.page : null,
        };
        writeUrl(view);
        if (naming) {
            naming = false;
            return [no, same(table, tableNow) ? no : table, !custom, view, zoomOut];
        }
        return [same(chart, chartNow) ? no : chart, same(table, tableNow) ? no : table, !custom, view, zoomOut];
    }

    const text = (value) => String(value ?? '');
    const pipeRef = () => { const page = byId('pipe-detail-page'); return page ? page.dataset.ref : ''; };

    /* An end of the axis dragged over, as Begin or End holds it: whole seconds (or integers), outwards. */
    function bound(value, up) {
        const round = up ? Math.ceil : Math.floor;
        if (typeof value === 'number') return round(value);
        const iso = value.replace(' ', 'T');
        const time = round(Date.parse((iso.length > 10 ? iso : iso + 'T00:00') + 'Z') / 1000) * 1000;
        if (!Number.isFinite(time)) return null;
        const whole = new Date(time).toISOString().slice(0, 19);
        /* As the browser writes a time without seconds. */
        return whole.endsWith(':00') ? whole.slice(0, 16) : whole;
    }

    /* Only a drag names both ends of the axis: a redraw or a resize of the chart does not. */
    function zoom(relayout) {
        const no = window.dash_clientside.no_update, none = [no, no, no];
        if (window.dash_clientside.callback_context.triggered_id === 'pipe-data-zoom-out') {
            const last = zooms.pop();
            /* The button hides after the last zoom: the keyboard goes on at the range. */
            const range = document.getElementById('pipe-data-range');
            if (last && !zooms.length && range) range.focus();
            return last ? [last.from.range, text(last.from.begin), text(last.from.end)] : none;
        }
        const from = relayout && relayout['xaxis.range[0]'], to = relayout && relayout['xaxis.range[1]'];
        if (from === undefined || from === null || to === undefined || to === null) return none;
        const begin = bound(from, false), end = bound(to, true);
        if (begin === null || end === null || begin >= end) return none;
        zooms.push({pipe: pipeRef(), from: scopeNow, begin: begin, end: end});
        return ['custom', begin, end];
    }

    /* The columns in the URL: none for a pipe that opens with all of them (`DEFAULT_COLUMNS` in
       `pipe_data.py`), and `*` for all of a wide pipe's. */
    function urlColumns(columns) {
        const boxes = document.querySelectorAll('#pipe-data-columns input[type=checkbox]');
        if (!boxes.length || columns.length !== boxes.length) return columns;
        return boxes.length > 20 ? ['*'] : null;
    }

    const component = (type, props, namespace) => ({namespace: namespace || 'dash_html_components', type: type, props: props});

    /* A `params` value in words: the grammar of `pipe.get_data(params=)`. */
    function words(value) {
        const text = (item) => (item === null ? 'NULL' : String(item));
        const negated = (item) => typeof item === 'string' && item.startsWith('_');
        const bare = (item) => (negated(item) ? item.slice(1) : text(item));
        if (Array.isArray(value)) {
            if (value.length && value.every(negated)) return 'is none of ' + value.map(bare).join(', ');
            if (!value.some(negated)) return 'is any of ' + value.map(text).join(', ');
            return JSON.stringify(value);
        }
        if (value !== null && typeof value === 'object') return 'is ' + JSON.stringify(value);
        if (negated(value)) return 'is not ' + (bare(value) === 'None' ? 'NULL' : bare(value));
        return 'is ' + text(value);
    }

    function chips(params) {
        const children = Object.entries(params || {}).map(([column, value]) => {
            const label = column + ' ' + words(value);
            return component('Span', {key: column, className: 'pipe-data-chip', title: label, children: [
                component('Span', {children: label}),
                component('Button', {children: '×', type: 'button', 'aria-label': 'Remove ' + label, 'data-remove-filter': column}),
            ]});
        });
        return [children, JSON.stringify(params || {}, null, 2), ''];
    }

    function shortTime(text) {
        if (typeof text !== 'string') return Number(text).toLocaleString();
        return text.slice(0, 16);
    }

    function paint(result) {
        const no = window.dash_clientside.no_update;
        if (!result) return [no, no, no];
        if (!result.figure) {
            const blank = window.mrsmTheme.figure({data: [], layout: {
                dragmode: false, xaxis: {visible: false}, yaxis: {visible: false},
                annotations: result.failed ? [] : [{text: 'No rows', showarrow: false, xref: 'paper', yref: 'paper', x: 0.5, y: 0.5}],
            }});
            return [blank, '', '1'];
        }
        const time = typeof result.from === 'string';
        const field = (value) => (time ? value.slice(0, 19).replace(' ', 'T') : value);
        /* End is exclusive: the second (or integer) after the last one drawn. */
        const after = time ? new Date(Date.parse(field(result.to) + 'Z') + 1000).toISOString().slice(0, 19) : result.to + 1;
        drawn = {begin: field(result.from), end: after};
        const triggered = (window.dash_clientside.callback_context.triggered || []).map((item) => item.prop_id);
        if (result.cut && triggered.includes('pipe-data-chart-result.data')) nameCut(result);
        const range = shortTime(result.from) + ' – ' + shortTime(result.to) + (time ? ' UTC' : '');
        const panels = Object.keys(result.figure.layout).filter((key) => key.startsWith('yaxis')).length;
        return [window.mrsmTheme.figure(result.figure), range, String(panels)];
    }

    /* The row cap cut the range: the control names what is drawn. The chart is already here. */
    function nameCut(result) {
        const select = byId('pipe-data-range');
        if (!select) return;
        if (select.value === 'custom') {
            const begin = byId('pipe-data-begin');
            if (begin && begin.value !== drawn.begin) {
                naming = true;
                if (zooms.length) zooms[zooms.length - 1].begin = drawn.begin;
                setProps('pipe-data-begin', {value: drawn.begin});
            }
        } else if (select.value !== 'newest') {
            naming = true;
            const options = Array.from(select.options).map((option) => ({label: option.label, value: option.value}));
            if (!options.some((option) => option.value === 'newest')) options.splice(options.length - 1, 0, {label: 'Newest ' + result.rows.toLocaleString('en-US') + ' rows', value: 'newest'});
            setProps('pipe-data-range', {options: options, value: 'newest'});
        }
    }

    function turn(previous, next, tableNow) {
        const no = window.dash_clientside.no_update;
        const id = (window.dash_clientside.callback_context.triggered_id);
        if (!tableNow || !(previous || next)) return no;
        return Math.max(1, (tableNow.page || 1) + (id === 'pipe-data-next' ? 1 : -1));
    }

    /* ---- The Runs tab: the run shown under the table ---- */
    const urlRun = () => new URL(window.location.href).searchParams.get('run_id');

    function writeRun(run) {
        const url = new URL(window.location.href);
        if (run) url.searchParams.set('run_id', run); else url.searchParams.delete('run_id');
        if (url.href !== window.location.href) window.history.replaceState(window.history.state, '', url.href);
    }

    function openedRun() { return urlRun() || window.dash_clientside.no_update; }

    function markRun(run) {
        for (const link of document.querySelectorAll('#pipe-runs-table a[data-run-id]')) {
            const row = link.closest('tr');
            if (link.dataset.runId === run) row.setAttribute('aria-current', 'true'); else row.removeAttribute('aria-current');
        }
        if (run) writeRun(run);
        return run || '';
    }

    function showRun(children) {
        if (children) window.requestAnimationFrame(() => {
            const detail = byId('pipe-run-detail');
            /* A long list of runs leaves it below the screen. */
            if (detail && detail.getBoundingClientRect().top > window.innerHeight - 160) detail.scrollIntoView({block: 'start'});
        });
        return 'true';
    }

    function leaveRuns(tab) {
        if (tab && tab !== 'runs') writeRun(null);
        return window.dash_clientside.no_update;
    }

    window.dash_clientside.mrsmPipeData = {
        keys: KEYS, collect: collect, zoom: zoom, chips: chips, paint: paint, turn: turn,
        openedRun: openedRun, markRun: markRun, showRun: showRun, leaveRuns: leaveRuns,
    };

    /* A finger over the chart scrolls the page: Plotly would take the touch for a drag. */
    document.addEventListener('touchstart', (event) => {
        if (event.target && event.target.closest && event.target.closest('#pipe-data-graph')) event.stopPropagation();
    }, {capture: true, passive: true});

    /* ---- The Filter menu, the chips and the sort buttons ---- */
    const params = () => {
        try { return JSON.parse(byId('pipe-data-params-text').value || '{}'); } catch (e) { return null; }
    };
    const problem = (text) => setProps('pipe-data-filter-error', {children: text});

    function apply(next) {
        problem('');
        setProps('pipe-data-params', {data: next});
        const menu = byId('pipe-data-filter-menu');
        if (menu && menu.open) { menu.open = false; menu.querySelector('summary').focus(); }
    }

    function addFilter() {
        const column = byId('pipe-data-filter-column').value;
        const operator = byId('pipe-data-filter-op').value;
        const text = byId('pipe-data-filter-value').value;
        const list = text.split(',').map((item) => item.trim()).filter((item) => item !== '');
        const needs = operator !== 'null' && operator !== 'nnull';
        if (needs && (text === '' || (['in', 'nin'].includes(operator) && !list.length))) return problem('Enter a value.');
        /* A leading underscore negates in `params`, so it cannot be asked for. */
        if ((operator === 'is' && text.startsWith('_')) || (operator === 'in' && list.some((item) => item.startsWith('_')))) {
            return problem('A value starting with “_” cannot be matched.');
        }
        const value = {
            is: text, not: '_' + text, in: list, nin: list.map((item) => '_' + item), null: null, nnull: '_None',
        }[operator];
        apply({...currentParams, [column]: value});
    }

    let currentParams = {};
    const readChips = chips;
    window.dash_clientside.mrsmPipeData.chips = function (value) {
        currentParams = value || {};
        return readChips(value);
    };

    document.addEventListener('click', (event) => {
        const target = event.target;
        if (!target || !target.closest) return;
        const run = target.closest('#pipe-runs-table a[data-run-id]');
        if (run) {
            if (event.ctrlKey || event.metaKey || event.shiftKey) return;
            event.preventDefault();
            setProps('pipe-run-selected', {data: run.dataset.runId});
            return;
        }
        const sort = target.closest('#pipe-data-table button[data-sort]');
        if (sort) {
            const now = sort.closest('th').getAttribute('aria-sort');
            const name = sort.getAttribute('data-sort');
            setProps('pipe-data-sort', {data: (now === 'descending' ? '' : '-') + name});
            return;
        }
        const remove = target.closest('[data-remove-filter]');
        if (remove) {
            const next = {...currentParams};
            delete next[remove.getAttribute('data-remove-filter')];
            apply(next);
            return;
        }
        if (target.closest('#pipe-data-filter-add')) return addFilter();
        if (target.closest('#pipe-data-params-apply')) {
            const next = params();
            if (!next || typeof next !== 'object' || Array.isArray(next)) return problem('Enter a JSON object, such as {"status": "paid"}.');
            return apply(next);
        }
        /* A click elsewhere closes an open menu. */
        for (const menu of document.querySelectorAll('.pipe-data-menu[open]')) {
            if (!menu.contains(target)) menu.open = false;
        }
    });

    document.addEventListener('keydown', (event) => {
        if (event.key === 'Enter' && event.target && event.target.id === 'pipe-data-filter-value') {
            event.preventDefault();
            addFilter();
        }
        if (event.key !== 'Escape') return;
        for (const menu of document.querySelectorAll('.pipe-data-menu[open]')) {
            menu.open = false;
            menu.querySelector('summary').focus();
        }
    });

    window.addEventListener('mrsm-theme-change', () => {
        if (byId('pipe-data-graph')) setProps('pipe-data-theme', {data: Date.now()});
    });
})();
