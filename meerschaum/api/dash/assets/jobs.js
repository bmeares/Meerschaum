/* The logs of a job (`meerschaum.api.dash.job_logs.build_log_viewer`): `mrsmJobLogs.render` draws
 * them through `mrsmRenderPipelineOutput` (`pipeline_output.js`: colors, and following the end
 * while the view is scrolled there), and one set of listeners runs the toolbar of every viewer:
 * Follow, Wrap, search (marked with the CSS Custom Highlight API, so the text is never rewritten),
 * Copy and Download of the text on the page. */
(function () {
    'use strict';
    const MAX_MATCHES = 2000;
    const WRAP_KEY = 'mrsm-job-logs-wrap';

    const viewOf = (element) => element.closest('.job-logs')?.querySelector('.job-logs-view');
    const tool = (view, action) => view.closest('.job-logs')?.querySelector(`[data-log-action="${action}"]`);

    function wraps() {
        try { return window.localStorage.getItem(WRAP_KEY) !== '0'; } catch (e) { return true; }
    }
    function setWrap(view, on) {
        view.classList.toggle('job-logs-nowrap', !on);
        tool(view, 'wrap')?.setAttribute('aria-pressed', String(on));
    }
    function showFollow(view) {
        tool(view, 'follow')?.setAttribute('aria-pressed', String(view._mrsmFollow !== false));
    }

    /* ---- Search ---- */

    /** The ranges of `needle` in the view, whatever elements its colors split it into. */
    function findRanges(view, needle) {
        const nodes = [], starts = [];
        let text = '';
        const walker = document.createTreeWalker(view, NodeFilter.SHOW_TEXT);
        while (walker.nextNode()) {
            nodes.push(walker.currentNode);
            starts.push(text.length);
            text += walker.currentNode.data;
        }
        // Lower-casing a character may change its length: then match the case.
        const lower = text.toLowerCase();
        const same = lower.length === text.length;
        const haystack = same ? lower : text;
        const wanted = same ? needle.toLowerCase() : needle;
        const ranges = [];
        let index = 0;
        const place = (offset) => {
            while (index + 1 < nodes.length && starts[index + 1] <= offset) index++;
            return [nodes[index], offset - starts[index]];
        };
        for (let at = haystack.indexOf(wanted); at !== -1 && ranges.length < MAX_MATCHES;
             at = haystack.indexOf(wanted, at + wanted.length)) {
            const range = document.createRange();
            range.setStart(...place(at));
            range.setEnd(...place(at + wanted.length));
            ranges.push(range);
        }
        return ranges;
    }

    function mark(search) {
        if (!window.CSS || !CSS.highlights || !window.Highlight) return;
        const current = search.ranges[search.index];
        CSS.highlights.set('mrsm-log-match', new Highlight(...search.ranges));
        CSS.highlights.set('mrsm-log-current', current ? new Highlight(current) : new Highlight());
    }

    function showSearch(view, reveal) {
        const search = view._mrsmSearch;
        const count = view.closest('.job-logs')?.querySelector('.job-logs-matches');
        if (count) {
            count.textContent = !search ? '' : !search.ranges.length ? 'No matches'
                : `${search.index + 1} of ${search.ranges.length}${search.ranges.length === MAX_MATCHES ? '+' : ''}`;
        }
        if (!search) {
            window.CSS?.highlights?.delete('mrsm-log-match');
            window.CSS?.highlights?.delete('mrsm-log-current');
            return;
        }
        mark(search);
        const range = search.ranges[search.index];
        if (!reveal || !range) return;
        const box = range.getBoundingClientRect(), frame = view.getBoundingClientRect();
        view.scrollTop += box.top - frame.top - view.clientHeight / 2;
        if (box.left < frame.left || box.right > frame.right) view.scrollLeft += box.left - frame.left - 40;
        view._mrsmFollow = false;
        showFollow(view);
    }

    function search(view, needle, step) {
        if (!needle) {
            view._mrsmSearch = null;
            return showSearch(view, false);
        }
        const last = view._mrsmSearch;
        if (last && last.needle === needle && step) {
            last.index = last.ranges.length ? (last.index + step + last.ranges.length) % last.ranges.length : 0;
        } else {
            // The newest match first: what went wrong is near the end.
            const ranges = findRanges(view, needle);
            view._mrsmSearch = {needle, ranges, index: Math.max(ranges.length - 1, 0)};
        }
        showSearch(view, true);
    }

    /* ---- Draw ---- */

    function render(id, data) {
        if (!data) return window.dash_clientside.no_update;
        (function draw(attempt) {
            const view = document.getElementById(id);
            // A dialog mounts its body as it opens.
            if (!view) {
                if (attempt < 40) setTimeout(() => draw(attempt + 1), 25);
                return;
            }
            if (data.opened && view._mrsmOpened !== data.opened) {
                view._mrsmOpened = data.opened;
                view._mrsmText = null;
                view._mrsmFollow = true;
                view._mrsmSearch = null;
                setWrap(view, wraps());
            }
            view.dataset.job = data.job;
            if (window.mrsmRenderPipelineOutput) window.mrsmRenderPipelineOutput(view, data.text);
            else { view.textContent = data.text; view.scrollTop = view.scrollHeight; }
            if (!view._mrsmToolsBound) {
                view._mrsmToolsBound = true;
                view.addEventListener('scroll', () => showFollow(view), {passive: true});
            }
            showFollow(view);
            const found = view._mrsmSearch;
            if (found) {
                const ranges = findRanges(view, found.needle);
                view._mrsmSearch = {...found, ranges, index: Math.min(found.index, Math.max(ranges.length - 1, 0))};
                showSearch(view, false);
            }
        })(0);
        return window.dash_clientside.no_update;
    }
    window.mrsmJobLogs = {render};

    /* ---- Toolbar ---- */

    function copyText(text) {
        if (navigator.clipboard) return navigator.clipboard.writeText(text);
        // Served over plain HTTP the clipboard API is missing.
        const area = document.createElement('textarea');
        area.value = text;
        area.className = 'visually-hidden';
        document.body.appendChild(area);
        area.select();
        const copied = document.execCommand('copy');
        area.remove();
        return copied ? Promise.resolve() : Promise.reject(new Error('not copied'));
    }

    const actions = {
        follow(view) {
            view._mrsmFollow = view._mrsmFollow === false;
            if (view._mrsmFollow) view.scrollTop = view.scrollHeight;
            showFollow(view);
        },
        wrap(view) {
            const on = view.classList.contains('job-logs-nowrap');
            try { window.localStorage.setItem(WRAP_KEY, on ? '1' : '0'); } catch (e) { /* private mode */ }
            setWrap(view, on);
        },
        copy(view, button) {
            const label = button.querySelector('span:last-child');
            copyText(view.textContent).then(() => 'Copied', () => 'Not copied').then((result) => {
                label.textContent = result;
                setTimeout(() => { label.textContent = 'Copy'; }, 1500);
            });
        },
        download(view) {
            const link = document.createElement('a');
            link.href = URL.createObjectURL(new Blob([view.textContent], {type: 'text/plain'}));
            link.download = `${view.dataset.job || 'job'}.log`;
            link.click();
            setTimeout(() => URL.revokeObjectURL(link.href), 10000);
        },
    };

    document.addEventListener('click', (event) => {
        const button = event.target.closest?.('[data-log-action]');
        const view = button && viewOf(button);
        if (view) actions[button.dataset.logAction]?.(view, button);
    });
    document.addEventListener('input', (event) => {
        if (!event.target.classList?.contains('job-logs-search')) return;
        const view = viewOf(event.target);
        if (view) search(view, event.target.value, 0);
    });
    document.addEventListener('keydown', (event) => {
        if (event.key !== 'Enter' || !event.target.classList?.contains('job-logs-search')) return;
        event.preventDefault();
        const view = viewOf(event.target);
        // The first Enter goes on from the newest match to the one before it.
        if (view) search(view, event.target.value, event.shiftKey ? 1 : -1);
    });
})();

/* The New job form: a value once no key was pressed for `pause` ms, so its command is asked for
 * once per pause (`callbacks/new_job.py`). */
(function () {
    'use strict';
    let turn = 0;
    window.mrsmNewJobTyped = (pause) => {
        const mine = ++turn;
        return new Promise((resolve) => setTimeout(
            () => resolve(mine === turn ? mine : window.dash_clientside.no_update), pause,
        ));
    };
})();
