/* The quick search: Ctrl+K (Cmd+K), `/` outside a field, or the navbar's Search button.
 *
 * Nothing is built or asked for before it is first opened. Each opening asks the server once
 * (`GET /dash/_quick-search`, `callbacks/quick_search.py`) for what this viewer may see on their
 * team and instance and ranks it here; when the instance has too many pipes to send
 * (`complete: false`), typing asks the server for the pipes that match. Recent choices are kept
 * in this browser as links only and shown only while the server still offers them.
 */
(function () {
    'use strict';
    const URL_PATH = '/dash/_quick-search';
    const RECENT_KEY = 'mrsm-quick-search-recent';
    const MAX_RECENT = 6;
    const PER_GROUP = 6;
    const DEBOUNCE_MS = 150;
    const FAILING = ['fail', 'failing', 'failed'];
    const SEPARATORS = ' /:_-.|';
    const GROUPS = ['Pipes', 'Pipelines', 'Jobs', 'Connectors', 'Plugins', 'Pages', 'Commands'];

    let dialog = null, input = null, list = null, status = null;
    let state = null, shown = [], active = -1, timer = null, opening = 0, asked = 0;

    function el(tag, attributes, children) {
        const node = document.createElement(tag);
        for (const [key, value] of Object.entries(attributes || {})) node.setAttribute(key, value);
        for (const child of children || []) node.append(child);
        return node;
    }

    function readRecent() {
        try {
            const stored = JSON.parse(window.localStorage.getItem(RECENT_KEY) || '[]');
            return Array.isArray(stored) ? stored.filter((id) => typeof id === 'string').slice(0, MAX_RECENT) : [];
        } catch (e) { return []; }
    }

    /* Two connectors share a page and two commands may share a link. */
    const identity = (item) => item.group + ' ' + (item.group === 'Pipes' ? item.href : item.label);

    function remember(item) {
        const id = identity(item);
        try {
            window.localStorage.setItem(RECENT_KEY, JSON.stringify(
                [id].concat(readRecent().filter((other) => other !== id)).slice(0, MAX_RECENT)));
        } catch (e) { /* storage may be unavailable */ }
    }

    const wordsOf = (text) => text.slice(0, 200).toLowerCase().split(/\s+/).filter(Boolean).slice(0, 8);

    /* The same as `quick_search.score()`. */
    function score(item, words) {
        const label = item.label.toLowerCase();
        let total = 0;
        for (const word of words) {
            let best = (item.also || '').includes(word) ? 4 : Infinity;
            for (let at = label.indexOf(word); at !== -1; at = label.indexOf(word, at + 1)) {
                const end = at + word.length;
                const starts = at === 0 || SEPARATORS.includes(label[at - 1]);
                const ends = end === label.length || SEPARATORS.includes(label[end]);
                best = Math.min(best, starts ? (ends ? 0 : 1) : 2);
            }
            if (best === Infinity) return null;
            total += best;
        }
        return total;
    }

    function matches(items, words) {
        return items
            .map((item) => ({item: item, score: score(item, words)}))
            .filter((entry) => entry.score !== null)
            .sort((a, b) => a.score - b.score || a.item.label.length - b.item.label.length
                || (a.item.label < b.item.label ? -1 : 1));
    }

    /* `label` with every word of the search in a <mark>. */
    function marked(label, words) {
        const lower = label.toLowerCase();
        const hit = new Array(label.length).fill(false);
        /* A letter whose lower case is longer would shift the positions. */
        if (lower.length === label.length) for (const word of words) {
            for (let at = lower.indexOf(word); at !== -1; at = lower.indexOf(word, at + 1)) {
                hit.fill(true, at, at + word.length);
            }
        }
        const nodes = [];
        for (let start = 0; start < label.length;) {
            let end = start;
            while (end < label.length && hit[end] === hit[start]) end += 1;
            const text = label.slice(start, end);
            nodes.push(hit[start] ? el('mark', {}, [text]) : text);
            start = end;
        }
        return nodes;
    }

    /* A pipe reads as everywhere else (`Pipe('sql:main', 'temperature')`); it is ranked by its label. */
    function title(item, words) {
        if (!item.keys) return marked(item.label, words);
        const kinds = ['connector', 'metric', 'location'];
        const nodes = ['Pipe('];
        item.keys.forEach((key, index) => {
            if (index) nodes.push(', ');
            nodes.push(el('span', {class: 'mrsm-repr-' + kinds[index]}, ["'"].concat(marked(key, words), "'")));
        });
        return [el('span', {class: 'mrsm-pipe-repr'}, nodes.concat(')'))];
    }

    /* A state worth a look: a failure, a running job. */
    const stateOf = (item) => (item.state ? [' ', el('span', {class: 'mrsm-status mrsm-status-' + item.kind}, [item.state])] : []);

    /* `[{name, items}]` to show for the words typed. */
    function results(words) {
        if (!words.length) {
            const known = new Map(state.items.map((item) => [identity(item), item]));
            const recent = readRecent().map((id) => known.get(id)).filter(Boolean);
            const rest = ['Commands', 'Pages'].map((name) => ({
                name: name,
                items: state.items.filter((item) => item.group === name && !recent.includes(item)),
            }));
            return [{name: 'Recent', items: recent}].concat(rest).filter((group) => group.items.length);
        }
        const groups = [];
        for (const name of GROUPS) {
            const remote = name === 'Pipes' && !state.complete;
            /* While the server is asked, the last pipes it sent are ranked for the new words. */
            const found = matches(remote ? state.pipes : state.items.filter((item) => item.group === name), words);
            if (!found.length) continue;
            const items = found.slice(0, PER_GROUP).map((entry) => entry.item);
            const total = remote && state.answered === words.join(' ') ? state.matching : found.length;
            if (name === 'Pipes' && total > items.length) {
                /* The word for a state is the table's status filter. */
                const failing = words.some((word) => FAILING.includes(word));
                const link = new URLSearchParams({instance: state.instance});
                const rest = words.filter((word) => !FAILING.includes(word)).join(' ');
                if (rest) link.set('q', rest);
                if (failing) link.set('status', 'failing');
                items.push({group: '', label: 'All ' + total.toLocaleString() + ' matching pipes', href: '/dash/pipes?' + link});
            }
            groups.push({name: name, items: items, score: found[0].score});
        }
        /* The best match first: Enter takes it. */
        return groups.sort((a, b) => a.score - b.score);
    }

    function select(index, scroll) {
        const options = list.querySelectorAll('[role="option"]');
        active = options.length ? (index + options.length) % options.length : -1;
        options.forEach((option, at) => option.setAttribute('aria-selected', String(at === active)));
        if (active === -1) { input.removeAttribute('aria-activedescendant'); return; }
        input.setAttribute('aria-activedescendant', options[active].id);
        if (scroll) options[active].scrollIntoView({block: 'nearest'});
    }

    function render() {
        const words = wordsOf(input.value);
        const groups = state ? results(words) : [];
        shown = [];
        const nodes = groups.map((group, number) => {
            const name = 'quick-search-group-' + number;
            const options = group.items.map((item) => {
                shown.push(item);
                return el('div', {role: 'option', id: 'quick-search-option-' + (shown.length - 1), 'aria-selected': 'false'},
                    [el('span', {}, title(item, item.group ? words : []))].concat(stateOf(item)));
            });
            return el('div', {role: 'group', 'aria-labelledby': name},
                [el('div', {id: name, class: 'quick-search-group'}, [group.name])].concat(options));
        });
        list.replaceChildren(...nodes);
        list.scrollTop = 0;
        input.setAttribute('aria-expanded', String(shown.length > 0));
        const pending = !state || (!state.complete && words.length > 0 && state.answered !== words.join(' '));
        let text = '';
        if (state && state.error) text = state.error;
        else if (state && state.failed.length) text = 'Could not read: ' + state.failed.join(', ');
        else if (!shown.length && !pending) text = 'No matches';
        status.textContent = text;
        select(0, false);
    }

    function ask(parameters) {
        return fetch(URL_PATH + '?' + parameters, {credentials: 'same-origin', headers: {Accept: 'application/json'}})
            .then((response) => {
                if (response.ok) return response.json();
                throw new Error(response.status === 401 ? 'Sign in to search' : 'The search did not answer');
            });
    }

    function askForPipes() {
        const words = wordsOf(input.value);
        const query = words.join(' ');
        if (!state || state.complete || !words.length || state.answered === query) return;
        const number = ++asked, of = opening;
        ask(new URLSearchParams({q: query})).then((answer) => {
            /* Only the newest answer of this opening counts. */
            if (number !== asked || of !== opening || !state) return;
            state.pipes = answer.items;
            state.matching = answer.matching;
            state.answered = query;
            state.failed = answer.failed;
            state.error = '';
            render();
        }).catch((error) => {
            if (number !== asked || of !== opening || !state) return;
            state.error = error.message;
            state.answered = query;
            render();
        });
    }

    function typed() {
        render();
        window.clearTimeout(timer);
        timer = window.setTimeout(askForPipes, DEBOUNCE_MS);
    }

    /* Run `act` once `find()` returns an element of the page being opened. */
    function whenShown(find, act) {
        const until = Date.now() + 8000;
        const look = () => {
            const node = find();
            if (node) act(node);
            else if (Date.now() < until) window.setTimeout(look, 100);
        };
        look();
    }

    function choose(item, newTab) {
        if (!item) return;
        if (item.group) remember(item);
        if (newTab && item.href && !item.press) { window.open(item.href, '_blank', 'noopener'); return; }
        dialog.close();
        if (item.command === 'theme') {
            window.mrsmTheme.set(window.mrsmTheme.resolved() === 'dark' ? 'light' : 'dark');
            return;
        }
        const here = window.location.pathname + window.location.search;
        if (item.href !== here) window.mrsmNavigate(item.href);
        if (item.press) whenShown(
            () => { const button = document.getElementById(item.press); return button && button.offsetParent ? button : null; },
            (button) => button.click());
        if (item.reveal) whenShown(
            () => Array.from(document.querySelectorAll('[data-keys]')).find((node) => node.dataset.keys === item.reveal),
            (row) => {
                row.scrollIntoView({block: 'center'});
                const control = row.querySelector('a, button');
                if (control) control.focus();
            });
    }

    function keydown(event) {
        if (event.isComposing) return;
        if (event.key === 'ArrowDown') select(active + 1, true);
        else if (event.key === 'ArrowUp') select(active - 1, true);
        else if (event.key === 'Enter') choose(shown[active], event.ctrlKey || event.metaKey);
        else return;
        event.preventDefault();
    }

    function build() {
        input = el('input', {
            type: 'text', id: 'quick-search-input', role: 'combobox', placeholder: 'Search',
            'aria-label': 'Search', 'aria-expanded': 'false', 'aria-controls': 'quick-search-results',
            'aria-autocomplete': 'list', autocomplete: 'off', autocapitalize: 'off', spellcheck: 'false',
            enterkeyhint: 'go', maxlength: '200',
        });
        list = el('div', {id: 'quick-search-results', role: 'listbox', 'aria-label': 'Results'});
        status = el('div', {id: 'quick-search-status', role: 'status'});
        const close = el('button', {type: 'button', id: 'quick-search-close', 'aria-label': 'Close', title: 'Close'},
            [el('span', {class: 'mrsm-icon mrsm-icon-x', 'aria-hidden': 'true'})]);
        dialog = el('dialog', {id: 'quick-search', 'aria-label': 'Search'}, [
            el('div', {class: 'quick-search-field'}, [
                el('span', {class: 'mrsm-icon mrsm-icon-search', 'aria-hidden': 'true'}), input, close,
            ]),
            list, status,
        ]);
        input.addEventListener('input', typed);
        input.addEventListener('keydown', keydown);
        close.addEventListener('click', () => dialog.close());
        dialog.addEventListener('click', (event) => {
            const option = event.target.closest('[role="option"]');
            if (option) choose(shown[Number(option.id.split('-').pop())], event.ctrlKey || event.metaKey);
            else if (event.target === dialog) dialog.close();
        });
        /* The pointer moves the selection, so one item is marked, not two. */
        list.addEventListener('pointermove', (event) => {
            const option = event.target.closest('[role="option"]');
            if (option && option.getAttribute('aria-selected') !== 'true') select(Number(option.id.split('-').pop()), false);
        });
        /* The answer is dropped: the next opening may be on another team or instance. */
        dialog.addEventListener('close', () => { opening += 1; state = null; window.clearTimeout(timer); });
        document.body.append(dialog);
    }

    function open() {
        if (!dialog) build();
        if (dialog.open) { input.select(); return; }
        const of = ++opening;
        state = null;
        input.value = '';
        render();
        dialog.showModal();
        input.focus();
        const parameters = new URLSearchParams();
        for (const id of readRecent()) if (id.startsWith('Pipes ')) parameters.append('recent', id.slice(6));
        ask(parameters).then((answer) => {
            if (of !== opening) return;
            state = Object.assign({pipes: [], matching: 0, answered: '', error: ''}, answer);
            render();
            askForPipes();
        }).catch((error) => {
            if (of !== opening) return;
            state = {items: [], pipes: [], complete: true, failed: [], error: error.message};
            render();
        });
    }

    const button = () => document.getElementById('console-nav-search');
    if (/Mac|iPhone|iPad/.test(window.navigator.platform)) document.documentElement.setAttribute('data-mrsm-mac', '');

    document.addEventListener('click', (event) => {
        if (event.target.closest && event.target.closest('#console-nav-search')) open();
    });
    document.addEventListener('keydown', (event) => {
        if (event.defaultPrevented || event.altKey || event.shiftKey || !button()) return;
        const target = event.target;
        if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === 'k') {
            /* Ctrl+K belongs to the shell inside a terminal. */
            if (event.ctrlKey && target.closest && target.closest('.xterm')) return;
        } else if (event.key === '/' && !event.ctrlKey && !event.metaKey) {
            if (target.isContentEditable || (target.closest && target.closest('input, textarea, select, dialog, [role="dialog"]'))) return;
        } else return;
        /* Not over another dialog. */
        if (document.querySelector('.modal.show, dialog[open]:not(#quick-search)')) return;
        event.preventDefault();
        open();
    });
})();
