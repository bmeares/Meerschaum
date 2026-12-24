/* The console's theme: `system` (the default), `light` or `dark`, kept in this browser
 * (`localStorage['mrsm-theme']`). `<html data-mrsm-theme>` is the theme shown; the first paint is
 * set by the inline script of the page (`INDEX_STRING`).
 *
 * `mrsmTheme.apply(kind)` follows the router's `dbc-dark-store`: `'console'` for the console's own
 * pages (the user's choice), `true` / `false` for a plugin's page (the theme it was written for).
 * A `mrsm-theme-change` event on `window` tells charts and drawings to repaint.
 *
 * `mrsmTheme.figure(figure)` returns a copy of a Plotly figure in the console's colors: a color
 * given as a token (`'token:ok'`, `'token:chart-1'`) is resolved in the theme shown.
 */
(function () {
    'use strict';
    const KEY = 'mrsm-theme';
    const CHOICES = ['system', 'light', 'dark'];
    const media = window.matchMedia('(prefers-color-scheme: light)');
    let route = 'console';

    function choice() {
        try {
            const saved = window.localStorage.getItem(KEY);
            return CHOICES.includes(saved) ? saved : 'system';
        } catch (e) { return 'system'; }
    }

    function resolved() {
        if (route === true) return 'dark';
        if (route === false) return 'light';
        const wanted = choice();
        return wanted === 'system' ? (media.matches ? 'light' : 'dark') : wanted;
    }

    function markChoice() {
        for (const button of document.querySelectorAll('[data-mrsm-theme-choice]')) {
            const pressed = String(button.getAttribute('data-mrsm-theme-choice') === choice());
            if (button.getAttribute('aria-pressed') !== pressed) button.setAttribute('aria-pressed', pressed);
        }
    }

    function paint() {
        const root = document.documentElement;
        const theme = resolved();
        const changed = root.getAttribute('data-mrsm-theme') !== theme;
        root.setAttribute('data-mrsm-theme', theme);
        root.toggleAttribute('data-mrsm-console', route === 'console');
        if (document.body) document.body.classList.toggle('dbc_dark', theme === 'dark');
        const dark = document.getElementById('mrsm-theme-dark');
        const light = document.getElementById('mrsm-theme-light');
        if (dark) dark.disabled = theme !== 'dark';
        if (light) light.disabled = theme === 'dark';
        markChoice();
        if (changed) window.dispatchEvent(new CustomEvent('mrsm-theme-change', {detail: {theme: theme}}));
    }

    function token(name) {
        return getComputedStyle(document.documentElement).getPropertyValue('--mrsm-' + name).trim();
    }

    function resolveTokens(value) {
        if (typeof value === 'string') return value.startsWith('token:') ? token(value.slice(6)) : value;
        if (Array.isArray(value)) return value.map(resolveTokens);
        if (value && typeof value === 'object' && Object.getPrototypeOf(value) === Object.prototype) {
            return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, resolveTokens(item)]));
        }
        return value;
    }

    function figure(source) {
        const painted = resolveTokens(source || {data: [], layout: {}});
        const axis = {gridcolor: token('chart-grid'), zerolinecolor: token('chart-grid'), linecolor: token('border')};
        const layout = Object.assign({}, painted.layout, {
            paper_bgcolor: 'rgba(0,0,0,0)',
            plot_bgcolor: 'rgba(0,0,0,0)',
            colorway: [1, 2, 3, 4, 5, 6].map((n) => token('chart-' + n)),
            font: Object.assign({family: 'Lato, system-ui, sans-serif', size: 12}, (painted.layout || {}).font, {color: token('muted')}),
            hoverlabel: {bgcolor: token('surface-2'), bordercolor: token('border-strong'), font: {color: token('text')}},
        });
        for (const key of Object.keys(layout).filter((name) => /^[xy]axis\d*$/.test(name)).concat(['xaxis', 'yaxis'])) {
            layout[key] = Object.assign({}, layout[key], axis);
        }
        delete layout.template;
        return Object.assign({}, painted, {layout: layout});
    }

    window.mrsmTheme = {
        choices: CHOICES,
        get: choice,
        set: function (wanted) {
            try {
                if (wanted === 'system') window.localStorage.removeItem(KEY);
                else window.localStorage.setItem(KEY, wanted);
            } catch (e) { /* storage may be unavailable */ }
            paint();
        },
        resolved: resolved,
        apply: function (kind) { route = (kind === true || kind === false) ? kind : 'console'; paint(); },
        token: token,
        figure: figure,
    };

    media.addEventListener('change', paint);
    window.addEventListener('storage', (event) => { if (event.key === KEY) paint(); });
    document.addEventListener('click', (event) => {
        const button = event.target.closest && event.target.closest('[data-mrsm-theme-choice]');
        if (!button) return;
        event.preventDefault();
        event.stopPropagation();
        window.mrsmTheme.set(button.getAttribute('data-mrsm-theme-choice'));
    }, true);
    new MutationObserver(markChoice).observe(document.documentElement, {childList: true, subtree: true});
})();
