/* The Overview's rows keep what the reader opened and focused: a refresh that redraws a row (a
 * retry, a new failure) opens its details and focuses its control again, and a clicked Retry is
 * disabled until its row is redrawn. */
(function () {
    'use strict';
    const open = new Set();
    let focused = null;

    /* The same control in a row drawn anew. */
    function again(element) {
        const details = element.closest('details[data-open-key]');
        const key = details && element.localName === 'summary' && details.getAttribute('data-open-key');
        const same = (selector, attribute, value) => Array.from(
            document.querySelectorAll('#overview-content ' + selector)
        ).find((item) => item.getAttribute(attribute) === value);
        if (key) return (same('details', 'data-open-key', key) || {firstElementChild: null}).firstElementChild;
        if (element.id) return document.getElementById(element.id);
        return element.localName === 'a' ? same('a', 'href', element.getAttribute('href')) : null;
    }

    document.addEventListener('focusin', (event) => {
        focused = event.target.closest('#overview-content') ? event.target : null;
    });
    document.addEventListener('focusout', (event) => {
        /* Left by the reader, not taken out by a redraw. */
        setTimeout(() => { if (focused === event.target && focused.isConnected) focused = null; });
    });

    document.addEventListener('toggle', (event) => {
        const key = event.target.getAttribute && event.target.getAttribute('data-open-key');
        if (!key || !event.target.isConnected) return;
        if (event.target.open) open.add(key);
        else open.delete(key);
    }, true);

    new MutationObserver((changes) => {
        if (!changes.some((change) => change.addedNodes.length)) return;
        if (focused && !focused.isConnected && document.activeElement === document.body) {
            const next = again(focused);
            if (next) next.focus({preventScroll: true});
        }
        if (!open.size) return;
        for (const details of document.querySelectorAll('#overview-content details[data-open-key]')) {
            if (open.has(details.getAttribute('data-open-key')) && !details.open) details.open = true;
        }
    }).observe(document.documentElement, {childList: true, subtree: true});

    window.dash_clientside = window.dash_clientside || {};
    window.dash_clientside.mrsmOverview = {
        retrying: function (clicks) {
            return (clicks || []).map((count) => Boolean(count));
        }
    };
})();
