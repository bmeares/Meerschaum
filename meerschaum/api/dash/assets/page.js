/* The browser tab's title (the page's `h1`), the current page in the navigation, and the link past it. */
(function () {
    'use strict';
    const NAME = 'Meerschaum';
    let waiting = false;

    function retitle() {
        waiting = false;
        showTab();
        const page = document.querySelector('.mrsm-page, #page-layout-div main');
        const heading = page && page.querySelector('h1');
        const text = heading ? heading.textContent.trim().replace(/\s+/g, ' ') : '';
        const title = text && text !== NAME ? text + ' · ' + NAME : NAME;
        if (document.title !== title) document.title = title;
        /* `dbc.NavLink` takes no `aria-current`. */
        document.querySelectorAll('.console-nav-link').forEach(function (link) {
            if (link.classList.contains('active')) link.setAttribute('aria-current', 'page');
            else link.removeAttribute('aria-current');
        });
    }

    /* On a phone the open tab may be past the edge of its strip. */
    let shownTab = null;
    function showTab() {
        const tab = document.querySelector('.mrsm-page .nav-tabs .nav-link.active');
        if (!tab || tab === shownTab) return;
        shownTab = tab;
        const strip = tab.closest('.nav-tabs');
        const box = strip.getBoundingClientRect(), at = tab.getBoundingClientRect();
        if (at.right > box.right) strip.scrollLeft += at.right - box.right + 24;
        else if (at.left < box.left) strip.scrollLeft -= box.left - at.left + 24;
    }

    new MutationObserver(function () {
        if (waiting) return;
        waiting = true;
        window.requestAnimationFrame(retitle);
    }).observe(document.documentElement, {childList: true, subtree: true});

    document.addEventListener('click', function (event) {
        const link = event.target.closest && event.target.closest('#console-skip-link');
        if (!link) return;
        event.preventDefault();
        const page = document.querySelector('main, .mrsm-page');
        if (!page) return;
        page.setAttribute('tabindex', '-1');
        page.focus({preventScroll: true});
        page.scrollIntoView({block: 'start'});
    });
})();
