"""Shared console browser interactions and the parent and child pipes used by the pages."""

from tests.console.conftest import Tab


SETUP_PIPES = """
import meerschaum as mrsm
conn = mrsm.get_connector('sql:w7console')
conn.exec("CREATE TABLE IF NOT EXISTS w7_raw (dt TIMESTAMP, id INTEGER, val REAL)")
conn.exec("DELETE FROM w7_raw")
conn.exec("INSERT INTO w7_raw VALUES ('2026-01-01 00:00:00', 1, 1.5), ('2026-01-02 00:00:00', 2, 2.5)")
parent = mrsm.Pipe('sql:w7console', 'w7parent', instance='sql:w7console', parameters={
    'columns': {'datetime': 'dt', 'id': 'id'},
    'fetch': {'definition': 'SELECT * FROM w7_raw'},
})
if parent.get_id() is None:
    assert parent.register()[0]
child = mrsm.Pipe('sql:w7console', 'w7child', instance='sql:w7console', parameters={
    'columns': {'datetime': 'dt', 'id': 'id'},
    'sql': "SELECT * FROM {{ Pipe('sql:w7console', 'w7parent') }}",
})
if child.get_id() is None:
    assert child.register()[0]
if parent.get_rowcount() == 0:
    success, msg = parent.sync()
    assert success, msg
"""


def _errors(tab: Tab) -> list:
    return list(tab.errors)


def _wait_text(page, selector: str, text: str, timeout: int = 30000) -> None:
    page.wait_for_function(
        "([selector, text]) => { const el = document.querySelector(selector); "
        "return el && el.textContent.includes(text); }",
        arg=[selector, text],
        timeout=timeout,
    )


def _set_editor(page, id_part: str, text: str) -> None:
    """Set the text of the Ace editor whose id contains `id_part`."""
    page.evaluate(
        """([idPart, text]) => {
            const el = document.querySelector(`[id*='${idPart}']`);
            (el.classList.contains('ace_editor') ? el : el.querySelector('.ace_editor')).env.editor
                .setValue(text, -1);
        }""",
        [id_part, text],
    )


def _open_lineage(tab, path: str) -> None:
    tab.goto(path, '#pipe-detail-tabs')
    tab.page.click('#pipe-detail-tabs .nav-link:text-is("Lineage")')
    tab.page.wait_for_selector('#pipe-detail-content a.pipes-explore-link')
