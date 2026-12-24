#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""The console's password reset page, in process; `tests/console/test_password_reset.py` drives it."""

from tests.api_host._helpers import run_python, extract_json


def test_password_reset_refuses_an_unconfirmed_password(sandbox):
    """The submit callback checks the confirmation itself: the button's state is only a hint."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from unittest.mock import MagicMock, patch
from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash.callbacks.settings import password_reset as page
conn = MagicMock()
conn.edit_user.return_value = (True, 'Success')
good = 'correct-horse-1'
attempts = [(good, None), (good, ''), (good, 'correct-horse-2'), ('a', 'a'), (None, None), (good, good)]
edits = []
with patch.object(page, 'get_api_connector', return_value=conn), \\
     patch.object(page, 'get_username_from_session', return_value='bob'):
    for password, confirm in attempts:
        conn.edit_user.reset_mock()
        page.password_reset_button_click(1, password, confirm, {'session-id': 'x'})
        edits.append(conn.edit_user.call_count)
print('JSON:' + json.dumps({
    'edits': edits,
    'disabled': [page.validate_new_passwords_match(c, p)[2] for p, c in attempts],
}))
'''))
    assert out['edits'] == [0, 0, 0, 0, 0, 1]
    assert out['disabled'] == [True, True, True, True, True, False]
