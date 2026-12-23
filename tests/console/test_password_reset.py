#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The console's password reset page in a browser.
Opt-in (`MRSM_TEST_CONSOLE=1`); see `tests/console/conftest.py`.
"""

import pytest

pytestmark = pytest.mark.console


def test_password_reset_validates_both_fields(server, tab):
    tab.login()
    tab.goto('/dash/password-reset', '#password-reset-input')
    assert tab.page.locator('#password-reset-button').is_disabled()
    tab.page.fill('#password-reset-input', 'a')
    tab.page.wait_for_selector('#password-reset-input.is-invalid')
    tab.page.fill('#password-reset-input', 'a-new-correct-horse-2')
    tab.page.wait_for_selector('#password-reset-input.is-valid')
    tab.page.fill('#password-reset-confirm-input', 'something-else-entirely')
    tab.page.wait_for_selector('#password-reset-confirm-input.is-invalid')
    assert tab.page.locator('#password-reset-button').is_disabled()
    tab.page.fill('#password-reset-confirm-input', 'a-new-correct-horse-2')
    tab.page.wait_for_selector('#password-reset-confirm-input.is-valid')
    assert not tab.page.locator('#password-reset-button').is_disabled()
    ### Editing the first field, or clearing either one, needs a new match before submitting.
    match = 'a-new-correct-horse-2'
    for field, value in (
        ('#password-reset-input', 'another-correct-horse-3'),
        ('#password-reset-input', ''),
        ('#password-reset-confirm-input', ''),
    ):
        tab.page.fill(field, value)
        tab.page.wait_for_selector('#password-reset-button:disabled')
        tab.page.fill(field, match)
        tab.page.wait_for_selector('#password-reset-button:not(:disabled)')
    assert list(tab.errors) == [], tab.errors
