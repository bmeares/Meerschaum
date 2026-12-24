#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The password rule of the console's forms (it imports nothing else of the console).
"""

from __future__ import annotations

from meerschaum.utils.typing import Optional, SuccessTuple


def validate_password(password: Optional[str], confirm: Optional[str]) -> SuccessTuple:
    """A password long enough, typed twice the same."""
    from meerschaum._internal.static import STATIC_CONFIG
    min_length = STATIC_CONFIG['users']['min_password_length']
    if not password or len(password) < min_length:
        return False, f"Passwords must have at least {min_length} characters."
    if confirm is not None and password != confirm:
        return False, "The passwords do not match."
    return True, "Success"
