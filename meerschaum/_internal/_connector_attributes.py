"""Connector attributes passed to Rust and Python workers."""

from __future__ import annotations

from typing import Any


def _plain_value(value: Any) -> bool:
    """Whether a connector attribute is data that can cross to Rust and to a worker."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return True
    if isinstance(value, (list, tuple)):
        return all(_plain_value(item) for item in value)
    if isinstance(value, dict):
        return all(isinstance(k, str) and _plain_value(v) for k, v in value.items())
    return False
