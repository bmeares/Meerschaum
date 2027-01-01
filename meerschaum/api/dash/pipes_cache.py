#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Server-side caches for the Pipes page. A refresh clears listings and statistics.
A change in viewer rights invalidates every cached listing.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict

from meerschaum.api.dash.viewer import register_invalidation_hook
from meerschaum.utils.typing import Any, Dict, Optional, Tuple

_cache_lock = threading.Lock()
_cache: Dict[Any, Tuple[float, Any]] = {}
_listings_lock = threading.Lock()
_listings: 'OrderedDict[Any, Dict[str, Any]]' = OrderedDict()


def _cache_get(key: Any, ttl: float) -> Any:
    with _cache_lock:
        entry = _cache.get(key, None)
    if entry is None:
        return None
    stored_at, value = entry
    if time.monotonic() - stored_at > ttl:
        with _cache_lock:
            _cache.pop(key, None)
        return None
    return value


def _cache_set(key: Any, value: Any) -> None:
    now = time.monotonic()
    with _cache_lock:
        if len(_cache) > 20_000:
            for stale_key in [k for k, (at, _) in _cache.items() if now - at > 300]:
                _cache.pop(stale_key, None)
        _cache[key] = (now, value)


def clear_cache(ref: Optional[str] = None) -> None:
    """Forget the listings, and the cached statistics (of one pipe, or of every pipe)."""
    with _listings_lock:
        _listings.clear()
    with _cache_lock:
        if ref is None:
            _cache.clear()
            return
        for key in [k for k in _cache if isinstance(k, tuple) and len(k) > 1 and k[1] == ref]:
            _cache.pop(key, None)


def _forget_listings(username: Optional[str]) -> None:
    """Read every listing again once anyone's rights change."""
    with _listings_lock:
        _listings.clear()


register_invalidation_hook(_forget_listings)
