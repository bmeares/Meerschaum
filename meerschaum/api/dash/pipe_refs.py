#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
A `pipe_ref` (`instance|connector_keys|metric_key|location_key`), which names a pipe in the
engine's graphs, runs and events and in a Pipeline's members: made, split, labelled and linked.

A pipe a viewer may not see has a `__hidden__:<n>` ref instead (`meerschaum.api.dash.access`
decides which pipes those are).
"""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Optional, Tuple


def pipe_ref(instance_keys: str, connector_keys: Any, metric_key: Any, location_key: Any) -> str:
    """A pipe's `pipe_ref` without its instance's keys parsed (`instance|ck|mk|lk`)."""
    return '|'.join((str(instance_keys), str(connector_keys), str(metric_key), str(location_key)))


def ref_from_pipe(pipe: mrsm.Pipe) -> str:
    """The engine's reference for a Pipe, including its instance."""
    return pipe_ref(pipe.instance_keys, pipe.connector_keys, pipe.metric_key, pipe.location_key)


def split_ref(pipe_ref: str) -> Tuple[str, str, str, Optional[str]]:
    """
    Split a `pipe_ref` (`instance|connector_keys|metric_key|location_key`).
    """
    instance_keys, connector_keys, metric_key, location_key = pipe_ref.split('|', 3)
    return instance_keys, connector_keys, metric_key, (None if location_key == 'None' else location_key)


#: The prefix of a pipe a viewer may not see, as runs, events and graphs name it
#: (`__hidden__:1`, `__hidden__:2`, ...): its keys never reach the page.
HIDDEN_PREFIX: str = '__hidden__'

#: How a pipe the viewer may not see is named (a graph's node, a run's stage).
HIDDEN_LABEL: str = 'Hidden pipe'


def is_hidden_ref(pipe_ref: Any) -> bool:
    """Whether a `pipe_ref` stands for a pipe the viewer may not see."""
    return str(pipe_ref or '').startswith(HIDDEN_PREFIX)


def hidden_label(count: int) -> str:
    """`1 hidden pipe`, `3 hidden pipes`."""
    return f"{count} hidden pipe{'s' if count != 1 else ''}"


def ref_label(pipe_ref: str) -> str:
    """The official Pipe representation, including a non-default instance."""
    if is_hidden_ref(pipe_ref):
        number = str(pipe_ref)[len(HIDDEN_PREFIX):].lstrip(':')
        return HIDDEN_LABEL + (f" {number}" if number else '')
    if pipe_ref.count('|') < 3:
        ### A canvas placeholder (`__upstream__`), not a Pipe.
        return pipe_ref
    instance, connector, metric, location = split_ref(pipe_ref)
    return str(mrsm.Pipe(connector, metric, location, instance=instance))


def pipe_href(pipe_ref: str) -> str:
    """
    The console path of a pipe's card.
    """
    from urllib.parse import quote
    instance_keys, connector_keys, metric_key, location_key = split_ref(pipe_ref)
    parts = [connector_keys, metric_key] + ([location_key] if location_key is not None else [])
    return '/dash/pipes/' + '/'.join(quote(part, safe='') for part in parts) + (
        '?instance=' + quote(instance_keys, safe='')
    )
