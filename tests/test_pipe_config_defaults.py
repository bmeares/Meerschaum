#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Python `Pipe` honors live `pipes:*` config defaults (`pipes:parameters:verify:chunk_minutes`,
`pipes:autotime:column_name_if_datetime_missing`, and `pipes:cache:enabled`), matching
`PipeDefaults::from_config` on the Rust side.
"""

from __future__ import annotations

import copy
import datetime
import os
import uuid

import pytest

import meerschaum as mrsm
from meerschaum.config import get_config, set_config
from meerschaum.config._patch import apply_patch_to_config


def _restore_config(snapshot: dict) -> None:
    set_config(copy.deepcopy(snapshot))


def test_pipe_get_chunk_interval_reads_live_config():
    original = copy.deepcopy(get_config())
    try:
        patched = apply_patch_to_config(
            original,
            {'pipes': {'parameters': {'verify': {'chunk_minutes': 1440}}}},
        )
        set_config(patched)

        pipe = mrsm.Pipe(
            'plugin:cfg_test', 'chunk_default',
            instance='sql:main',
            columns={'datetime': 'ts'},
        )
        assert pipe.get_chunk_interval() == datetime.timedelta(days=1)

        patched2 = apply_patch_to_config(
            original,
            {'pipes': {'parameters': {'verify': {'chunk_minutes': 10080}}}},
        )
        set_config(patched2)
        assert pipe.get_chunk_interval() == datetime.timedelta(days=7)

        # Explicit pipe parameter overrides config default.
        explicit = mrsm.Pipe(
            'plugin:cfg_test', 'chunk_explicit',
            instance='sql:main',
            columns={'datetime': 'ts'},
            parameters={'verify': {'chunk_minutes': 60}},
        )
        assert explicit.get_chunk_interval() == datetime.timedelta(hours=1)
    finally:
        _restore_config(original)


def test_pipe_autotime_and_cache_defaults_read_live_config():
    original = copy.deepcopy(get_config())
    try:
        patched = apply_patch_to_config(
            original,
            {
                'pipes': {
                    'autotime': {'column_name_if_datetime_missing': 'recorded_at'},
                    'cache': {'enabled': False},
                },
            },
        )
        set_config(patched)

        pipe = mrsm.Pipe(
            'plugin:cfg_test', 'autotime_cache',
            instance='sql:main',
            autotime=True,
            dtypes={'recorded_at': 'datetime64[ms]'},
        )
        assert pipe.tzinfo is None
        assert pipe.precision['unit'] == 'millisecond'
        assert pipe.cache is False

        # Re-enabling cache default restores default cache=True when unset on the pipe.
        patched_on = apply_patch_to_config(
            original,
            {
                'pipes': {
                    'autotime': {'column_name_if_datetime_missing': 'event_ts'},
                    'cache': {'enabled': True},
                },
            },
        )
        set_config(patched_on)
        pipe2 = mrsm.Pipe(
            'plugin:cfg_test', 'autotime_cache_on',
            instance='sql:main',
            autotime=True,
            dtypes={'event_ts': 'datetime64[s, UTC]'},
        )
        assert pipe2.tzinfo is not None
        assert pipe2.precision['unit'] == 'second'
        assert pipe2.cache is True
    finally:
        _restore_config(original)


def test_pipe_chunk_interval_matches_timescaledb_hypertable():
    uri = os.environ.get('MRSM_TEST_TIMESCALE_URI', '').strip()
    if not uri:
        pytest.skip("MRSM_TEST_TIMESCALE_URI is not set")

    original = copy.deepcopy(get_config())
    label = f"ts_cfg_{uuid.uuid4().hex[:8]}"
    pipe = None
    try:
        patched = apply_patch_to_config(
            original,
            {'pipes': {'parameters': {'verify': {'chunk_minutes': 1440}}}},
        )
        set_config(patched)

        conn = mrsm.get_connector('sql', label, uri=uri, flavor='timescaledb')
        metric = f"m_{uuid.uuid4().hex[:8]}"
        pipe = mrsm.Pipe(
            'plugin:cfg_test', metric,
            instance=conn,
            columns={'datetime': 'ts', 'id': 'id'},
        )
        ok, msg = pipe.sync([
            {'ts': datetime.datetime(2026, 1, 1, 0, 0, tzinfo=datetime.timezone.utc), 'id': 1},
        ])
        assert ok, msg
        assert pipe.get_chunk_interval() == datetime.timedelta(days=1)

        interval_seconds = conn.value(
            f"SELECT EXTRACT(EPOCH FROM time_interval)::bigint "
            f"FROM timescaledb_information.dimensions "
            f"WHERE hypertable_name = '{pipe.target}' LIMIT 1"
        )
        assert int(interval_seconds) == 86400
    finally:
        if pipe is not None:
            try:
                pipe.delete()
            except Exception:
                pass
        _restore_config(original)
