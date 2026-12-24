#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Test pipe maintenance operations: `get_size()`, `vacuum()`, `analyze()`, `compress()`, and
`decompress()`, plus their corresponding actions (`vacuum`, `analyze`, `compress`, `decompress`).
"""

import pytest
from datetime import datetime

import meerschaum as mrsm
from meerschaum.actions import actions

from tests import debug
from tests.connectors import (
    conns,
    get_flavors,
    get_sql_flavors,
    UNMAINTAINED_FLAVORS,
    VACUUMABLE_FLAVORS,
    ANALYZABLE_FLAVORS,
    FULL_VACUUM_FLAVORS,
    COMPRESSIBLE_FLAVORS,
)

### Flavors with a portable per-table size query in `SQLConnector.get_pipe_size`.
SIZE_FLAVORS = {
    'timescaledb', 'timescaledb-ha', 'postgresql', 'postgis', 'citus', 'cockroachdb',
    'mysql', 'mariadb', 'mssql', 'sqlite', 'geopackage',
}

MAINTAINED = pytest.mark.parametrize('flavor', get_sql_flavors(excluding=UNMAINTAINED_FLAVORS))

### Compressible flavors whose compression statement is edition-independent and thus reliable in
### CI. MSSQL `DATA_COMPRESSION` depends on the server edition, so we only smoke-test it.
RELIABLE_COMPRESS_FLAVORS = {'timescaledb', 'timescaledb-ha', 'mysql', 'mariadb'}


def _build_synced_pipe(conn, location: str, rows: int = 100):
    """Register and sync a small stress pipe used as a maintenance target."""
    pipe = mrsm.Pipe('plugin:stress', 'test', location, instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'plugin:stress', 'test', location,
        instance=conn,
        columns=['datetime', 'id'],
        parameters={'fetch': {'rows': rows, 'id': 3}},
    )
    success, msg = pipe.sync(
        begin=datetime(2023, 1, 1), end=datetime(2023, 1, 2), debug=debug,
    )
    assert success, msg
    return pipe


def _assert_success_tuple(result):
    assert isinstance(result, tuple), result
    assert len(result) == 2, result
    assert isinstance(result[0], bool), result
    assert isinstance(result[1], str), result


@MAINTAINED
def test_get_size(flavor: str):
    """`Pipe.get_size()` returns a positive byte count on size-supporting flavors."""
    conn = conns[flavor]
    pipe = _build_synced_pipe(conn, 'maintenance_size')
    size = pipe.get_size(debug=debug)
    if conn.flavor in SIZE_FLAVORS:
        assert isinstance(size, int), f"Expected an int size, got {size!r}."
        assert size > 0, f"Expected a positive size, got {size}."
    else:
        assert size is None or isinstance(size, int)


@MAINTAINED
def test_vacuum(flavor: str):
    """`Pipe.vacuum()` reclaims space without dropping rows on vacuumable flavors."""
    conn = conns[flavor]
    pipe = _build_synced_pipe(conn, 'maintenance_vacuum')
    rowcount_before = pipe.get_rowcount(debug=debug)

    success, msg = pipe.vacuum(debug=debug)
    _assert_success_tuple((success, msg))
    if conn.flavor in VACUUMABLE_FLAVORS:
        assert success, msg
        ### Vacuuming must never lose data.
        assert pipe.get_rowcount(debug=debug) == rowcount_before
    else:
        assert not success and 'not supported' in msg, msg


@pytest.mark.parametrize("flavor", get_sql_flavors(FULL_VACUUM_FLAVORS))
def test_vacuum_full(flavor: str):
    """`Pipe.vacuum(full=True)` succeeds on PostgreSQL-family flavors."""
    conn = conns[flavor]
    pipe = _build_synced_pipe(conn, 'maintenance_vacuum_full')
    rowcount_before = pipe.get_rowcount(debug=debug)
    success, msg = pipe.vacuum(full=True, debug=debug)
    assert success, msg
    assert pipe.get_rowcount(debug=debug) == rowcount_before


@MAINTAINED
def test_analyze(flavor: str):
    """`Pipe.analyze()` refreshes planner statistics without touching data."""
    conn = conns[flavor]
    pipe = _build_synced_pipe(conn, 'maintenance_analyze')
    rowcount_before = pipe.get_rowcount(debug=debug)

    success, msg = pipe.analyze(debug=debug)
    _assert_success_tuple((success, msg))
    if conn.flavor in ANALYZABLE_FLAVORS:
        assert success, msg
        assert pipe.get_rowcount(debug=debug) == rowcount_before
    else:
        assert not success and 'not supported' in msg, msg


@MAINTAINED
def test_compress(flavor: str):
    """`Pipe.compress()` succeeds on reliably-compressible flavors without losing data."""
    conn = conns[flavor]
    pipe = _build_synced_pipe(conn, 'maintenance_compress')
    rowcount_before = pipe.get_rowcount(debug=debug)

    success, msg = pipe.compress(debug=debug)
    _assert_success_tuple((success, msg))
    if conn.flavor in RELIABLE_COMPRESS_FLAVORS:
        assert success, msg
        assert pipe.get_rowcount(debug=debug) == rowcount_before
    elif conn.flavor not in COMPRESSIBLE_FLAVORS:
        assert not success and 'not supported' in msg, msg


@MAINTAINED
def test_decompress(flavor: str):
    """`Pipe.decompress()` reverses `compress()` without losing data."""
    conn = conns[flavor]
    pipe = _build_synced_pipe(conn, 'maintenance_decompress')
    rowcount_before = pipe.get_rowcount(debug=debug)

    if conn.flavor in RELIABLE_COMPRESS_FLAVORS:
        compress_success, compress_msg = pipe.compress(debug=debug)
        assert compress_success, compress_msg

    success, msg = pipe.decompress(debug=debug)
    _assert_success_tuple((success, msg))
    if conn.flavor in RELIABLE_COMPRESS_FLAVORS:
        assert success, msg
        assert pipe.get_rowcount(debug=debug) == rowcount_before
        ### A decompressed table re-syncs cleanly and can be compressed again.
        recompress_success, recompress_msg = pipe.compress(debug=debug)
        assert recompress_success, recompress_msg
    elif conn.flavor not in COMPRESSIBLE_FLAVORS:
        assert not success and 'not supported' in msg, msg


@pytest.mark.parametrize("flavor", get_sql_flavors(UNMAINTAINED_FLAVORS))
def test_an_unmaintained_flavor_refuses_every_operation(flavor: str):
    """
    A flavor with no maintenance operation refuses each method and action, naming the flavor. One small
    synced pipe serves all of them: a missing table would be refused for another reason.
    """
    conn = conns[flavor]
    pipe = _build_synced_pipe(conn, 'maintenance_refused', rows=3)
    rowcount_before = pipe.get_rowcount(debug=debug)
    assert rowcount_before
    keys = dict(
        connector_keys=[pipe.connector_keys],
        metric_keys=[pipe.metric_key],
        location_keys=[pipe.location_key],
        mrsm_instance=str(pipe.instance_connector),
        yes=True,
        force=True,
    )
    for name in ('vacuum', 'analyze', 'compress', 'decompress'):
        success, msg = getattr(pipe, name)(debug=debug)
        _assert_success_tuple((success, msg))
        assert not success and 'not supported' in msg, (name, success, msg)
        _assert_success_tuple(actions[name](['pipes'], debug=debug, **keys))
    size = pipe.get_size(debug=debug)
    assert size is None or isinstance(size, int)
    assert pipe.get_rowcount(debug=debug) == rowcount_before


@pytest.mark.parametrize("flavor", get_flavors())
def test_unsupported_instance_maintenance(flavor: str):
    """Non-SQL instance connectors return a graceful failure rather than raising."""
    conn = conns[flavor]
    if conn.type != 'valkey':
        return
    pipe = mrsm.Pipe('plugin:stress', 'test', 'maintenance_unsupported', instance=conn)
    for method in ('vacuum', 'analyze', 'compress', 'decompress'):
        result = getattr(pipe, method)(debug=debug)
        _assert_success_tuple(result)
        assert not result[0], f"{method} should be unsupported for '{conn.type}'."


@MAINTAINED
def test_maintenance_actions(flavor: str):
    """The `vacuum`, `analyze`, `compress`, and `decompress` actions dispatch to the connector."""
    conn = conns[flavor]
    pipe = _build_synced_pipe(conn, 'maintenance_actions')
    mrsm_instance = str(pipe.instance_connector)
    keys = dict(
        connector_keys=[pipe.connector_keys],
        metric_keys=[pipe.metric_key],
        location_keys=[pipe.location_key],
        mrsm_instance=mrsm_instance,
        yes=True,
        force=True,
    )

    for action_name, supported in (
        ('vacuum', conn.flavor in VACUUMABLE_FLAVORS),
        ('analyze', conn.flavor in ANALYZABLE_FLAVORS),
        ('compress', conn.flavor in RELIABLE_COMPRESS_FLAVORS),
        ('decompress', conn.flavor in RELIABLE_COMPRESS_FLAVORS),
    ):
        success, msg = actions[action_name](['pipes'], debug=debug, **keys)
        _assert_success_tuple((success, msg))
        if supported:
            assert success, f"`{action_name} pipes` failed: {msg}"
