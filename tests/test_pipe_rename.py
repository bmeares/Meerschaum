#! /usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Tests for `Pipe.rename(...)` and connector `rename_pipe(...)` façades.
"""

from __future__ import annotations

import os
import json
import time
import pathlib
import subprocess
import sys

import pytest

import meerschaum as mrsm
from meerschaum.connectors.sql import SQLConnector


def _make_sqlite_connector(tmp_path: pathlib.Path, label: str = 'rename_py') -> SQLConnector:
    db_path = tmp_path / f'{label}.db'
    return SQLConnector(
        label=label,
        flavor='sqlite',
        database=str(db_path),
    )


def test_pipe_rename_sqlite_dry_run_in_place_mutation_and_reverse(tmp_path: pathlib.Path):
    conn = _make_sqlite_connector(tmp_path, 'py_ren_main')
    pipe = mrsm.Pipe(
        'plugin:py_src',
        'orig_metric',
        'loc_a',
        instance=conn,
        columns={'datetime': 'ts', 'id': 'id'},
        dtypes={'ts': 'datetime'},
    )
    ok, msg = pipe.register()
    assert ok, msg
    pipe_id_before = pipe.id
    assert pipe_id_before is not None

    ok, msg = pipe.sync([
        {'ts': '2025-01-01 00:00:00', 'id': 1, 'val': 10.0},
        {'ts': '2025-01-02 00:00:00', 'id': 2, 'val': 20.0},
    ])
    assert ok, msg
    assert pipe.get_rowcount() == 2

    # Dry run with return_report=True previews DDL, state tables, and writes nothing.
    dry_report = pipe.rename(
        metric_key='renamed_metric',
        location_key='None',
        target='renamed_metric_tbl',
        dry_run=True,
        return_report=True,
    )
    assert isinstance(dry_report, dict)
    assert dry_report['success'] is True
    assert dry_report['dry_run'] is True
    assert dry_report['new_target'] == 'renamed_metric_tbl'
    assert dry_report['ddl'], 'expected planned ALTER TABLE DDL'
    assert pipe.metric_key == 'orig_metric'
    assert pipe.location_key == 'loc_a'

    # Dry run with default return_report=False returns a SuccessTuple with preview info.
    dry_ok, dry_msg = pipe.rename(
        metric_key='renamed_metric',
        location_key='None',
        target='renamed_metric_tbl',
        dry_run=True,
    )
    assert dry_ok is True
    assert 'renamed_metric' in dry_msg or 'dry' in dry_msg.lower()
    assert pipe.metric_key == 'orig_metric'

    # Real rename updates `pipe` in place (keys, target, parameters, caches).
    ok, msg = pipe.rename(
        metric_key='renamed_metric',
        location_key='None',
        target='renamed_metric_tbl',
    )
    assert ok, msg
    assert pipe.connector_keys == 'plugin:py_src'
    assert pipe.metric_key == 'renamed_metric'
    assert pipe.location_key is None
    assert pipe.target == 'renamed_metric_tbl'
    assert pipe.id == pipe_id_before
    assert pipe.exists() is True
    assert pipe.get_rowcount() == 2

    # Old keys no longer exist.
    old_probe = mrsm.Pipe('plugin:py_src', 'orig_metric', 'loc_a', instance=conn)
    assert old_probe.exists() is False

    # Sync a new row on the renamed pipe, then reverse-rename back to original keys & table.
    ok, msg = pipe.sync([
        {'ts': '2025-01-03 00:00:00', 'id': 3, 'val': 30.0},
    ])
    assert ok, msg
    assert pipe.get_rowcount() == 3

    rev_report = pipe.rename(
        metric_key='orig_metric',
        location_key='loc_a',
        target='plugin_py_src_orig_metric_loc_a',
        return_report=True,
    )
    assert rev_report['success'] is True
    assert rev_report['pipe_id'] == str(pipe_id_before)
    assert pipe.metric_key == 'orig_metric'
    assert pipe.location_key == 'loc_a'
    assert pipe.target == 'plugin_py_src_orig_metric_loc_a'
    assert pipe.get_rowcount() == 3


def test_pipe_rename_location_clearing_and_same_instance_enforcement(tmp_path: pathlib.Path):
    conn = _make_sqlite_connector(tmp_path, 'py_ren_loc')
    pipe = mrsm.Pipe(
        'plugin:py_src',
        'loc_metric',
        'zone_1',
        instance=conn,
        columns={'datetime': 'ts', 'id': 'id'},
    )
    assert pipe.register()[0]
    assert pipe.sync([{'ts': '2025-02-01 00:00:00', 'id': 1}])[0]

    # Reject changing instance_keys to a different instance.
    ok, msg = pipe.rename(metric_key='other', instance_keys='sql:other_instance')
    assert ok is False
    assert 'same instance' in msg.lower() or 'instance' in msg.lower()
    assert pipe.metric_key == 'loc_metric'

    bad_report = pipe.rename(
        metric_key='other',
        instance_keys='sql:other_instance',
        return_report=True,
    )
    assert isinstance(bad_report, dict)
    assert bad_report['success'] is False

    # Passing the same instance_keys is accepted; location_key=None keeps current location.
    ok, msg = pipe.rename(
        metric_key='loc_metric_v2',
        location_key=None,
        instance_keys=pipe.instance_keys,
    )
    assert ok, msg
    assert pipe.metric_key == 'loc_metric_v2'
    assert pipe.location_key == 'zone_1'

    # Empty string clears location_key to None.
    ok, msg = pipe.rename(location_key='')
    assert ok, msg
    assert pipe.location_key is None
    assert pipe.get_rowcount() == 1

    # Set location_key, reject conflicting clear_location=True + non-empty location_key,
    # then clear explicitly with clear_location=True.
    ok, msg = pipe.rename(location_key='zone_2')
    assert ok, msg
    assert pipe.location_key == 'zone_2'

    conflict_ok, conflict_msg = pipe.rename(location_key='zone_3', clear_location=True)
    assert conflict_ok is False, conflict_msg
    assert pipe.location_key == 'zone_2'

    ok, msg = pipe.rename(clear_location=True)
    assert ok, msg
    assert pipe.location_key is None
    assert pipe.get_rowcount() == 1

    # Direct connector.rename_pipe façade returns structured report dict.
    direct = conn.rename_pipe(pipe, metric_key='loc_metric_v3', dry_run=True)
    assert isinstance(direct, dict)
    assert direct['success'] is True
    assert direct['dry_run'] is True


def test_pipe_rename_over_api_connector_round_trip(tmp_path: pathlib.Path):
    import socket
    import urllib.request
    from meerschaum.connectors.api import APIConnector

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]

    api_root = tmp_path / 'api_root'
    api_plugins = tmp_path / 'api_plugins'
    (api_root / 'sqlite').mkdir(parents=True, exist_ok=True)
    api_plugins.mkdir(parents=True, exist_ok=True)

    mrsm_cfg = json.dumps({
        'meerschaum': {'instance': 'sql:local'},
        'shell': {'updates': {'check': False}},
        'formatting': {'ansi': False, 'unicode': False},
    })
    env = {k: v for k, v in os.environ.items() if not k.startswith('MRSM_')}
    env.update({
        'MRSM_ROOT_DIR': str(api_root),
        'MRSM_PLUGINS_DIR': str(api_plugins),
        'MRSM_NO_UPDATE_CHECK': '1',
        'MRSM_CONFIG': mrsm_cfg,
        'PYTHONPATH': os.getcwd(),
    })

    proc = subprocess.Popen(
        [
            sys.executable,
            '-m',
            'meerschaum',
            'start',
            'api',
            '--no-auth',
            '--no-dash',
            '--no-webterm',
            '-p',
            str(port),
            '--host',
            '127.0.0.1',
            '-i',
            'sql:local',
        ],
        cwd=str(tmp_path),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 20.0
        ready = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                out, err = proc.communicate(timeout=5)
                raise AssertionError(
                    f'API server exited early ({proc.returncode}):\nSTDOUT:\n{out.decode()}\nSTDERR:\n{err.decode()}'
                )
            try:
                with urllib.request.urlopen(f'http://127.0.0.1:{port}/healthcheck', timeout=1.0) as resp:
                    if resp.status == 200:
                        ready = True
                        break
            except Exception:
                time.sleep(0.15)
        assert ready, 'API server did not become ready within 20s'

        api_conn = APIConnector(
            label='py_ren_api',
            host='127.0.0.1',
            port=port,
            protocol='http',
        )
        pipe = mrsm.Pipe(
            'plugin:py_api_src',
            'api_orig',
            'east',
            instance=api_conn,
            columns={'datetime': 'ts', 'id': 'id'},
        )
        ok, msg = pipe.register()
        assert ok, msg
        ok, msg = pipe.sync([
            {'ts': '2025-04-01 00:00:00', 'id': 1, 'val': 5.0},
            {'ts': '2025-04-02 00:00:00', 'id': 2, 'val': 6.0},
        ])
        assert ok, msg
        assert pipe.get_rowcount() == 2

        dry = pipe.rename(
            metric_key='api_moved',
            location_key='None',
            target='api_moved_tbl',
            dry_run=True,
            return_report=True,
        )
        assert dry['success'] is True
        assert dry['dry_run'] is True
        assert dry['new_target'] == 'api_moved_tbl'
        assert pipe.metric_key == 'api_orig'

        ok, msg = pipe.rename(
            metric_key='api_moved',
            location_key='None',
            target='api_moved_tbl',
        )
        assert ok, msg
        assert pipe.metric_key == 'api_moved'
        assert pipe.location_key is None
        assert pipe.target == 'api_moved_tbl'
        assert pipe.exists() is True
        assert pipe.get_rowcount() == 2

        old_probe = mrsm.Pipe('plugin:py_api_src', 'api_orig', 'east', instance=api_conn)
        assert old_probe.exists() is False
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


@pytest.mark.skipif(
    not os.environ.get('MRSM_TEST_TIMESCALE_URI'),
    reason='MRSM_TEST_TIMESCALE_URI not set',
)
def test_pipe_rename_timescaledb_compressed_hypertable_python_end_to_end(tmp_path: pathlib.Path):
    uri = os.environ['MRSM_TEST_TIMESCALE_URI']
    suffix = str(time.time_ns() % 1_000_000)
    ts_label = f'ts_py_ren_{suffix}'
    ts_instance = f'sql:{ts_label}'
    conn = SQLConnector(label=ts_label, uri=uri, flavor='timescaledb')
    schema = conn.schema or 'public'

    src_tbl = f'_mrsm_rs_test_py_ts_src_{suffix}'
    old_metric = f'ts_py_old_{suffix}'
    new_metric = f'ts_py_new_{suffix}'
    blocker_metric = f'ts_py_blk_{suffix}'
    old_target = f'_mrsm_rs_test_py_ts_old_{suffix}'
    new_target = f'_mrsm_rs_test_py_ts_new_{suffix}'

    def _query_int(sql: str) -> int:
        val = conn.value(sql)
        return int(val)

    old_pipe = mrsm.Pipe(
        ts_instance,
        old_metric,
        instance=conn,
        target=old_target,
        columns={'datetime': 'ts', 'id': 'sensor_id'},
        indices={'datetime': 'ts', 'id': 'sensor_id', 'reading_idx': 'reading'},
        dtypes={'ts': 'datetime64[us, UTC]', 'sensor_id': 'Int64', 'reading': 'float64'},
        upsert=True,
        parameters={
            'hypertable': True,
            'compress': {
                'after': '7 days',
                'segmentby': ['sensor_id'],
                'orderby': ['ts DESC'],
            },
            'sql': f'SELECT ts, sensor_id, reading FROM "{schema}"."{src_tbl}"',
        },
    )
    blocker_pipe = mrsm.Pipe(
        ts_instance,
        blocker_metric,
        instance=conn,
        columns={'datetime': 'ts'},
    )

    try:
        conn.exec(f'DROP TABLE IF EXISTS "{schema}"."{src_tbl}"')
        conn.exec(
            f'CREATE TABLE "{schema}"."{src_tbl}" '
            '(ts TIMESTAMPTZ NOT NULL, sensor_id BIGINT NOT NULL, reading DOUBLE PRECISION)'
        )
        conn.exec(
            f'INSERT INTO "{schema}"."{src_tbl}" VALUES '
            "('2024-01-01 00:00:00+00', 1, 10.5), "
            "('2024-01-02 00:00:00+00', 2, 20.5), "
            "('2024-02-01 00:00:00+00', 1, 30.5), "
            "('2024-02-02 00:00:00+00', 2, 40.5)"
        )

        assert old_pipe.register()[0]
        assert blocker_pipe.register()[0]
        assert old_pipe.sync([
            {'ts': '2024-01-01 00:00:00+00', 'sensor_id': 1, 'reading': 10.5},
            {'ts': '2024-01-02 00:00:00+00', 'sensor_id': 2, 'reading': 20.5},
            {'ts': '2024-02-01 00:00:00+00', 'sensor_id': 1, 'reading': 30.5},
            {'ts': '2024-02-02 00:00:00+00', 'sensor_id': 2, 'reading': 40.5},
        ])[0]

        comp_ok, comp_msg = old_pipe.compress()
        assert comp_ok, comp_msg

        # Seed engine operational state (definition hash, ledger, cursor, sync status) under old ref
        # in the instance's real `_mrsm_internal.mrsm_engine_*` tables.
        conn.exec('CREATE SCHEMA IF NOT EXISTS "_mrsm_internal"')
        old_ref = f'{ts_instance}|{ts_instance}|{old_metric}|None'
        state_pipe = mrsm.Pipe(
            'mrsm',
            'engine_state',
            instance=conn,
            temporary=True,
            target='mrsm_engine_state',
            columns={'primary': 'pipe_ref'},
            dtypes={'pipe_ref': 'string', 'definition_hash': 'string', 'updated': 'datetime'},
            upsert=True,
            parameters={'schema': '_mrsm_internal', 'hypertable': False},
        )
        ledger_pipe = mrsm.Pipe(
            'mrsm',
            'engine_ledger',
            instance=conn,
            temporary=True,
            target='mrsm_engine_ledger',
            columns={'datetime': 'created', 'pipe_ref': 'pipe_ref', 'seq': 'seq'},
            dtypes={'created': 'datetime', 'pipe_ref': 'string', 'seq': 'int', 'begin': 'json', 'end': 'json'},
            parameters={'schema': '_mrsm_internal', 'hypertable': False},
        )
        cursor_pipe = mrsm.Pipe(
            'mrsm',
            'engine_cursors',
            instance=conn,
            temporary=True,
            target='mrsm_engine_cursors',
            columns={'parent_ref': 'parent_ref', 'child_ref': 'child_ref'},
            dtypes={'parent_ref': 'string', 'child_ref': 'string', 'seq': 'int', 'role': 'string'},
            upsert=True,
            parameters={'schema': '_mrsm_internal', 'hypertable': False},
        )
        status_pipe = mrsm.Pipe(
            'mrsm',
            'engine_sync_status',
            instance=conn,
            temporary=True,
            target='mrsm_engine_sync_status',
            columns={'primary': 'pipe_ref'},
            dtypes={
                'pipe_ref': 'string',
                'connector_keys': 'string',
                'metric_key': 'string',
                'location_key': 'string',
                'instance_keys': 'string',
                'success': 'bool',
                'message': 'string',
            },
            upsert=True,
            parameters={'schema': '_mrsm_internal', 'hypertable': False},
        )
        assert state_pipe.sync([{
            'pipe_ref': old_ref,
            'definition_hash': 'v3:seed_hash',
            'updated': '2025-01-01 00:00:00',
        }])[0]
        assert ledger_pipe.sync([{
            'created': '2025-01-01 00:00:00',
            'pipe_ref': old_ref,
            'seq': 1,
            'begin': {'ts': '2024-01-01T00:00:00Z'},
            'end': {'ts': '2024-01-02T00:00:00Z'},
        }])[0]
        assert cursor_pipe.sync([{
            'parent_ref': old_ref,
            'child_ref': f'{ts_instance}|{ts_instance}|child_dummy|None',
            'seq': 1,
            'role': 'parent',
        }])[0]
        assert status_pipe.sync([{
            'pipe_ref': old_ref,
            'instance_keys': ts_instance,
            'connector_keys': ts_instance,
            'metric_key': old_metric,
            'location_key': None,
            'success': True,
            'message': 'ok',
        }])[0]

        pipe_id_before = old_pipe.id
        oid_before = _query_int(
            f"SELECT c.oid::bigint FROM pg_class c "
            f"JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = '{schema}' AND c.relname = '{old_target}'"
        )
        rows_before = _query_int(f'SELECT COUNT(*) FROM "{schema}"."{old_target}"')
        chunks_before = _query_int(
            f"SELECT COUNT(*) FROM timescaledb_information.chunks "
            f"WHERE hypertable_schema = '{schema}' AND hypertable_name = '{old_target}'"
        )
        compressed_before = _query_int(
            f"SELECT COUNT(*) FROM timescaledb_information.chunks "
            f"WHERE hypertable_schema = '{schema}' AND hypertable_name = '{old_target}' AND is_compressed"
        )
        policy_before = _query_int(
            f"SELECT COUNT(*) FROM timescaledb_information.jobs "
            f"WHERE proc_name = 'policy_compression' "
            f"AND hypertable_schema = '{schema}' AND hypertable_name = '{old_target}'"
        )
        indices_before = _query_int(
            f"SELECT COUNT(*) FROM pg_indexes "
            f"WHERE schemaname = '{schema}' AND tablename = '{old_target}'"
        )
        assert oid_before > 0
        assert rows_before == 4
        assert chunks_before >= 2
        assert compressed_before >= 1
        assert policy_before >= 1
        assert indices_before >= 1

        # Precondition refusal (destination keys exist) leaves old pipe completely intact.
        refused_ok, refused_msg = old_pipe.rename(metric_key=blocker_metric, target=new_target)
        assert refused_ok is False, refused_msg
        assert old_pipe.metric_key == old_metric
        assert _query_int(f'SELECT COUNT(*) FROM "{schema}"."{old_target}"') == 4

        # Atomic rename with target.
        report = old_pipe.rename(
            metric_key=new_metric,
            target=new_target,
            return_report=True,
        )
        assert report['success'] is True, report
        assert report['pipe_id'] == str(pipe_id_before)
        assert old_pipe.metric_key == new_metric
        assert old_pipe.target == new_target
        assert old_pipe.id == pipe_id_before

        oid_after = _query_int(
            f"SELECT c.oid::bigint FROM pg_class c "
            f"JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = '{schema}' AND c.relname = '{new_target}'"
        )
        rows_after = _query_int(f'SELECT COUNT(*) FROM "{schema}"."{new_target}"')
        chunks_after = _query_int(
            f"SELECT COUNT(*) FROM timescaledb_information.chunks "
            f"WHERE hypertable_schema = '{schema}' AND hypertable_name = '{new_target}'"
        )
        compressed_after = _query_int(
            f"SELECT COUNT(*) FROM timescaledb_information.chunks "
            f"WHERE hypertable_schema = '{schema}' AND hypertable_name = '{new_target}' AND is_compressed"
        )
        policy_after = _query_int(
            f"SELECT COUNT(*) FROM timescaledb_information.jobs "
            f"WHERE proc_name = 'policy_compression' "
            f"AND hypertable_schema = '{schema}' AND hypertable_name = '{new_target}'"
        )
        indices_after = _query_int(
            f"SELECT COUNT(*) FROM pg_indexes "
            f"WHERE schemaname = '{schema}' AND tablename = '{new_target}'"
        )

        assert oid_after == oid_before
        assert rows_after == rows_before
        assert chunks_after == chunks_before
        assert compressed_after == compressed_before
        assert policy_after == policy_before
        assert indices_after == indices_before

        # Verify zero leftover old_ref rows in operational engine state tables.
        new_ref = f'{ts_instance}|{ts_instance}|{new_metric}|None'
        for sp, col in (
            (state_pipe, 'pipe_ref'),
            (ledger_pipe, 'pipe_ref'),
            (cursor_pipe, 'parent_ref'),
            (status_pipe, 'pipe_ref'),
        ):
            docs = sp.get_docs()
            old_rows = [d for d in docs if d.get(col) == old_ref]
            new_rows = [d for d in docs if d.get(col) == new_ref]
            assert len(old_rows) == 0, f'leftover old_ref in {sp.metric_key}: {old_rows}'
            assert len(new_rows) >= 1, f'missing moved new_ref in {sp.metric_key}'

        # Verify compose explain --force --fail-on-flush succeeds with forward diff, zero clears.
        project_dir = tmp_path / 'compose_ts'
        project_dir.mkdir(parents=True, exist_ok=True)
        root_dir = tmp_path / 'mrsm_root'
        plugins_dir = tmp_path / 'mrsm_plugins'
        root_dir.mkdir(parents=True, exist_ok=True)
        plugins_dir.mkdir(parents=True, exist_ok=True)
        (project_dir / 'mrsm-compose.yaml').write_text(
            f"""project_name: py_ts_rename
config:
  meerschaum:
    instance: {ts_instance}
pipes:
  - connector: {ts_instance}
    metric: {new_metric}
    target: {new_target}
    parameters:
      columns:
        datetime: ts
        id: sensor_id
      indices:
        datetime: ts
        id: sensor_id
        reading_idx: reading
      dtypes:
        ts: "datetime64[us, UTC]"
        sensor_id: Int64
        reading: float64
      upsert: true
      hypertable: true
      compress:
        after: "7 days"
        segmentby: [sensor_id]
        orderby: ["ts DESC"]
      sql: 'SELECT ts, sensor_id, reading + 0.5 AS reading FROM "{schema}"."{src_tbl}"'
""",
            encoding='utf-8',
        )
        mrsm_cfg = json.dumps({
            'meerschaum': {
                'instance': ts_instance,
            },
            'shell': {'updates': {'check': False}},
            'formatting': {'ansi': False, 'unicode': False},
        })
        env = {k: v for k, v in os.environ.items() if not k.startswith('MRSM_')}
        env.update({
            'MRSM_ROOT_DIR': str(root_dir),
            'MRSM_PLUGINS_DIR': str(plugins_dir),
            'MRSM_NO_UPDATE_CHECK': '1',
            'MRSM_CONFIG': mrsm_cfg,
            f'MRSM_SQL_{ts_label.upper()}': json.dumps({
                'uri': uri,
                'flavor': 'timescaledb',
            }),
            'PYTHONPATH': os.getcwd(),
        })
        proc = subprocess.run(
            [sys.executable, '-m', 'meerschaum', 'compose', 'explain', '--force', '--fail-on-flush'],
            cwd=str(project_dir),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f'STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}'

        # Incremental sync succeeds after rename.
        ok, msg = old_pipe.sync([
            {'ts': '2025-03-01 00:00:00+00', 'sensor_id': 3, 'reading': 50.5},
        ])
        assert ok, msg
        assert _query_int(f'SELECT COUNT(*) FROM "{schema}"."{new_target}"') == 5
    finally:
        try:
            old_pipe.delete(drop=True)
        except Exception:
            pass
        try:
            blocker_pipe.delete(drop=True)
        except Exception:
            pass
        try:
            conn.exec(f'DROP TABLE IF EXISTS "{schema}"."{src_tbl}"')
        except Exception:
            pass
