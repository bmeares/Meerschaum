"""
The instance façade reuses one connection pool per connector.

Repeated reads (`exists`, `get_rowcount`, `get_sync_time`, `get_data`, `get_columns_types`)
on one pipe, and on fresh `Pipe` objects with the same keys, must share the read pool's one
slot: never more than one PostgreSQL session at a time, and far fewer sessions than reads. The
pool or the server may still replace a session now and then. Only the read connector carries the
unique `application_name` counted in `pg_stat_activity`.

Runs against PostgreSQL (the `postgis` test container) when `postgis` is in `MRSM_TEST_FLAVORS`.
Schema `w9u`.
"""

from tests._ports import service_port
from tests._schema import create_schema

import os
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest

import meerschaum as mrsm
from meerschaum import _core

PG_BASE_URI = f"postgresql://test:test1234@localhost:{service_port('postgis')}/testdb"
SCHEMA = 'w9u'

pytestmark = pytest.mark.skipif(
    'postgis' not in [
        f.strip() for f in os.environ.get('MRSM_TEST_FLAVORS', '').split(',')
    ],
    reason="needs the postgis test container (MRSM_TEST_FLAVORS=postgis)",
)


def _backend_pids(observer, app_name: str) -> set:
    df = observer.read(
        "SELECT pid FROM pg_stat_activity "
        f"WHERE application_name = '{app_name}' AND datname = current_database()"
    )
    return set(int(pid) for pid in df['pid']) if df is not None else set()


def test_repeated_reads_share_one_pooled_connection():
    app_name = f"w9u_pool_{uuid.uuid4().hex[:10]}"
    label = f"w9u_pool_{uuid.uuid4().hex[:6]}"
    observer = mrsm.get_connector(
        'sql', label + '_obs', uri=PG_BASE_URI, schema=SCHEMA,
    )
    create_schema(observer, SCHEMA)
    pipe_keys = ('w9u', 'pool', label)
    ### Sync and its background writes may leave extra idle backends in a warm pool.
    ### Keep them on the observer so only reads contribute to the connection count.
    mrsm.Pipe(*pipe_keys, instance=observer).delete()
    setup_pipe = mrsm.Pipe(*pipe_keys, instance=observer, columns={'datetime': 'ts', 'id': 'id'})
    base = datetime(2024, 1, 1, tzinfo=timezone.utc)
    success, msg = setup_pipe.sync([
        {'ts': base + timedelta(minutes=i), 'id': i % 3, 'val': float(i)}
        for i in range(12)
    ])
    assert success, msg

    def read_round(p):
        assert p.exists()
        assert p.get_rowcount() == 12
        assert p.get_sync_time() == base + timedelta(minutes=11)
        assert len(p.get_data()) == 12
        assert p.get_columns_types()

    try:
        ### Finish setup's background status/metrics writes and their cold initialization
        ### before measuring connections opened by reads.
        _core.flush_sync_statuses(timeout=10.0)
        ### SQLx checks a returned connection asynchronously. A larger pool can
        ### legitimately grow while that check runs, even with sequential callers.
        ### One slot makes the next read wait for the same backend to be returned.
        conn = mrsm.get_connector(
            'sql', label,
            uri=f"{PG_BASE_URI}?application_name={app_name}",
            schema=SCHEMA,
            pool_size=1, max_overflow=0,
        )
        pipe = mrsm.Pipe(*pipe_keys, instance=conn)
        ### A façade that connects per call, or per `Pipe`, would show a new session in every round.
        rounds, sessions = 18, []
        for _ in range(rounds):
            read_round(pipe)
            read_round(mrsm.Pipe(*pipe_keys, instance=conn))
            pids = _backend_pids(observer, app_name)
            ### The server lists a replaced session until its process has exited.
            deadline = time.monotonic() + 5.0
            while len(pids) > 1 and time.monotonic() < deadline:
                time.sleep(0.1)
                pids = _backend_pids(observer, app_name)
            assert len(pids) <= 1, f"the pool has one slot, got the sessions {sorted(pids)}"
            sessions.extend(pids)
        assert sessions, "the reads never used the pool's connection"
        assert len(set(sessions)) <= 3, f"{rounds} rounds of reads used the sessions {sessions}"
    finally:
        setup_pipe.delete()
