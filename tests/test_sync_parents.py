"""SQL parent predicates in bounded syncs."""
from uuid import uuid4

import meerschaum as mrsm
from meerschaum import Pipe


def test_union_parent_pushdown(tmp_path):
    """Bound each branch before aggregating, including repeated table references."""
    conn = mrsm.get_connector(
        'sql', 'union_' + uuid4().hex, flavor='sqlite', database=str(tmp_path / 'union.db'),
    )
    parents = []
    for metric, column in [('events', 'ts'), ('events_more', 'stamp'), ('unused', 'dt')]:
        parent = Pipe(
            'source', metric, instance=conn, target=metric,
            columns={'datetime': column}, dtypes={column: 'int'}, precision='second',
        )
        success, msg = parent.sync([{column: n} for n in range(4)])
        assert success, msg
        parents.append(parent)
    child = Pipe(
        conn, 'combined', instance=conn, parents=parents,
        columns={'datetime': 'ts', 'id': 'label'}, dtypes={'ts': 'int'}, precision='second',
        parameters={'sql': """
            SELECT MIN(events.ts) AS ts, 'events' AS label, COUNT(*) AS n FROM events
            UNION ALL
            SELECT MIN(stamp), 'events_more', COUNT(*) FROM "events_more"
            UNION ALL
            SELECT MIN(events_more.stamp), 'unused', COUNT(*) FROM events_more
        """},
    )
    assert '_mrsm_pushdown' not in conn.get_pipe_metadef(child, begin=None)
    query = conn.get_pipe_metadef(child, begin=1, end=3)
    assert query.count('WHERE') == 2, query
    for column in ('ts', 'stamp'):
        assert f'"{column}" >=' in query and f'"{column}" <' in query
    success, msg = child.sync(begin=1, end=3)
    assert success, msg
    rows = child.get_data()
    assert sorted(zip(rows['label'], rows['ts'], rows['n'])) == [
        ('events', 1, 2), ('events_more', 1, 2), ('unused', 1, 2),
    ]


def test_join_parent_pushdown(tmp_path):
    """Use each parent's axis and leave static tables untouched."""
    conn = mrsm.get_connector(
        'sql', 'join_' + uuid4().hex, flavor='sqlite', database=str(tmp_path / 'join.db'),
    )
    dates = Pipe('source', 'dates', instance=conn, target='dates',
                 columns={'datetime': 'dt'}, dtypes={'dt': 'datetime'})
    epochs = Pipe('source', 'epochs', instance=conn, target='epochs',
                  columns={'datetime': 'ms'}, dtypes={'ms': 'int'}, precision='millisecond')
    labels = Pipe('source', 'labels', instance=conn, target='labels', columns={'id': 'id'})
    for pipe in (dates, epochs, labels):
        success, msg = pipe.register()
        assert success, msg
    child = Pipe(
        conn, 'joined', instance=conn, parents=[labels, dates, epochs],
        columns={'datetime': 'ts'}, dtypes={'ts': 'int'}, precision='second',
        parameters={'sql': """
            SELECT e.ms / 1000 AS ts FROM labels l
            JOIN dates d ON l.id = d.id
            JOIN epochs e ON d.id = e.id
        """},
    )
    query = conn.get_pipe_metadef(child, begin=1, end=3)
    assert query.count('WHERE') == 2 and 'FROM labels l' in query, query
    assert '"ms" >= 1000' in query and '"ms" < 3000' in query, query
    assert '1970-01-01 00:00:01' in query and '1970-01-01 00:00:03' in query, query
