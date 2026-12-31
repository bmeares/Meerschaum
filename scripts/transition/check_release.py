"""Compare one v4.1.4 SQLite pipe with the same pipe reopened by an installed candidate wheel."""

import json
import os
from pathlib import Path
import subprocess
import sys


def sync_row(which):
    import meerschaum as mrsm
    if which == 'v4':
        assert mrsm.__version__ == '4.1.4'
    else:
        assert mrsm.__version__.startswith('5.')
    conn = mrsm.get_connector('sql:trn')
    assert Path(conn.value("SELECT file FROM pragma_database_list WHERE name='main'")).resolve() == Path(
        os.environ['MRSM_TRANSITION_DB']
    ).resolve()
    pipe = mrsm.Pipe('sql:trn', 'upgrade', instance=conn, columns={'id': 'id'})
    row_id = 1 if which == 'v4' else 2
    result = pipe.sync([{'id': row_id, 'value': 41 + row_id}])
    assert result[0], result[1]
    if which == 'v5':
        assert pipe.get_rowcount() == 2


def compare():
    from common import HERE, Run, SCRATCH, prepare_v4
    from stage_v5 import Findings, snapshots
    (SCRATCH / 'tmp').mkdir(parents=True, exist_ok=True)
    prepare_v4()
    run = Run(SCRATCH / 'work' / 'run-release')
    (run.work / 'spec_pipes.json').write_text(json.dumps({
        'pipes': [{'instance': 'sql:trn', 'ck': 'sql:trn', 'mk': 'upgrade', 'lk': None}],
    }))
    findings = Findings(run)
    for which, tag in [('v4', 'installed'), ('v5', 'continued')]:
        run.py(which, Path(__file__).resolve(), which, check=True,
               extra_env={'MRSM_TRANSITION_DB': SCRATCH / 'scratch.db'})
        snapshots(run, findings, tag)
    subprocess.run([sys.executable, HERE / 'report.py', '--strict', 'run-release'], check=True)


if __name__ == '__main__':
    if sys.argv[1:] in (['v4'], ['v5']):
        sync_row(sys.argv[1])
    else:
        compare()
