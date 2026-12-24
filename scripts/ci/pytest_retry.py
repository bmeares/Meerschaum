"""Give the failed tests of a lane one more try, and say which passed only then.

`scripts/test.sh` loads this module as a plugin into a lane's main pytest run, which records what
failed (`--mrsm-failures`), and calls `python -m scripts.ci.pytest_retry <that file> -- <pytest
arguments>` after a failed run, while the lane's services are still up. The retry is a new pytest
process with new fixtures and one worker.

A lane stays red without a retry on a nightly run (it is where flakes are counted), after a crash or
a collection error, when more than `MOST` tests failed, and when a test about access, credentials or
lost data failed (`pytest_shard.is_protected`): such a test may never need luck to pass.
"""

import json
import os
from pathlib import Path
import subprocess
import sys
from xml.etree import ElementTree

import pytest

from scripts.ci.pytest_shard import is_protected


MOST = 10


class FailureRecorder:
    def __init__(self, path):
        self.path, self.failed, self.broken = path, {}, []

    def pytest_runtest_logreport(self, report):
        if report.failed and report.when in ('setup', 'call', 'teardown'):
            self.failed[report.nodeid] = report.when
        elif report.failed:
            self.broken.append(f'{report.nodeid} crashed its worker')

    def pytest_collectreport(self, report):
        if report.failed:
            self.broken.append(f'{report.nodeid} was not collected')

    @pytest.hookimpl(trylast=True)
    def pytest_sessionfinish(self, session):
        option = session.config.option
        self.path.write_text(json.dumps({
            'scope': option.mrsm_scope, 'results': option.xmlpath and str(Path(option.xmlpath).absolute()),
            'failed': list(self.failed), 'broken': self.broken,
        }, indent=2) + '\n')


def pytest_addoption(parser):
    parser.addoption('--mrsm-failures', type=Path, default=None)


def pytest_configure(config):
    path = config.getoption('--mrsm-failures')
    if path and not hasattr(config, 'workerinput'):
        config.pluginmanager.register(FailureRecorder(path.absolute()))


def refusal(record):
    """Why the failures of a run are final, or None when they get their retry."""
    if record['scope'] == 'nightly':
        return 'a nightly run counts flaky tests as failures'
    if record['broken']:
        return record['broken'][0]
    if not record['failed']:
        return 'no test failed'
    if len(record['failed']) > MOST:
        return f"{len(record['failed'])} tests failed"
    protected = [nodeid for nodeid in record['failed'] if is_protected(nodeid)]
    return f'{protected[0]} is about access, credentials or lost data' if protected else None


def passed(results):
    """How many tests of a JUnit report ran and passed."""
    return sum(all(case.find(tag) is None for tag in ('skipped', 'failure', 'error'))
               for case in ElementTree.parse(results).iter('testcase'))


def mark_flaky(results):
    """Rename the failures of a report whose failed tests all passed on their retry, as nextest does."""
    tree = ElementTree.parse(results)
    for case in tree.iter('testcase'):
        for tag, flaky in (('failure', 'flakyFailure'), ('error', 'flakyError')):
            for entry in case.findall(tag):
                entry.tag = flaky
    for suite in tree.iter('testsuite'):
        suite.set('failures', '0')
        suite.set('errors', '0')
    tree.write(results, encoding='utf-8', xml_declaration=True)


def report_flaky(nodeids):
    for nodeid in nodeids:
        print(f'::warning title=Flaky test::{nodeid} passed only on its retry')
    summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if summary:
        with open(summary, 'a') as stream:
            stream.write('### Flaky Python tests (passed only on their retry)\n\n'
                         + ''.join(f'- `{nodeid}`\n' for nodeid in nodeids) + '\n')


def main(failures, pytest_args):
    if not failures.is_file():
        print('No retry: the run ended before it could record its failures', flush=True)
        return 1
    record = json.loads(failures.read_text())
    reason = refusal(record)
    if reason:
        print(f'No retry: {reason}', flush=True)
        return 1
    failed = record['failed']
    print(f'Retrying {len(failed)} failed tests once', flush=True)
    results = failures.with_name('retry-results.xml')
    code = subprocess.run([sys.executable, '-m', 'pytest', *pytest_args, '-n', '0',
                           f'--junitxml={results}', *failed]).returncode
    ### A test that is skipped on its retry proves nothing.
    if code or passed(results) != len(failed):
        return code or 1
    if record['results']:
        mark_flaky(record['results'])
    report_flaky(failed)
    return 0


if __name__ == '__main__':
    sys.exit(main(Path(sys.argv[1]), sys.argv[3:] if sys.argv[2:3] == ['--'] else sys.argv[2:]))
