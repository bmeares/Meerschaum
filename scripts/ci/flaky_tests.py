#!/usr/bin/env python3
"""List the Rust tests that passed only on their retry (nextest's JUnit report) in the job summary."""

import os
from pathlib import Path
import sys
from xml.etree import ElementTree


def flaky_tests(report):
    return sorted(f"{case.get('classname')} {case.get('name')}"
                  for case in ElementTree.parse(report).iter('testcase')
                  if case.find('flakyFailure') is not None or case.find('flakyError') is not None)


def main(report):
    if not report.is_file():
        return
    for name in (names := flaky_tests(report)):
        print(f'::warning title=Flaky test::{name} passed only on its retry')
    summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if names and summary:
        with open(summary, 'a') as stream:
            stream.write('### Flaky Rust tests (passed only on their retry)\n\n'
                         + ''.join(f'- `{name}`\n' for name in names))


if __name__ == '__main__':
    main(Path(sys.argv[1]))
