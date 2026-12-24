"""The Rust job names every test that passed only on its retry."""

from scripts.ci import flaky_tests

REPORT = '''<testsuites><testsuite name="crate::suite">
<testcase name="steady" classname="crate::suite"/>
<testcase name="shaky" classname="crate::suite"><flakyFailure type="test failure"/></testcase>
<testcase name="broken" classname="crate::suite"><failure type="test failure"/></testcase>
</testsuite></testsuites>'''


def test_only_retried_passes_are_named(tmp_path, monkeypatch, capsys):
    report, summary = tmp_path / 'junit.xml', tmp_path / 'summary.md'
    report.write_text(REPORT)
    monkeypatch.setenv('GITHUB_STEP_SUMMARY', str(summary))
    flaky_tests.main(report)
    assert '- `crate::suite shaky`' in summary.read_text()
    output = capsys.readouterr().out
    assert 'shaky' in output and 'steady' not in output and 'broken' not in output


def test_a_run_that_never_reached_the_tests_has_no_report(tmp_path):
    flaky_tests.main(tmp_path / 'missing.xml')
