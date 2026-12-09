"""
`mrsm.get_connector('plugin:<name>')` for a plugin that is not installed: one line naming the
plugin and the command that installs it from the configured repository, and no traceback.
"""

import uuid

import meerschaum as mrsm


def test_a_plugin_that_is_not_installed_is_named_in_one_line(capsys):
    name = 'not_installed_' + uuid.uuid4().hex[:8]
    repository = mrsm.get_config('meerschaum', 'repository')
    mrsm.get_connector('plugin:example')  # Load the plugins first: their output is not ours.
    capsys.readouterr()
    assert mrsm.get_connector('plugin:' + name) is None
    printed = capsys.readouterr()
    output = printed.out + printed.err
    assert (
        f"Plugin '{name}' is not installed. Install it with "
        f"`mrsm install plugins {name} -r {repository}`."
    ) in output, output
    assert 'Traceback' not in output, output
    assert 'Exception when creating connector' not in output, output
