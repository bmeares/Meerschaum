"""Choose the configured pandas backend and import Rich and Dash components."""

from __future__ import annotations

from meerschaum.utils.typing import Any


def pandas_name() -> str:
    """
    Return the configured name for `pandas`.

    Below are the expected possible values:

    - 'pandas'
    - 'modin.pandas'
    - 'dask.dataframe'

    """
    from meerschaum.config import get_config
    pandas_module_name = get_config('system', 'connectors', 'all', 'pandas', patch=True)
    if pandas_module_name == 'modin':
        pandas_module_name = 'modin.pandas'
    elif pandas_module_name == 'dask':
        pandas_module_name = 'dask.dataframe'

    return pandas_module_name


def import_rich(
    lazy: bool = True,
    debug: bool = False,
    **kw: Any
) -> 'ModuleType':
    """
    Quality of life function for importing `rich`.
    """
    from meerschaum.utils import packages
    from meerschaum.utils.formatting import ANSI, UNICODE
    ## need typing_extensions for `from rich import box`
    typing_extensions = packages.attempt_import(
        'typing_extensions', lazy=False, debug=debug
    )
    pygments = packages.attempt_import(
        'pygments', lazy=False,
    )
    rich = packages.attempt_import(
        'rich', lazy=lazy,
        **kw
    )
    return rich


def _dash_less_than_2(**kw) -> bool:
    from meerschaum.utils import packages
    dash = packages.attempt_import('dash', **kw)
    if dash is None:
        return None
    packaging_version = packages.attempt_import('packaging.version', **kw)
    return (
        packaging_version.parse(dash.__version__) <
        packaging_version.parse('2.0.0')
    )


def import_dcc(warn=False, **kw) -> 'ModuleType':
    """
    Import Dash Core Components (`dcc`).
    """
    from meerschaum.utils import packages
    return (
        packages.attempt_import('dash_core_components', warn=warn, **kw)
        if _dash_less_than_2(warn=warn, **kw)
        else packages.attempt_import('dash.dcc', warn=warn, **kw)
    )


def import_html(warn=False, **kw) -> 'ModuleType':
    """
    Import Dash HTML Components (`html`).
    """
    from meerschaum.utils import packages
    return (
        packages.attempt_import('dash_html_components', warn=warn, **kw)
        if _dash_less_than_2(warn=warn, **kw)
        else packages.attempt_import('dash.html', warn=warn, **kw)
    )
