"""Screenshots a test takes for a review; a failing test saves its own evidence."""

import os
import pathlib

#: The directory they are saved in; unset, the tests take none.
SHOTS_ENV = 'MRSM_TEST_CONSOLE_SHOTS'


def shot(subject, name: str, **options) -> None:
    """Save a page or an element as `name`."""
    directory = os.environ.get(SHOTS_ENV)
    if directory:
        path = pathlib.Path(directory)
        path.mkdir(parents=True, exist_ok=True)
        subject.screenshot(path=str(path / name), **options)
