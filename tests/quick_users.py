"""
`User` for tests that need an account, not its password's strength.

`meerschaum.core.User` hashes a password with 1,000,000 rounds, about a second for every
registration and every sign-in. A stored hash names its own rounds, so an account registered
through this class goes through the same code with 1,000 of them. The default hash is the subject of
tests/test_users.py and tests/test_user_native.py.
"""

from meerschaum.core import User as _User
from meerschaum.core.User import hash_password

ROUNDS = 1_000


class User(_User):
    def __init__(self, username, password=None, *args, **kwargs):
        super().__init__(username, password, *args, **kwargs)
        if password:
            self._password_hash = hash_password(password, rounds=ROUNDS)
