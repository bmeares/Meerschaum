"""Locks shared by dependency checks, imports and package installation."""

from meerschaum.utils.threading import RLock

_locks = {
    '_pkg_resources_get_distribution': RLock(),
    'import_versions': RLock(),
    '_checked_for_updates': RLock(),
    '_is_installed_first_check': RLock(),
    'emitted_pandas_warning': RLock(),
    'emitted_auto_install_warning': RLock(),
    '_install_thread_locks': RLock(),
}
_install_thread_locks = {}
_install_lock_depths = {}
