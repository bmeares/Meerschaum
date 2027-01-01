"""Install, roll back and remove plugin sources, environments and dependencies."""

from __future__ import annotations

import os
import pathlib
import shutil

from meerschaum.utils.typing import Any, Optional, SuccessTuple


def _copy_path(source: pathlib.Path, destination: pathlib.Path) -> None:
    """Copy a file, directory, or symlink without following symlinks."""
    if source.is_symlink():
        destination.symlink_to(os.readlink(source), target_is_directory=source.is_dir())
    elif source.is_dir():
        shutil.copytree(source, destination, symlinks=True)
    else:
        shutil.copy2(source, destination, follow_symlinks=False)


def _remove_path(path: pathlib.Path) -> None:
    """Remove a file, directory, or symlink if it exists."""
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.exists():
        shutil.rmtree(path)


def _install_with_rollback(
    self,
    skip_deps: bool = False,
    force: bool = False,
    debug: bool = False,
) -> SuccessTuple:
    """Restore the previous plugin source and environment after a failed install."""
    import tempfile
    import meerschaum.config.paths as paths
    from meerschaum.plugins import sync_plugins_symlinks
    from meerschaum.utils.packages import reload_meerschaum

    if not self.archive_path.exists():
        return False, f"Missing archive file for plugin '{self}'."

    paths.PLUGINS_TEMP_RESOURCES_PATH.mkdir(parents=True, exist_ok=True)
    source_paths = [
        plugins_dir_path / filename
        for plugins_dir_path in paths.PLUGINS_DIR_PATHS
        for filename in (self.name, self.name + '.py')
    ]
    tracked_paths = source_paths + [paths.VIRTENV_RESOURCES_PATH / self.name]

    with tempfile.TemporaryDirectory(
        prefix=f'.{self.name}-rollback-',
        dir=paths.PLUGINS_TEMP_RESOURCES_PATH,
    ) as rollback_dir_str:
        rollback_dir = pathlib.Path(rollback_dir_str)
        backups = {}
        rollback_prepared = False

        def prepare_rollback() -> None:
            nonlocal rollback_prepared
            for index, path in enumerate(tracked_paths):
                if not path.exists() and not path.is_symlink():
                    continue
                backup_path = rollback_dir / str(index)
                _copy_path(path, backup_path)
                backups[path] = backup_path
            rollback_prepared = True

        def rollback() -> None:
            if not rollback_prepared:
                return
            for path in tracked_paths:
                _remove_path(path)
            for path, backup_path in backups.items():
                path.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(str(backup_path), str(path))
            self.__dict__.pop('_module', None)
            self.__dict__.pop('_required', None)
            sync_plugins_symlinks(debug=debug)
            reload_meerschaum(debug=debug)

        try:
            result = self._install(
                skip_deps=skip_deps,
                force=force,
                debug=debug,
                _prepare_rollback=prepare_rollback,
            )
        except BaseException:
            rollback()
            raise
        if not result[0]:
            try:
                rollback()
            except Exception as e:
                return False, result[1] + f"\nFailed to roll back plugin '{self}': {e}"
        return result


def _install(
    self,
    skip_deps: bool = False,
    force: bool = False,
    debug: bool = False,
    _prepare_rollback: Optional[Any] = None,
) -> SuccessTuple:

    import meerschaum.config.paths as paths
    from meerschaum.utils.warnings import warn, error
    if debug:
        from meerschaum.utils.debug import dprint
    import tarfile
    import re
    import ast
    from meerschaum.plugins import sync_plugins_symlinks
    from meerschaum.utils.packages import attempt_import, reload_meerschaum
    from meerschaum.utils.venv import init_venv
    from meerschaum.utils.misc import safely_extract_tar
    old_cwd = os.getcwd()
    old_version = ''
    new_version = ''
    temp_dir = paths.PLUGINS_TEMP_RESOURCES_PATH / self.name
    temp_dir.mkdir(exist_ok=True)

    if not self.archive_path.exists():
        return False, f"Missing archive file for plugin '{self}'."
    if self.version is not None:
        old_version = self.version
        if debug:
            dprint(f"Found existing version '{old_version}' for plugin '{self}'.")

    if debug:
        dprint(f"Extracting '{self.archive_path}' to '{temp_dir}'...")

    try:
        with tarfile.open(self.archive_path, 'r:gz') as tarf:
            safely_extract_tar(tarf, temp_dir)
    except Exception as e:
        warn(e)
        return False, f"Failed to extract plugin '{self.name}'."

    ### search for version information
    files = os.listdir(temp_dir)

    if str(files[0]) == self.name:
        is_dir = True
    elif str(files[0]) == self.name + '.py':
        is_dir = False
    else:
        error(f"Unknown format encountered for plugin '{self}'.")

    fpath = temp_dir / files[0]
    if is_dir:
        fpath = fpath / '__init__.py'

    with open(fpath, 'r', encoding='utf-8') as f:
        init_lines = f.readlines()
    new_version = None
    for line in init_lines:
        if '__version__' not in line:
            continue
        version_match = re.search(r'__version__(\s?)=', line.lstrip().rstrip())
        if not version_match:
            continue
        new_version = ast.literal_eval(line.split('=')[1].lstrip().rstrip())
        break
    if not new_version:
        warn(
            f"No `__version__` defined for plugin '{self}'. "
            + "Assuming new version...",
            stack = False,
        )

    packaging_version = attempt_import('packaging.version')
    try:
        is_new_version = (not new_version and not old_version) or (
            packaging_version.parse(old_version) < packaging_version.parse(new_version)
        )
        is_same_version = new_version and old_version and (
            packaging_version.parse(old_version) == packaging_version.parse(new_version)
        )
    except Exception:
        is_new_version, is_same_version = True, False

    ### Determine where to permanently store the new plugin.
    plugin_installation_dir_path = paths.PLUGINS_DIR_PATHS[0]
    for path in paths.PLUGINS_DIR_PATHS:
        if not path.exists():
            warn(f"Plugins path does not exist: {path}", stack=False)
            continue

        files_in_plugins_dir = os.listdir(path)
        if (
            self.name in files_in_plugins_dir
            or
            (self.name + '.py') in files_in_plugins_dir
        ):
            plugin_installation_dir_path = path
            break

    success_msg = (
        f"Successfully installed plugin '{self}'"
        + ("\n    (skipped dependencies)" if skip_deps else "")
        + "."
    )
    success, abort = None, None

    if is_same_version and not force:
        success, msg = True, (
            f"Plugin '{self}' is up-to-date (version {old_version}).\n" +
            "    Install again with `-f` or `--force` to reinstall."
        )
        abort = True
    elif is_new_version or force:
        if _prepare_rollback is not None:
            _prepare_rollback()
        source_path = temp_dir / files[0]
        destination_path = plugin_installation_dir_path / files[0]
        try:
            plugin_installation_dir_path.mkdir(parents=True, exist_ok=True)
            for existing_path in (
                plugin_installation_dir_path / self.name,
                plugin_installation_dir_path / (self.name + '.py'),
            ):
                _remove_path(existing_path)
            if debug:
                dprint(f"Moving '{source_path}' to '{destination_path}'...")
            shutil.move(str(source_path), str(destination_path))
        except Exception as e:
            success, msg = False, f"Failed to install plugin '{self}': {e}"
        else:
            success, msg = True, success_msg
    else:
        success, msg = False, (
            f"Your installed version of plugin '{self}' ({old_version}) is higher than "
            + f"attempted version {new_version}."
        )

    shutil.rmtree(temp_dir)
    os.chdir(old_cwd)

    ### Reload the plugin's module.
    sync_plugins_symlinks(debug=debug)
    if '_module' in self.__dict__:
        del self.__dict__['_module']
    init_venv(venv=self.name, force=True, debug=debug)
    reload_meerschaum(debug=debug)

    ### Record the origin only after a successful transaction. Locally-installed
    ### plugins have no explicit repo and are intentionally skipped.
    _origin_repo_keys = (
        str(self._repo_connector)
        if self._repo_connector is not None
        else self._repo_keys or self._repo_in_name
    )

    def write_origin() -> None:
        if not _origin_repo_keys:
            return
        try:
            from meerschaum.plugins._origins import write_plugin_origin
            write_plugin_origin(
                self.name,
                _origin_repo_keys,
                plugin_installation_dir_path,
                debug=debug,
            )
        except Exception:
            pass

    if abort:
        write_origin()

    ### if we've already failed, return here
    if not success or abort:
        return success, msg

    ### attempt to install dependencies
    dependencies_installed = skip_deps or self.install_dependencies(force=force, debug=debug)
    if not dependencies_installed:
        return False, f"Failed to install dependencies for plugin '{self}'."

    ### handling success tuple, bool, or other (typically None)
    setup_tuple = self.setup(debug=debug)
    if isinstance(setup_tuple, tuple):
        if not setup_tuple[0]:
            success, msg = setup_tuple
    elif isinstance(setup_tuple, bool):
        if not setup_tuple:
            success, msg = False, (
                f"Failed to run post-install setup for plugin '{self}'." + '\n' +
                f"Check `setup()` in '{self.__file__}' for more information " +
                "(no error message provided)."
            )
        else:
            success, msg = True, success_msg
    elif setup_tuple is None:
        success = True
        msg = (
            f"Post-install for plugin '{self}' returned None. " +
            "Assuming plugin successfully installed."
        )
        warn(msg)
    else:
        success = False
        msg = (
            f"Post-install for plugin '{self}' returned unexpected value " +
            f"of type '{type(setup_tuple)}': {setup_tuple}"
        )

    _ = self.module
    if success:
        write_origin()
    return success, msg


def remove_archive(
    self,
    debug: bool = False
) -> SuccessTuple:
    """Remove a plugin's archive file."""
    if not self.archive_path.exists():
        return True, f"Archive file for plugin '{self}' does not exist."
    try:
        self.archive_path.unlink()
    except Exception as e:
        return False, f"Failed to remove archive for plugin '{self}':\n{e}"
    return True, "Success"


def remove_venv(
    self,
    debug: bool = False
) -> SuccessTuple:
    """Remove a plugin's virtual environment."""
    if not self.venv_path.exists():
        return True, f"Virtual environment for plugin '{self}' does not exist."
    try:
        shutil.rmtree(self.venv_path)
    except Exception as e:
        return False, f"Failed to remove virtual environment for plugin '{self}':\n{e}"
    return True, "Success"


def uninstall(self, debug: bool = False) -> SuccessTuple:
    """
    Remove a plugin, its virtual environment, and archive file.
    """
    from meerschaum.utils.packages import reload_meerschaum
    from meerschaum.plugins import sync_plugins_symlinks
    from meerschaum.utils.warnings import warn, info
    warnings_thrown_count: int = 0
    max_warnings: int = 3

    if not self.is_installed():
        info(
            f"Plugin '{self.name}' doesn't seem to be installed.\n    "
            + "Checking for artifacts...",
            stack = False,
        )
    else:
        real_path = pathlib.Path(os.path.realpath(self.__file__))
        try:
            if real_path.name == '__init__.py':
                shutil.rmtree(real_path.parent)
            else:
                real_path.unlink()
        except Exception as e:
            warn(f"Could not remove source files for plugin '{self.name}':\n{e}", stack=False)
            warnings_thrown_count += 1
        else:
            info(f"Removed source files for plugin '{self.name}'.")

    if self.venv_path.exists():
        success, msg = self.remove_venv(debug=debug)
        if not success:
            warn(msg, stack=False)
            warnings_thrown_count += 1
        else:
            info(f"Removed virtual environment from plugin '{self.name}'.")

    success = warnings_thrown_count < max_warnings
    try:
        from meerschaum.plugins._origins import remove_plugin_origin
        remove_plugin_origin(self.name, debug=debug)
    except Exception:
        pass
    sync_plugins_symlinks(debug=debug)
    self.deactivate_venv(force=True, debug=debug)
    reload_meerschaum(debug=debug)
    return success, (
        f"Successfully uninstalled plugin '{self}'." if success
        else f"Failed to uninstall plugin '{self}'."
    )


def install_dependencies(
    self,
    force: bool = False,
    debug: bool = False,
) -> bool:
    """
    If specified, install dependencies.

    **NOTE:** Dependencies that start with `'plugin:'` will be installed as
    Meerschaum plugins from the same repository as this Plugin.
    To install from a different repository, add the repo keys after `'@'`
    (e.g. `'plugin:foo@api:bar'`).

    Parameters
    ----------
    force: bool, default False
        If `True`, continue with the installation, even if some
        required packages fail to install.

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    A bool indicating success.
    """
    from meerschaum.utils.packages import pip_install, venv_contains_package
    from meerschaum.utils.warnings import warn, info
    _deps = self.get_dependencies(debug=debug)
    if not _deps and self.requirements_file_path is None:
        return True

    plugins = self.get_required_plugins(debug=debug)
    for _plugin in plugins:
        if _plugin.name == self.name:
            warn(f"Plugin '{self.name}' cannot depend on itself! Skipping...", stack=False)
            continue
        _success, _msg = _plugin.repo_connector.install_plugin(
            _plugin.name, debug=debug, force=force
        )
        if not _success:
            warn(
                f"Failed to install required plugin '{_plugin}' from '{_plugin.repo_connector}'"
                + f" for plugin '{self.name}':\n" + _msg,
                stack = False,
            )
            if not force:
                warn(
                    "Try installing with the `--force` flag to continue anyway.",
                    stack = False,
                )
                return False
            info(
                "Continuing with installation despite the failure "
                + "(careful, things might be broken!)...",
                icon = False
            )


    ### First step: parse `requirements.txt` if it exists.
    if self.requirements_file_path is not None:
        if not pip_install(
            requirements_file_path=self.requirements_file_path,
            venv=self.name, debug=debug
        ):
            warn(
                f"Failed to resolve 'requirements.txt' for plugin '{self.name}'.",
                stack = False,
            )
            if not force:
                warn(
                    "Try installing with `--force` to continue anyway.",
                    stack = False,
                )
                return False
            info(
                "Continuing with installation despite the failure "
                + "(careful, things might be broken!)...",
                icon = False
            )


    ### Don't reinstall packages that are already included in required plugins.
    packages = []
    _packages = self.get_required_packages(debug=debug)
    accounted_for_packages = set()
    for package_name in _packages:
        for plugin in plugins:
            if venv_contains_package(package_name, plugin.name):
                accounted_for_packages.add(package_name)
                break
    packages = [pkg for pkg in _packages if pkg not in accounted_for_packages]

    ### Attempt pip packages installation.
    if packages:
        for package in packages:
            if not pip_install(package, venv=self.name, debug=debug):
                warn(
                    f"Failed to install required package '{package}'"
                    + f" for plugin '{self.name}'.",
                    stack = False,
                )
                if not force:
                    warn(
                        "Try installing with `--force` to continue anyway.",
                        stack = False,
                    )
                    return False
                info(
                    "Continuing with installation despite the failure "
                    + "(careful, things might be broken!)...",
                    icon = False
                )
    return True
