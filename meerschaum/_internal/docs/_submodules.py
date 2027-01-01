r"""
## Submodules

<details>
  <summary>
  `meerschaum.actions`<br>
  Access functions for actions and subactions.
  </summary>

  - `meerschaum.actions.actions`
  - `meerschaum.actions.get_action()`
  - `meerschaum.actions.get_completer()`
  - `meerschaum.actions.get_main_action_name()`
  - `meerschaum.actions.get_subactions()`

</details>

<details>
  <summary>
  `meerschaum.config`<br>
  Read and write the Meerschaum configuration registry.
  </summary>

  - `meerschaum.config.get_config()`
  - `meerschaum.config.get_plugin_config()`
  - `meerschaum.config.write_config()`
  - `meerschaum.config.write_plugin_config()`

  <details>
    <summary>
    <code>meerschaum.config.environment</code><br>
    Patch configuration and connectors from environment variables.<br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.config.environment.apply_environment_patches()</code></li>
      <li><code>meerschaum.config.environment.apply_environment_config()</code></li>
      <li><code>meerschaum.config.environment.apply_environment_uris()</code></li>
      <li><code>meerschaum.config.environment.apply_connector_uri()</code></li>
      <li><code>meerschaum.config.environment.get_connector_env_regex()</code></li>
      <li><code>meerschaum.config.environment.get_connector_env_vars()</code></li>
      <li><code>meerschaum.config.environment.get_env_vars()</code></li>
      <li><code>meerschaum.config.environment.get_daemon_env_vars()</code></li>
      <li><code>meerschaum.config.environment.replace_env()</code></li>
    </ul>
  </details>

</details>

<details>
  <summary>
  `meerschaum.connectors`<br>
  Build connectors to interact with databases and fetch data.
  </summary>

  - `meerschaum.connectors.get_connector()`
  - `meerschaum.connectors.make_connector()`
  - `meerschaum.connectors.is_connected()`
  - `meerschaum.connectors.poll.retry_connect()`
  - `meerschaum.connectors.Connector`
  - `meerschaum.connectors.sql.SQLConnector`
  - `meerschaum.connectors.api.APIConnector`
  - `meerschaum.connectors.valkey.ValkeyConnector`

</details>

<details>
    <summary>
    `meerschaum.jobs`<br>
    Start background jobs.
    </summary>

  - `meerschaum.jobs.Job`
  - `meerschaum.jobs.Executor`
  - `meerschaum.jobs.systemd.SystemdExecutor`
  - `meerschaum.jobs.get_jobs()`
  - `meerschaum.jobs.get_filtered_jobs()`
  - `meerschaum.jobs.get_running_jobs()`
  - `meerschaum.jobs.get_stopped_jobs()`
  - `meerschaum.jobs.get_paused_jobs()`
  - `meerschaum.jobs.get_restart_jobs()`
  - `meerschaum.jobs.make_executor()`
  - `meerschaum.jobs.check_restart_jobs()`
  - `meerschaum.jobs.start_check_jobs_thread()`
  - `meerschaum.jobs.stop_check_jobs_thread()`
  - `meerschaum.jobs.get_executor_keys_from_context()`

</details>

<details>
  <summary>
  `meerschaum.plugins`<br>
  Access plugin modules and other API utilties.
  </summary>

  - `meerschaum.plugins.Plugin`
  - `meerschaum.plugins.api_plugin()`
  - `meerschaum.plugins.dash_plugin()`
  - `meerschaum.plugins.import_plugins()`
  - `meerschaum.plugins.reload_plugins()`
  - `meerschaum.plugins.get_plugins()`
  - `meerschaum.plugins.get_data_plugins()`
  - `meerschaum.plugins.add_plugin_argument()`
  - `meerschaum.plugins.pre_sync_hook()`
  - `meerschaum.plugins.post_sync_hook()`

</details>

<details>
  <summary><code>meerschaum.utils</code><br>
  Utility functions are available in several submodules:<br>
  </summary>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.daemon</code><br>
    Manage background jobs.<br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.daemon.daemon_entry()</code></li>
      <li><code>meerschaum.utils.daemon.daemon_action()</code></li>
      <li><code>meerschaum.utils.daemon.get_daemons()</code></li>
      <li><code>meerschaum.utils.daemon.get_daemon_ids()</code></li>
      <li><code>meerschaum.utils.daemon.get_running_daemons()</code></li>
      <li><code>meerschaum.utils.daemon.get_paused_daemons()</code></li>
      <li><code>meerschaum.utils.daemon.get_stopped_daemons()</code></li>
      <li><code>meerschaum.utils.daemon.get_filtered_daemons()</code></li>
      <li><code>meerschaum.utils.daemon.run_daemon()</code></li>
      <li><code>meerschaum.utils.daemon.Daemon</code></li>
      <li><code>meerschaum.utils.daemon.FileDescriptorInterceptor</code></li>
      <li><code>meerschaum.utils.daemon.RotatingFile</code></li>
    </ul>
    </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.debug</code><br>
    Debugging tools.<br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.debug.dprint()</code></li>
      <li><code>meerschaum.utils.debug.trace()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.dataframe</code><br>
    Manipulate dataframes.<br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.dataframe.add_missing_cols_to_df()</code></li>
      <li><code>meerschaum.utils.dataframe.chunksize_to_npartitions()</code></li>
      <li><code>meerschaum.utils.dataframe.df_from_literal()</code></li>
      <li><code>meerschaum.utils.dataframe.df_is_chunk_generator()</code></li>
      <li><code>meerschaum.utils.dataframe.enforce_dtypes()</code></li>
      <li><code>meerschaum.utils.dataframe.frame_from_arrow()</code></li>
      <li><code>meerschaum.utils.dataframe.get_dataframe_library()</code></li>
      <li><code>meerschaum.utils.dataframe.filter_unseen_df()</code></li>
      <li><code>meerschaum.utils.dataframe.get_bool_cols()</code></li>
      <li><code>meerschaum.utils.dataframe.get_bytes_cols()</code></li>
      <li><code>meerschaum.utils.dataframe.get_datetime_bound_from_df()</code></li>
      <li><code>meerschaum.utils.dataframe.get_date_cols()</code></li>
      <li><code>meerschaum.utils.dataframe.get_datetime_cols()</code></li>
      <li><code>meerschaum.utils.dataframe.get_datetime_cols_types()</code></li>
      <li><code>meerschaum.utils.dataframe.get_first_valid_dask_partition()</code></li>
      <li><code>meerschaum.utils.dataframe.get_geometry_cols()</code></li>
      <li><code>meerschaum.utils.dataframe.get_geometry_cols_types()</code></li>
      <li><code>meerschaum.utils.dataframe.get_json_cols()</code></li>
      <li><code>meerschaum.utils.dataframe.get_numeric_cols()</code></li>
      <li><code>meerschaum.utils.dataframe.get_special_cols()</code></li>
      <li><code>meerschaum.utils.dataframe.get_unhashable_cols()</code></li>
      <li><code>meerschaum.utils.dataframe.get_unique_index_values()</code></li>
      <li><code>meerschaum.utils.dataframe.get_uuid_cols()</code></li>
      <li><code>meerschaum.utils.dataframe.parse_df_datetimes()</code></li>
      <li><code>meerschaum.utils.dataframe.query_df()</code></li>
      <li><code>meerschaum.utils.dataframe.resolve_dataframe_library()</code></li>
      <li><code>meerschaum.utils.dataframe.to_json()</code></li>
      <li><code>meerschaum.utils.dataframe.to_pandas()</code></li>
      <li><code>meerschaum.utils.dataframe.to_polars()</code></li>
      <li><code>meerschaum.utils.dataframe.to_simple_lines()</code></li>
      <li><code>meerschaum.utils.dataframe.parse_simple_lines()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.dtypes</code><br>
    Work with data types.<br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.dtypes.are_dtypes_equal()</code></li>
      <li><code>meerschaum.utils.dtypes.attempt_cast_to_bytes()</code></li>
      <li><code>meerschaum.utils.dtypes.attempt_cast_to_geometry()</code></li>
      <li><code>meerschaum.utils.dtypes.attempt_cast_to_numeric()</code></li>
      <li><code>meerschaum.utils.dtypes.attempt_cast_to_uuid()</code></li>
      <li><code>meerschaum.utils.dtypes.coerce_timezone()</code></li>
      <li><code>meerschaum.utils.dtypes.datetime_to_int()</code></li>
      <li><code>meerschaum.utils.dtypes.deserialize_base64()</code></li>
      <li><code>meerschaum.utils.dtypes.deserialize_bytes_string()</code></li>
      <li><code>meerschaum.utils.dtypes.deserialize_geometry()</code></li>
      <li><code>meerschaum.utils.dtypes.encode_bytes_for_bytea()</code></li>
      <li><code>meerschaum.utils.dtypes.geometry_is_gpkg()</code></li>
      <li><code>meerschaum.utils.dtypes.geometry_is_wkt()</code></li>
      <li><code>meerschaum.utils.dtypes.get_current_timestamp()</code></li>
      <li><code>meerschaum.utils.dtypes.get_geometry_type_srid()</code></li>
      <li><code>meerschaum.utils.dtypes.is_dtype_numeric()</code></li>
      <li><code>meerschaum.utils.dtypes.is_dtype_special()</code></li>
      <li><code>meerschaum.utils.dtypes.json_serialize_value()</code></li>
      <li><code>meerschaum.utils.dtypes.none_if_null()</code></li>
      <li><code>meerschaum.utils.dtypes.project_geometry()</code></li>
      <li><code>meerschaum.utils.dtypes.quantize_decimal()</code></li>
      <li><code>meerschaum.utils.dtypes.serialize_bytes()</code></li>
      <li><code>meerschaum.utils.dtypes.serialize_datetime()</code></li>
      <li><code>meerschaum.utils.dtypes.serialize_date()</code></li>
      <li><code>meerschaum.utils.dtypes.serialize_decimal()</code></li>
      <li><code>meerschaum.utils.dtypes.serialize_geometry()</code></li>
      <li><code>meerschaum.utils.dtypes.to_datetime()</code></li>
      <li><code>meerschaum.utils.dtypes.to_pandas_dtype()</code></li>
      <li><code>meerschaum.utils.dtypes.value_is_null()</code></li>
      <li><code>meerschaum.utils.dtypes.get_next_precision_unit()</code></li>
      <li><code>meerschaum.utils.dtypes.round_time()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.dtypes.sql</code><br>
    Work with SQL data types.<br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.dtypes.sql.get_pd_type_from_db_type()</code></li>
      <li><code>meerschaum.utils.dtypes.sql.get_db_type_from_pd_type()</code></li>
      <li><code>meerschaum.utils.dtypes.sql.get_numeric_precision_scale()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.formatting</code><br>
    Format output text.<br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.formatting.colored()</code></li>
      <li><code>meerschaum.utils.formatting.extract_stats_from_message()</code></li>
      <li><code>meerschaum.utils.formatting.fill_ansi()</code></li>
      <li><code>meerschaum.utils.formatting.format_bytes()</code></li>
      <li><code>meerschaum.utils.formatting.format_dataframe()</code></li>
      <li><code>meerschaum.utils.formatting.get_console()</code></li>
      <li><code>meerschaum.utils.formatting.highlight_pipes()</code></li>
      <li><code>meerschaum.utils.formatting.make_header()</code></li>
      <li><code>meerschaum.utils.formatting.pipe_repr()</code></li>
      <li><code>meerschaum.utils.formatting.pprint()</code></li>
      <li><code>meerschaum.utils.formatting.pprint_df()</code></li>
      <li><code>meerschaum.utils.formatting.pprint_pipes()</code></li>
      <li><code>meerschaum.utils.formatting.print_options()</code></li>
      <li><code>meerschaum.utils.formatting.print_pipes_results()</code></li>
      <li><code>meerschaum.utils.formatting.print_tuple()</code></li>
      <li><code>meerschaum.utils.formatting.translate_rich_to_termcolor()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.misc</code><br>
    Miscellaneous utility functions.<br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.misc.items_str()</code></li>
      <li><code>meerschaum.utils.misc.is_int()</code></li>
      <li><code>meerschaum.utils.misc.is_uuid()</code></li>
      <li><code>meerschaum.utils.misc.interval_str()</code></li>
      <li><code>meerschaum.utils.misc.filter_keywords()</code></li>
      <li><code>meerschaum.utils.misc.generate_password()</code></li>
      <li><code>meerschaum.utils.misc.string_to_dict()</code></li>
      <li><code>meerschaum.utils.misc.iterate_chunks()</code></li>
      <li><code>meerschaum.utils.misc.timed_input()</code></li>
      <li><code>meerschaum.utils.misc.replace_pipes_in_dict()</code></li>
      <li><code>meerschaum.utils.misc.is_valid_email()</code></li>
      <li><code>meerschaum.utils.misc.string_width()</code></li>
      <li><code>meerschaum.utils.misc.replace_password()</code></li>
      <li><code>meerschaum.utils.misc.parse_config_substitution()</code></li>
      <li><code>meerschaum.utils.misc.edit_file()</code></li>
      <li><code>meerschaum.utils.misc.get_in_ex_params()</code></li>
      <li><code>meerschaum.utils.misc.separate_negation_values()</code></li>
      <li><code>meerschaum.utils.misc.flatten_list()</code></li>
      <li><code>meerschaum.utils.misc.make_symlink()</code></li>
      <li><code>meerschaum.utils.misc.is_symlink()</code></li>
      <li><code>meerschaum.utils.misc.wget()</code></li>
      <li><code>meerschaum.utils.misc.add_method_to_class()</code></li>
      <li><code>meerschaum.utils.misc.is_pipe_registered()</code></li>
      <li><code>meerschaum.utils.misc.get_cols_lines()</code></li>
      <li><code>meerschaum.utils.misc.sorted_dict()</code></li>
      <li><code>meerschaum.utils.misc.flatten_pipes_dict()</code></li>
      <li><code>meerschaum.utils.misc.dict_from_od()</code></li>
      <li><code>meerschaum.utils.misc.remove_ansi()</code></li>
      <li><code>meerschaum.utils.misc.get_connector_labels()</code></li>
      <li><code>meerschaum.utils.misc.json_serialize_datetime()</code></li>
      <li><code>meerschaum.utils.misc.async_wrap()</code></li>
      <li><code>meerschaum.utils.misc.is_docker_available()</code></li>
      <li><code>meerschaum.utils.misc.is_android()</code></li>
      <li><code>meerschaum.utils.misc.is_bcp_available()</code></li>
      <li><code>meerschaum.utils.misc.truncate_string_sections()</code></li>
      <li><code>meerschaum.utils.misc.safely_extract_tar()</code></li>
      <li><code>meerschaum.utils.misc.get_directory_size()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.packages</code><br>
    Manage Python packages.
    <br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.packages.attempt_import()</code></li>
      <li><code>meerschaum.utils.packages.get_module_path()</code></li>
      <li><code>meerschaum.utils.packages.manually_import_module()</code></li>
      <li><code>meerschaum.utils.packages.get_install_no_version()</code></li>
      <li><code>meerschaum.utils.packages.determine_version()</code></li>
      <li><code>meerschaum.utils.packages.need_update()</code></li>
      <li><code>meerschaum.utils.packages.get_pip()</code></li>
      <li><code>meerschaum.utils.packages.pip_install()</code></li>
      <li><code>meerschaum.utils.packages.pip_uninstall()</code></li>
      <li><code>meerschaum.utils.packages.completely_uninstall_package()</code></li>
      <li><code>meerschaum.utils.packages.run_python_package()</code></li>
      <li><code>meerschaum.utils.packages.lazy_import()</code></li>
      <li><code>meerschaum.utils.packages.pandas_name()</code></li>
      <li><code>meerschaum.utils.packages.import_pandas()</code></li>
      <li><code>meerschaum.utils.packages.import_rich()</code></li>
      <li><code>meerschaum.utils.packages.import_dcc()</code></li>
      <li><code>meerschaum.utils.packages.import_html()</code></li>
      <li><code>meerschaum.utils.packages.get_modules_from_package()</code></li>
      <li><code>meerschaum.utils.packages.import_children()</code></li>
      <li><code>meerschaum.utils.packages.reload_package()</code></li>
      <li><code>meerschaum.utils.packages.reload_meerschaum()</code></li>
      <li><code>meerschaum.utils.packages.is_installed()</code></li>
      <li><code>meerschaum.utils.packages.venv_contains_package()</code></li>
      <li><code>meerschaum.utils.packages.package_venv()</code></li>
      <li><code>meerschaum.utils.packages.ensure_readline()</code></li>
      <li><code>meerschaum.utils.packages.get_prerelease_dependencies()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.pipes</code><br>
    Utilities for working with pipe objects.<br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.pipes.get_pipe_from_string()</code></li>
      <li><code>meerschaum.utils.pipes.replace_pipes_syntax()</code></li>
      <li><code>meerschaum.utils.pipes.replace_pipes_in_dict()</code></li>
      <li><code>meerschaum.utils.pipes.is_pipe_registered()</code></li>
      <li><code>meerschaum.utils.pipes.pipes_dict_from_list()</code></li>
      <li><code>meerschaum.utils.pipes.flatten_pipes_dict()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.prompt</code><br>
    Read input from the user.
    <br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.prompt.prompt()</code></li>
      <li><code>meerschaum.utils.prompt.yes_no()</code></li>
      <li><code>meerschaum.utils.prompt.choose()</code></li>
      <li><code>meerschaum.utils.prompt.get_password()</code></li>
      <li><code>meerschaum.utils.prompt.get_email()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.schedule</code><br>
    Schedule processes and threads.
    <br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.schedule.schedule_function()</code></li>
      <li><code>meerschaum.utils.schedule.parse_schedule()</code></li>
      <li><code>meerschaum.utils.schedule.parse_start_time()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.sql</code><br>
    Build SQL queries.
    <br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.sql.build_where()</code></li>
      <li><code>meerschaum.utils.sql.clean()</code></li>
      <li><code>meerschaum.utils.sql.get_sqlalchemy_table()</code></li>
      <li><code>meerschaum.utils.sql.dateadd_str()</code></li>
      <li><code>meerschaum.utils.sql.test_connection()</code></li>
      <li><code>meerschaum.utils.sql.get_distinct_col_count()</code></li>
      <li><code>meerschaum.utils.sql.sql_item_name()</code></li>
      <li><code>meerschaum.utils.sql.pg_capital()</code></li>
      <li><code>meerschaum.utils.sql.oracle_capital()</code></li>
      <li><code>meerschaum.utils.sql.truncate_item_name()</code></li>
      <li><code>meerschaum.utils.sql.table_exists()</code></li>
      <li><code>meerschaum.utils.sql.get_table_cols_types()</code></li>
      <li><code>meerschaum.utils.sql.get_table_cols_indices()</code></li>
      <li><code>meerschaum.utils.sql.get_update_queries()</code></li>
      <li><code>meerschaum.utils.sql.get_null_replacement()</code></li>
      <li><code>meerschaum.utils.sql.get_db_version()</code></li>
      <li><code>meerschaum.utils.sql.get_rename_table_queries()</code></li>
      <li><code>meerschaum.utils.sql.get_create_table_queries()</code></li>
      <li><code>meerschaum.utils.sql.wrap_query_with_cte()</code></li>
      <li><code>meerschaum.utils.sql.format_cte_subquery()</code></li>
      <li><code>meerschaum.utils.sql.session_execute()</code></li>
      <li><code>meerschaum.utils.sql.get_reset_autoincrement_queries()</code></li>
      <li><code>meerschaum.utils.sql.get_postgis_geo_columns_types()</code></li>
      <li><code>meerschaum.utils.sql.get_create_schema_if_not_exists_queries()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.threading</code><br>
    Manage threads and process-wide stop signals.
    <br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.threading.request_stop()</code></li>
      <li><code>meerschaum.utils.threading.stop_requested()</code></li>
      <li><code>meerschaum.utils.threading.clear_stop()</code></li>
      <li><code>meerschaum.utils.threading.interrupt_threads()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.venv</code><br>
    Manage virtual environments.
    <br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.venv.Venv</code></li>
      <li><code>meerschaum.utils.venv.activate_venv()</code></li>
      <li><code>meerschaum.utils.venv.deactivate_venv()</code></li>
      <li><code>meerschaum.utils.venv.get_module_venv()</code></li>
      <li><code>meerschaum.utils.venv.get_venvs()</code></li>
      <li><code>meerschaum.utils.venv.init_venv()</code></li>
      <li><code>meerschaum.utils.venv.inside_venv()</code></li>
      <li><code>meerschaum.utils.venv.is_venv_active()</code></li>
      <li><code>meerschaum.utils.venv.venv_exec()</code></li>
      <li><code>meerschaum.utils.venv.venv_executable()</code></li>
      <li><code>meerschaum.utils.venv.venv_exists()</code></li>
      <li><code>meerschaum.utils.venv.venv_target_path()</code></li>
      <li><code>meerschaum.utils.venv.verify_venv()</code></li>
    </ul>
  </details>
  </ul>

  <ul>
  <details>
    <summary>
    <code>meerschaum.utils.warnings</code><br>
    Print warnings, errors, info, and debug messages.
    <br>
    </summary>
    <p></p>
    <ul>
      <li><code>meerschaum.utils.warnings.dprint()</code></li>
      <li><code>meerschaum.utils.warnings.error()</code></li>
      <li><code>meerschaum.utils.warnings.info()</code></li>
      <li><code>meerschaum.utils.warnings.warn()</code></li>
    </ul>
  </details>
  </ul>

</details>

"""
