//! Pipe-level operations needed by connector implementations and by the trait defaults:
//! value conversions, `Pipe.get_dtypes()`, `Pipe.enforce_dtypes()`, the essentials of
//! `Pipe.sync()` for internal pipes, `Pipe.get_value()` / `get_doc()`, and the generic users,
//! plugins and tokens implementations of `meerschaum/connectors/instance/`.
//!
//! The full `Pipe.sync()` flow belongs to `meerschaum-engine`; these are the pieces connector
//! implementations and the trait defaults need.

mod dtypes;
mod engine_pipes;
mod forget;
mod plugins;
mod read;
mod registry;
mod rename_aliases;
mod sync;
mod tokens;
mod users;
mod values;

pub use dtypes::{
    bool_param, columns_map, configured_dtypes, dtypes_context, get_dtypes, infer_dtypes,
    persist_new_special_columns,
};
pub use engine_pipes::{
    ENGINE_LEDGER_UNREAD_WINDOW, REMOTE_STATE_HASH_PREFIX, REMOTE_STATE_SEPARATOR,
    engine_state_parameters, engine_state_pipe, remote_state_key,
};
pub use forget::{
    forget_engine_state, forget_engine_state_after, forget_remote_engine_state, is_full_clear,
    remote_state_instances,
};
pub use plugins::{
    default_register_plugin, plugin_field, plugin_owner_conflict, plugins_pipe, same_plugin_owner,
};
pub use read::{
    compare_values, exact_row, get_data, get_doc, get_docs, get_value, literal_param_safe,
    pipe_postprocess, sort_frame,
};
pub use rename_aliases::{
    RENAME_ALIAS_SUFFIX, RenameAlias, is_rename_alias_key, parse_rename_aliases,
    read_rename_aliases, rename_alias_key, rename_alias_source, resolve_rename_alias,
};
pub use sync::{sync_docs, sync_result_from_message};
pub use tokens::{
    default_delete_token, default_edit_token, default_get_token_model, default_get_tokens,
    default_register_token, delete_tokens_of_user, stored_token_scopes, token_field,
    token_model_from_doc, tokens_pipe,
};
pub use users::{
    default_edit_user, default_register_user, resolve_user_id, user_field, user_id_of_username,
    user_type_and_attributes, username_of_user_id, users_pipe,
};
pub use values::{
    Doc, coerce_params_to_frame, core_to_kernel, frame_to_docs, json_to_core, kernel_to_core,
    map_of, params_to_query, user_id_value, utc_value,
};
