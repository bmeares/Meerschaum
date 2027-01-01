//! Resolve pipe dtypes and persist newly detected special columns.

use crate::traits::{ConnectorResult, InstanceConnector};
use indexmap::IndexMap;
use meerschaum_core::dtypes::is_dtype_special;
use meerschaum_core::{Map, Pipe, Value};
use meerschaum_kernel::Frame;
use meerschaum_kernel::detect::get_special_cols;
use meerschaum_kernel::enforce::{PipeDtypesContext, pipe_get_dtypes, pipe_is_tz_aware};

/// `pipe.columns` as a string map.
pub fn columns_map(pipe: &Pipe) -> IndexMap<String, String> {
    pipe.columns()
        .iter()
        .map(|(k, v)| (k.clone(), meerschaum_core::pyfmt::py_str(v)))
        .collect()
}

/// `parameters['dtypes']` as a string map (the configured dtypes).
pub fn configured_dtypes(parameters: &Map) -> IndexMap<String, String> {
    match parameters.get("dtypes") {
        Some(Value::Map(m)) => m
            .iter()
            .map(|(k, v)| (k.clone(), meerschaum_core::pyfmt::py_str(v)))
            .collect(),
        _ => IndexMap::new(),
    }
}

/// `Pipe.infer_dtypes()`: the instance's columns types mapped to pandas dtypes (PostgreSQL-style
/// upper-case types through `get_pd_type_from_db_type`, others through `to_pandas_dtype`).
pub async fn infer_dtypes<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
) -> ConnectorResult<IndexMap<String, String>> {
    if !conn.pipe_exists(pipe).await? {
        return Ok(IndexMap::new());
    }
    let columns_types = conn.get_pipe_columns_types(pipe).await?;
    Ok(columns_types
        .into_iter()
        .map(|(c, t)| {
            let pd = if meerschaum_core::pyfmt::py_isupper(&t) {
                meerschaum_core::dtypes::get_pd_type_from_db_type(&t, true)
            } else {
                meerschaum_kernel::dtypes::to_pandas_dtype(&t)
            };
            (c, pd)
        })
        .collect())
}

/// `Pipe.get_dtypes(infer=...)` for the given parameters.
pub async fn get_dtypes<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    parameters: &Map,
    infer: bool,
) -> ConnectorResult<IndexMap<String, String>> {
    let remote = if infer {
        infer_dtypes(conn, pipe).await?
    } else {
        IndexMap::new()
    };
    Ok(pipe_get_dtypes(
        &configured_dtypes(parameters),
        &remote,
        &columns_map(pipe),
        bool_param(parameters, "autoincrement", false),
    ))
}

/// A boolean parameter with Python truthiness.
pub fn bool_param(parameters: &Map, key: &str, default: bool) -> bool {
    parameters.get(key).map(|v| v.truthy()).unwrap_or(default)
}

/// The context `Pipe.enforce_dtypes()` needs.
pub async fn dtypes_context<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    parameters: &Map,
) -> ConnectorResult<PipeDtypesContext> {
    let dtypes = get_dtypes(conn, pipe, parameters, true).await?;
    let explicit = get_dtypes(conn, pipe, parameters, false).await?;
    let tz_aware = pipe_is_tz_aware(
        &columns_map(pipe),
        &dtypes,
        bool_param(parameters, "autotime", false),
        "ts",
    );
    Ok(PipeDtypesContext {
        dtypes,
        explicit_dtypes: explicit,
        enforce: bool_param(parameters, "enforce", true),
        tz_aware,
        mixed_numerics: bool_param(parameters, "mixed_numerics", true),
    })
}

/// `Pipe._persist_new_special_columns(df, dtypes)`: json / uuid / numeric / bytes / geometry
/// columns of `df` that `dtypes` (`Pipe.get_dtypes()`) does not already hold as special dtypes
/// are merged into the pipe's `dtypes` parameter, persisted with `edit_pipe(patch=False)` when
/// `registered` and not `temporary` (a failure only warns), and recorded in `extra` as
/// `new_special_cols` (what `sync_pipe` reads as `pipe._get_cached_value('new_special_cols')`).
///
/// Returns the new special columns.
pub async fn persist_new_special_columns<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &mut Pipe,
    df: &Frame,
    dtypes: &IndexMap<String, String>,
    registered: bool,
    extra: &mut Map,
) -> IndexMap<String, String> {
    let new_special: IndexMap<String, String> = get_special_cols(df)
        .into_iter()
        .filter(|(c, _)| !dtypes.get(c).is_some_and(|t| is_dtype_special(t)))
        .collect();
    if new_special.is_empty() {
        return new_special;
    }
    let mut merged = pipe
        .param("dtypes")
        .and_then(|d| d.as_map().cloned())
        .unwrap_or_default();
    for (c, t) in &new_special {
        merged.insert(c.clone(), Value::Str(t.clone()));
    }
    let mut patch = Map::new();
    patch.insert("dtypes".into(), Value::Map(merged));
    pipe.update_parameters(patch);
    // A confined execution transport carries data to Main. Main infers and persists
    // metadata from that data under its captured mutation authority; a worker's PATCH
    // cannot stand in for that native transition. Keep the local dtype hints for
    // serialization, without rewriting the accepted definition from this process.
    if registered && !pipe.temporary && !conn.server_filters_existing_rows() {
        let res = conn.edit_pipe(pipe, false).await;
        // A `parameters` lock keeps the parameters as they are; the sync goes on.
        if !res.success && !crate::locks::refused_by_lock(&res) {
            tracing::warn!(
                "Failed to capture new special columns for {pipe}:\n{}",
                res.message
            );
        }
    }
    extra.insert(
        "new_special_cols".into(),
        Value::Map(
            new_special
                .iter()
                .map(|(k, v)| (k.clone(), Value::Str(v.clone())))
                .collect(),
        ),
    );
    new_special
}
