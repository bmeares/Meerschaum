//! Read and sort pipe data, including exact matches outside the params grammar.

use super::dtypes::columns_map;
use super::values::{Doc, frame_to_docs, kernel_to_core};
use crate::traits::{ConnectorResult, DataQuery, InstanceConnector};
use meerschaum_core::{Map, Pipe, Value};
use meerschaum_kernel::Frame;
use meerschaum_kernel::value::Value as KValue;

/// Compare two kernel values for sorting (`sort_values`, nulls last).
pub fn compare_values(a: &KValue, b: &KValue) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a.is_na(), b.is_na()) {
        (true, true) => return Ordering::Equal,
        (true, false) => return Ordering::Greater,
        (false, true) => return Ordering::Less,
        _ => {}
    }
    match (a, b) {
        (KValue::Datetime(x), KValue::Datetime(y)) => x.utc.cmp(&y.utc),
        (KValue::Int(x), KValue::Int(y)) => x.cmp(y),
        (KValue::Int(x), KValue::Float(y)) => (*x as f64).partial_cmp(y).unwrap_or(Ordering::Equal),
        (KValue::Float(x), KValue::Int(y)) => {
            x.partial_cmp(&(*y as f64)).unwrap_or(Ordering::Equal)
        }
        (KValue::Float(x), KValue::Float(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        (KValue::Bool(x), KValue::Bool(y)) => x.cmp(y),
        (KValue::Date(x), KValue::Date(y)) => x.cmp(y),
        (KValue::Decimal(x), KValue::Decimal(y)) => x
            .to_f64()
            .partial_cmp(&y.to_f64())
            .unwrap_or(Ordering::Equal),
        _ => a.py_str().cmp(&b.py_str()),
    }
}

/// `df.sort_values(by=cols, ascending=...)` with a stable sort, then `reset_index(drop=True)`.
pub fn sort_frame(df: &Frame, cols: &[String], ascending: bool) -> Frame {
    let keys: Vec<Vec<KValue>> = cols
        .iter()
        .filter_map(|c| df.column(c).map(|col| col.data.values()))
        .collect();
    if keys.is_empty() {
        return df.clone();
    }
    let mut perm: Vec<usize> = (0..df.height()).collect();
    perm.sort_by(|&i, &j| {
        for k in &keys {
            let (a, b) = (&k[i], &k[j]);
            let mut ord = compare_values(a, b);
            if !ascending && !a.is_na() && !b.is_na() {
                ord = ord.reverse();
            }
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    });
    df.take(&perm)
}

/// The post-processing `Pipe.get_data()` applies to an instance's frame: sort by the datetime
/// axis then the other index columns (`order`), then `limit`.
pub fn pipe_postprocess(pipe: &Pipe, df: Frame, query: &DataQuery) -> Frame {
    let columns = columns_map(pipe);
    let dt_col = columns.get("datetime").cloned();
    let mut indices: Vec<String> = Vec::new();
    if let Some(dt) = dt_col.as_ref().filter(|c| df.contains(c)) {
        indices.push(dt.clone());
    }
    for (role, col) in &columns {
        if role != "datetime" && df.contains(col) {
            indices.push(col.clone());
        }
    }
    let order = query.order.clone().unwrap_or_else(|| "asc".into());
    let mut out = sort_frame(&df, &indices, order.to_lowercase() == "asc");
    if let Some(limit) = query.limit {
        let limit = limit.max(0) as usize;
        if out.height() > limit {
            out = out.take(&(0..limit).collect::<Vec<_>>());
        }
    }
    out
}

/// `Pipe.get_data(...)`: the instance's frame with `Pipe`-level sorting and `limit`.
pub async fn get_data<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    query: &DataQuery,
) -> ConnectorResult<Option<Frame>> {
    Ok(conn
        .get_pipe_data(pipe, query)
        .await?
        .map(|df| pipe_postprocess(pipe, df, query)))
}

/// `Pipe.get_data(...)` as documents.
pub async fn get_docs<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    query: &DataQuery,
) -> ConnectorResult<Vec<Doc>> {
    Ok(get_data(conn, pipe, query)
        .await?
        .map(|df| frame_to_docs(&df))
        .unwrap_or_default())
}

/// `Pipe.get_value(column, params)`: the first value of `column`, or `None`.
pub async fn get_value<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    column: &str,
    params: &Map,
) -> ConnectorResult<Option<Value>> {
    let docs = get_docs(
        conn,
        pipe,
        &DataQuery {
            select_columns: Some(vec![column.to_string()]),
            params: Some(params.clone()),
            limit: Some(1),
            ..Default::default()
        },
    )
    .await?;
    Ok(docs
        .first()
        .and_then(|d| d.get(column))
        .filter(|v| !v.is_na())
        .map(kernel_to_core))
}

/// `Pipe.get_doc(params)`: the first row, or `None`.
pub async fn get_doc<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    params: &Map,
) -> ConnectorResult<Option<Doc>> {
    let docs = get_docs(
        conn,
        pipe,
        &DataQuery {
            params: Some(params.clone()),
            limit: Some(1),
            ..Default::default()
        },
    )
    .await?;
    Ok(docs.into_iter().next())
}

/// Whether the `params` grammar reads `text` as itself: no leading `_` (negation), no null-like
/// text (`None`, `NA`, `nan`, `''`, ...), nothing the SQL keyword blocklist refuses (`--`, `;`,
/// `drop `).
pub fn literal_param_safe(text: &str) -> bool {
    let lower = text.trim().to_lowercase();
    !text.is_empty()
        && text.trim() == text
        && !text.starts_with('_')
        && !matches!(
            lower.as_str(),
            "none" | "na" | "nan" | "nat" | "natz" | "<na>" | "null"
        )
        && !lower.contains("--")
        && !lower.contains(';')
        && !lower.contains("drop ")
}

/// The first row of `pipe` whose `column` is exactly `value`.
///
/// A `params` filter is not an exact match: a leading `_` negates it (a username `_alice`
/// matched every other user's row), null-like text matches nulls, and the SQL keyword blocklist
/// turns some values into `1 = 0`. The filter is used only for values it reads as themselves
/// ([`literal_param_safe`]), and the rows it returns are checked; any other value is looked up
/// by reading the column and comparing in memory.
pub async fn exact_row<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    column: &str,
    value: &str,
    select: &[&str],
) -> ConnectorResult<Option<Doc>> {
    let mut columns: Vec<String> = select.iter().map(|c| c.to_string()).collect();
    if !columns.iter().any(|c| c == column) {
        columns.push(column.to_string());
    }
    let params = literal_param_safe(value).then(|| {
        let mut p = Map::new();
        p.insert(column.to_string(), Value::Str(value.to_string()));
        p
    });
    let docs = get_docs(
        conn,
        pipe,
        &DataQuery {
            select_columns: Some(columns),
            params,
            ..Default::default()
        },
    )
    .await?;
    Ok(docs.into_iter().find(|d| {
        d.get(column)
            .is_some_and(|v| !v.is_na() && v.py_str() == value)
    }))
}
