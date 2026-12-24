//! What a row deletion will remove, shown before it is confirmed: `clear pipes` and a bounded
//! `flush pipes` count the rows with the query they delete with, and `clear pipelines` names the
//! same range.

use meerschaum_connector::{DataQuery, resolve_pipe};
use meerschaum_connector_sql::instance::data::{guess_datetime, pipe_dtypes};
use meerschaum_core::dtypes::are_dtypes_equal;
use meerschaum_core::pyfmt::thousands;
use meerschaum_core::{Map, Pipe, Value};

use crate::builtin::ActionError;
use crate::dispatch::Runtime;
use crate::format::OptionsArgs;
use crate::format::progress::Progress;
use crate::value::ArgsMap;

use super::pipes::SelectedPipe;
use super::show::{bound, bound_str};
use super::{Instance, flag, params, plural, session, warn, yes_no};

/// The bounds and filters of a deletion. A bound that cannot be represented is an error: without
/// it, the deletion would cover rows the user excluded.
pub fn deletion_query(args: &ArgsMap) -> Result<DataQuery, ActionError> {
    for key in ["begin", "end"] {
        if let (Some(shown), None) = (bound_str(args, key), bound(args, key)) {
            return Err(ActionError::new(
                "ValueError",
                format!("--{key} {shown} is not a usable bound."),
            ));
        }
    }
    Ok(DataQuery {
        begin: bound(args, "begin"),
        end: bound(args, "end"),
        params: params(args),
        ..Default::default()
    })
}

/// The parts of a deletion's query which apply to at least one of its pipes.
#[derive(Default)]
pub struct Applied {
    filters: Map,
    bounds: bool,
    /// The rows in the same second as `--end` are deleted too.
    through_end: bool,
}

impl FromIterator<Applied> for Applied {
    fn from_iter<I: IntoIterator<Item = Applied>>(pipes: I) -> Applied {
        let mut all = Applied::default();
        for pipe in pipes {
            all.filters.extend(pipe.filters);
            all.bounds |= pipe.bounds;
            all.through_end |= pipe.through_end;
        }
        all
    }
}

/// What of `query` applies to deleting from `pipe`, with a warning for each part which does not:
/// filters on columns the pipe does not have, and bounds without a datetime column. The pipe and
/// its datetime column are resolved with the functions the SQL deletion uses.
pub fn applied(rt: &mut Runtime<'_>, inst: &Instance, pipe: &Pipe, query: &DataQuery) -> Applied {
    let mut filters = query.params.clone().unwrap_or_default();
    let bounded = query.begin.is_some() || query.end.is_some();
    if filters.is_empty() && !bounded {
        return Applied::default();
    }
    let (session, conn) = (session(rt), inst.conn());
    let valkey = inst.type_name() == "valkey";
    let resolved = match inst.sql() {
        Some(sql) => session.block_on(sql.prepare_pipe(pipe)),
        // Deleting from Valkey does not resolve references.
        None if valkey => pipe.clone(),
        None => {
            let defaults = super::pipes::defaults(rt);
            let (resolved, unresolved) =
                session.block_on(resolve_pipe(pipe, conn.as_ref(), None, &defaults));
            for warning in unresolved {
                warn(rt, &warning);
            }
            resolved
        }
    };
    if matches!(
        session.block_on(conn.pipe_exists_checked(&resolved)),
        Ok(false)
    ) {
        return Applied::default();
    }
    let types = session
        .block_on(conn.get_pipe_columns_types(&resolved))
        .unwrap_or_default();
    let dtypes = pipe_dtypes(&resolved, &types, true);

    let mut warnings = Vec::new();
    if !filters.is_empty() && types.is_empty() {
        warnings.push(format!(
            "Could not read the columns of {pipe}: --params on missing columns may be ignored."
        ));
    } else {
        let mut ignored = Vec::new();
        filters.retain(|column, _| {
            let known = types.contains_key(column);
            if !known {
                ignored.push(format!("'{column}'"));
            }
            known
        });
        if !ignored.is_empty() {
            warnings.push(format!(
                "Ignoring --params on columns that {pipe} does not have: {}.",
                ignored.join(", ")
            ));
        }
        if valkey && !filters.is_empty() {
            warnings.push(format!(
                "{pipe} ignores --params on a column that no row in the range has."
            ));
        }
    }

    let configured = resolved.column("datetime");
    let guess = (bounded && configured.is_none() && !valkey)
        .then(|| guess_datetime(&resolved, &dtypes))
        .flatten();
    let bounds = bounded && (configured.is_some() || guess.is_some());
    if let Some(column) = &guess {
        let api = if inst.type_name() == "api" {
            " (ignored if the API's instance is Valkey)"
        } else {
            ""
        };
        warnings.push(format!(
            "A datetime wasn't specified for {pipe}.\n    Using column \"{column}\" for datetime bounds{api}..."
        ));
    } else if bounded && !bounds {
        warnings.push(format!(
            "No datetime could be determined for {pipe}!\n    Ignoring datetime bounds..."
        ));
    }
    // PARITY: Valkey scores are whole seconds, and v4 compares a datetime `end` with the rows
    // themselves only when there is a `begin`.
    let through_end = valkey
        && bounds
        && query.begin.is_none()
        && configured
            .and_then(|column| dtypes.get(&column))
            .is_none_or(|dtype| are_dtypes_equal(dtype, "datetime"));
    if filters.is_empty()
        && !bounds
        && let Some(last) = warnings.last_mut()
    {
        last.push_str("\n    THIS WILL DELETE THE ENTIRE TABLE!");
    }
    for warning in warnings {
        warn(rt, &warning);
    }
    Applied {
        filters,
        bounds,
        through_end,
    }
}

/// The range and filters of a deletion, one indented line each, without what every pipe ignores.
pub fn range_text(args: &ArgsMap, applied: &Applied) -> String {
    let bound = |key: &str| bound_str(args, key).filter(|_| applied.bounds);
    let (begin, end) = (bound("begin"), bound("end"));
    let mut text = String::new();
    if let Some(begin) = &begin {
        text.push_str(&format!("\n    Newer than (>=) {begin}"));
    }
    if let Some(end) = &end {
        text.push_str(&if applied.through_end {
            format!("\n    Through the second of (<=) {end}")
        } else {
            format!(
                "\n    Older than (<){} {end}",
                if begin.is_some() { " " } else { "" }
            )
        });
    }
    if !applied.filters.is_empty() {
        text.push_str(&format!(
            "\n    Matching params: {}",
            Value::Map(applied.filters.clone()).json_dumps()
        ));
    }
    if text.is_empty() {
        text.push_str("\n    Unbounded (delete all rows)!");
    }
    text
}

/// `N rows`, or what is known of the total when some pipes could not be counted.
fn total_text(total: i64, uncounted: usize, pipes: usize) -> String {
    match uncounted {
        0 => format!("{} rows", thousands(total)),
        n if n == pipes => "an unknown number of rows".into(),
        n => format!(
            "at least {} rows ({n} pipe{} not counted)",
            thousands(total),
            plural(n)
        ),
    }
}

/// Count the rows `query` deletes from each pipe, then ask. A count that fails is shown as
/// `unknown`, never as 0, and the range lists only what applies to a pipe.
pub fn confirm_deletion(
    rt: &mut Runtime<'_>,
    inst: &Instance,
    pipes: &[SelectedPipe],
    args: &ArgsMap,
    query: &DataQuery,
) -> Result<bool, ActionError> {
    let session = session(rt);
    let applied: Vec<Applied> = pipes
        .iter()
        .map(|sp| applied(rt, inst, &sp.pipe, query))
        .collect();
    let progress = Progress::start(rt, args, "Counting the rows to delete");
    progress.set_total(pipes.len());
    let (mut total, mut uncounted) = (0i64, 0usize);
    let mut options = Vec::new();
    for (sp, applied) in pipes.iter().zip(&applied) {
        let query = DataQuery {
            params: (!applied.filters.is_empty()).then(|| applied.filters.clone()),
            ..query.clone()
        };
        let count = session.block_on(inst.conn().get_pipe_rowcount_checked(&sp.pipe, &query));
        progress.inc();
        let shown = match count {
            Ok(rows) => {
                total += rows;
                thousands(rows)
            }
            Err(e) => {
                uncounted += 1;
                warn(
                    rt,
                    &format!("Could not count the rows of {}:\n{e}", sp.pipe),
                );
                "unknown".into()
            }
        };
        options.push(format!("{}\n{shown}\n", sp.pipe));
    }
    drop(progress);
    let opts = OptionsArgs {
        header: Some("Number of Rows to be Deleted".into()),
        ..OptionsArgs::default()
    };
    let text = rt.with_formatter(|f| f.print_options(&options, &opts));
    rt.print(&text);
    let question = format!(
        "Are you sure you want to delete {} across {} pipe{} in the following range?\n{}\n\n",
        total_text(total, uncounted, pipes.len()),
        pipes.len(),
        plural(pipes.len()),
        range_text(args, &applied.into_iter().collect()),
    );
    yes_no(rt, &question, "n", flag(args, "yes"), flag(args, "noask"))
}

#[cfg(test)]
mod tests {
    use super::total_text;

    #[test]
    fn a_total_never_hides_an_uncounted_pipe() {
        assert_eq!(total_text(1234, 0, 2), "1,234 rows");
        assert_eq!(total_text(0, 0, 1), "0 rows");
        assert_eq!(total_text(0, 2, 2), "an unknown number of rows");
        assert_eq!(total_text(5, 1, 3), "at least 5 rows (1 pipe not counted)");
    }
}
