//! What a row deletion will remove, shown before it is confirmed: `clear pipes` and a bounded
//! `flush pipes` count the rows with the query they delete with, and `clear pipelines` names the
//! same range.

use meerschaum_connector::DataQuery;
use meerschaum_core::pyfmt::thousands;
use meerschaum_core::{Map, Pipe};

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

/// Warn about the parts of `query` that deleting from `pipe` ignores (filters on columns it does
/// not have, bounds without a datetime axis), and return the filters which remain.
pub fn warn_ignored(rt: &mut Runtime<'_>, inst: &Instance, pipe: &Pipe, query: &DataQuery) -> Map {
    let mut filters = query.params.clone().unwrap_or_default();
    let mut ignored = Vec::new();
    if !filters.is_empty()
        && let Ok(types) = session(rt).block_on(inst.conn().get_pipe_columns_types(pipe))
        && !types.is_empty()
    {
        filters.retain(|column, _| {
            let known = types.contains_key(column);
            if !known {
                ignored.push(format!("'{column}'"));
            }
            known
        });
    }
    let bounded = query.begin.is_some() || query.end.is_some();
    let configured = pipe
        .columns()
        .get("datetime")
        .is_some_and(|column| !column.is_null());
    let guess = (bounded && !configured)
        .then(|| pipe.guess_datetime())
        .flatten();
    let bounds_apply = bounded && (configured || guess.is_some());
    let entire = if filters.is_empty() && !bounds_apply {
        "\n    THIS WILL DELETE THE ENTIRE TABLE!"
    } else {
        ""
    };
    if !ignored.is_empty() {
        warn(
            rt,
            &format!(
                "Ignoring --params on columns that {pipe} does not have: {}.{entire}",
                ignored.join(", ")
            ),
        );
    }
    if let Some(column) = guess {
        warn(
            rt,
            &format!(
                "A datetime wasn't specified for {pipe}.\n    Using column \"{column}\" for datetime bounds..."
            ),
        );
    } else if bounded && !bounds_apply {
        let effect = if entire.is_empty() {
            "\n    Ignoring datetime bounds..."
        } else {
            entire
        };
        warn(
            rt,
            &format!("No datetime could be determined for {pipe}!{effect}"),
        );
    }
    filters
}

/// The range and filters of a deletion, one indented line each.
pub fn range_text(args: &ArgsMap, filters: &Map) -> String {
    let (begin, end) = (bound_str(args, "begin"), bound_str(args, "end"));
    let mut text = String::new();
    if let Some(begin) = &begin {
        text.push_str(&format!("\n    Newer than (>=) {begin}"));
    }
    if let Some(end) = &end {
        text.push_str(&format!(
            "\n    Older than (<){} {end}",
            if begin.is_some() { " " } else { "" }
        ));
    }
    if !filters.is_empty() {
        text.push_str(&format!(
            "\n    Matching params: {}",
            meerschaum_core::Value::Map(filters.clone()).json_dumps()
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
/// `unknown`, never as 0, and filters which no pipe has are not listed.
pub fn confirm_deletion(
    rt: &mut Runtime<'_>,
    inst: &Instance,
    pipes: &[SelectedPipe],
    args: &ArgsMap,
    query: &DataQuery,
) -> Result<bool, ActionError> {
    let session = session(rt);
    let filters: Vec<Map> = pipes
        .iter()
        .map(|sp| warn_ignored(rt, inst, &sp.pipe, query))
        .collect();
    let progress = Progress::start(rt, args, "Counting the rows to delete");
    progress.set_total(pipes.len());
    let (mut total, mut uncounted) = (0i64, 0usize);
    let mut options = Vec::new();
    for (sp, filters) in pipes.iter().zip(&filters) {
        let query = DataQuery {
            params: Some(filters.clone()),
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
        range_text(args, &filters.into_iter().flatten().collect()),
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
