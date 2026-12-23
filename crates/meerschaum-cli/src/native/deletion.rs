//! What a row deletion will remove, shown before it is confirmed: `clear pipes` and a bounded
//! `flush pipes` count the rows with the query they delete with, and `clear pipelines` names the
//! same range.

use meerschaum_connector::DataQuery;
use meerschaum_core::pyfmt::thousands;

use crate::builtin::ActionError;
use crate::dispatch::Runtime;
use crate::format::OptionsArgs;
use crate::format::progress::Progress;
use crate::value::ArgsMap;

use super::pipes::SelectedPipe;
use super::show::bound_str;
use super::{Instance, flag, params, plural, session, warn, yes_no};

/// The range and filters of a deletion, one indented line each.
pub fn range_text(args: &ArgsMap) -> String {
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
    if let Some(params) = params(args).filter(|params| !params.is_empty()) {
        text.push_str(&format!(
            "\n    Matching params: {}",
            meerschaum_core::Value::Map(params).json_dumps()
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
/// `unknown`, never as 0.
pub fn confirm_deletion(
    rt: &mut Runtime<'_>,
    inst: &Instance,
    pipes: &[SelectedPipe],
    args: &ArgsMap,
    query: &DataQuery,
) -> Result<bool, ActionError> {
    let session = session(rt);
    let progress = Progress::start(rt, args, "Counting the rows to delete");
    progress.set_total(pipes.len());
    let (mut total, mut uncounted) = (0i64, 0usize);
    let mut options = Vec::new();
    for sp in pipes {
        let count = session.block_on(inst.conn().get_pipe_rowcount_checked(&sp.pipe, query));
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
        range_text(args),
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
