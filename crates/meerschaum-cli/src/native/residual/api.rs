//! Run remote API commands and stream their output while filtering the final result.

use super::{
    ActionError, ActionResult, ArgsMap, PyValue, Runtime, SuccessTuple, TupleArgs, info, session,
    warn, words,
};

/// `api [start | label] <command ...>`: send commands to an API instance (or start the server).
pub fn api(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let mut action = words(args, "action");
    if action.is_empty() {
        let doc = crate::action_docs::docstring("api").unwrap_or_default();
        info(rt, doc);
        return Ok(SuccessTuple::fail(
            "Please provide a command to execute (see above).",
        ));
    }
    if matches!(action[0].as_str(), "start" | "boot" | "init") {
        return api_start(args, rt);
    }
    let sysargs = words(args, "sysargs");
    let api_configs = rt
        .config()
        .get(&["meerschaum", "connectors", "api"])
        .map(|v| v.to_map())
        .unwrap_or_default();
    let mut api_label = "main".to_string();
    let mut args_to_send = sysargs.clone();
    if args_to_send.iter().any(|a| a == "api") && !args_to_send.is_empty() {
        args_to_send.remove(0);
    }
    if api_configs.contains_key(&action[0]) {
        api_label = action.remove(0);
        if args_to_send.len() > 1 {
            args_to_send.remove(0);
        }
    }
    let mut kw = args.clone();
    kw.shift_remove("mrsm_instance");
    kw.insert("action".into(), PyValue::str_list(&action));
    kw.insert("sysargs".into(), PyValue::str_list(&args_to_send));
    kw.insert("yes".into(), PyValue::Bool(true));
    let keys = format!("api:{api_label}");
    let (typ, label) = crate::native::session::split_keys(&keys);
    let attrs = crate::native::session::connector_attributes(rt.config(), &typ, &label);
    let connector = meerschaum_connector_api::APIConnector::new(Some(&label), attrs)
        .map_err(|e| ActionError::new("InvalidAttributesError", e.to_string()))?;
    let connector_keys = format!("api:{label}");
    match args.get("mrsm_instance") {
        Some(PyValue::None) | None => {}
        Some(instance) if instance.py_str() == connector_keys => {
            warn(
                rt,
                &format!(
                    "Cannot send Meerschaum instance keys '{}' to itself. Removing from arguments...",
                    instance.py_str()
                ),
            );
        }
        Some(instance) => {
            kw.insert("mrsm_instance".into(), PyValue::Str(instance.py_str()));
        }
    }
    let sysargs = crate::sysargs::parse_dict_to_sysargs(&kw)
        .map_err(|e| ActionError::new(&e.class, e.message))?;
    let sysargs = crate::sysargs::remove_api_executor_keys(&sysargs);
    // An API server of any version runs an action chain in v4's `start pipeline` form.
    let sysargs = meerschaum_core::chain::to_legacy(&sysargs);
    let sess = session(rt);
    let icons = rt.with_formatter(|f| {
        let charset = f.charset();
        ["success", "failure", "success_calm", "failure_calm"]
            .iter()
            .map(|kind| f.formatting_str(&[kind, charset, "icon"]))
            .collect::<Vec<_>>()
    });
    let result = run_streaming(
        rt,
        &sess,
        TupleTailFilter::new(icons),
        move |on_line| async move { connector.do_action(&sysargs, None, on_line).await },
    );
    Ok(result)
}

/// Holds back the streamed lines that are the job's own final `print_tuple` (v4's job log ends
/// with `mrsm.pprint(result)`) so the client, which prints the result itself, shows it once.
///
/// v4's client never sees that line: it stops reading the log when the job's status turns
/// `stopped`, which happens before the daemon prints it. Here the log is complete, so the block
/// that starts with a result icon (and continues on indented lines) is released unless it is
/// exactly the final result.
#[derive(Default)]
struct TupleTailFilter {
    icons: Vec<String>,
    held: Vec<String>,
}

fn strip_ansi(text: &str) -> String {
    use std::sync::OnceLock;
    static ANSI: OnceLock<regex::Regex> = OnceLock::new();
    ANSI.get_or_init(|| regex::Regex::new("\x1b\\[[0-9;]*[A-Za-z]").expect("regex"))
        .replace_all(text, "")
        .into_owned()
}

impl TupleTailFilter {
    /// A filter for the tuples `print_tuple` writes with these icons (success, failure).
    fn new(icons: Vec<String>) -> Self {
        Self {
            icons,
            held: Vec::new(),
        }
    }

    /// The lines to print now for `line`.
    fn feed(&mut self, chunk: String) -> Vec<String> {
        // A websocket frame may carry several lines.
        let mut out = Vec::new();
        for line in chunk.split_inclusive('\n') {
            out.extend(self.feed_line(line.to_string()));
        }
        out
    }

    fn feed_line(&mut self, line: String) -> Vec<String> {
        let plain = strip_ansi(&line);
        let starts_result = self
            .icons
            .iter()
            .any(|icon| !icon.is_empty() && plain.trim_start().starts_with(icon.as_str()));
        if starts_result {
            let out = std::mem::take(&mut self.held);
            self.held.push(line);
            return out;
        }
        if !self.held.is_empty() {
            let continuation = plain.trim().is_empty() || plain.starts_with(char::is_whitespace);
            if continuation {
                self.held.push(line);
                return Vec::new();
            }
            let mut out = std::mem::take(&mut self.held);
            out.push(line);
            return out;
        }
        vec![line]
    }

    /// The held lines to print once the job is done, unless they are exactly `expected` (the text
    /// `print_tuple` makes of the final result).
    fn finish(&mut self, expected: &str) -> Vec<String> {
        let held = std::mem::take(&mut self.held);
        let normalize = |lines: Vec<String>| -> Vec<String> {
            let mut lines: Vec<String> = lines
                .iter()
                .map(|l| strip_ansi(l).trim_end().to_string())
                .collect();
            while lines.last().is_some_and(String::is_empty) {
                lines.pop();
            }
            while lines.first().is_some_and(String::is_empty) {
                lines.remove(0);
            }
            lines
        };
        let expected_lines: Vec<String> =
            expected.split_inclusive('\n').map(String::from).collect();
        if normalize(held.clone()) == normalize(expected_lines) {
            Vec::new()
        } else {
            held
        }
    }
}

/// Run a remote action on the session's runtime and print each line it reports as it arrives (not
/// when the job ends): the task sends the lines over a channel that closes with the task. The
/// job's own final result block is dropped (see [`TupleTailFilter`]).
fn run_streaming<F, Fut>(
    rt: &mut Runtime<'_>,
    sess: &crate::native::Session,
    mut filter: TupleTailFilter,
    make: F,
) -> SuccessTuple
where
    F: FnOnce(Box<dyn FnMut(String) + Send + 'static>) -> Fut,
    Fut: std::future::Future<Output = SuccessTuple> + Send + 'static,
{
    let (sender, receiver) = std::sync::mpsc::channel::<String>();
    let task = sess.handle().spawn(make(Box::new(move |line| {
        let _ = sender.send(line);
    })));
    while let Ok(line) = receiver.recv() {
        for out in filter.feed(line) {
            rt.print(&out);
        }
    }
    let result = sess
        .block_on(task)
        .unwrap_or_else(|e| SuccessTuple::fail(format!("The remote action was interrupted: {e}")));
    let expected = rt.with_formatter(|f| f.print_tuple(&result, TupleArgs::default()));
    for out in filter.finish(&expected) {
        rt.print(&out);
    }
    result
}

/// `_api_start(action, port, ...)`: start the API server. A second word that is an integer is
/// the port when `--port` is not given.
pub fn api_start(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let mut args = args.clone();
    let action = words(&args, "action");
    if args.get("port").is_none_or(|p| matches!(p, PyValue::None))
        && action.len() > 1
        && action[1].trim().parse::<i64>().is_ok()
    {
        args.insert(
            "port".into(),
            PyValue::Int(action[1].trim().parse::<i64>().unwrap_or(0) as i128),
        );
    }
    crate::server::start_api(&args, rt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    /// A stdout that records each write.
    struct Stamped(Arc<Mutex<Vec<(Instant, String)>>>);

    impl std::io::Write for Stamped {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap()
                .push((Instant::now(), String::from_utf8_lossy(buf).into_owned()));
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn the_jobs_own_result_block_is_dropped_only_when_it_is_the_result() {
        let icons = vec!["\u{1f389}".to_string(), "\u{1f4a2}".to_string()];
        let mut filter = TupleTailFilter::new(icons.clone());
        let mut printed = Vec::new();
        for line in ["hi\n", "\n", " \u{1f389} done\n", "    \n"] {
            printed.extend(filter.feed(line.to_string()));
        }
        // Held until the end, then dropped: it is the final result.
        assert_eq!(printed, ["hi\n", "\n"]);
        assert!(filter.finish(" \u{1f389} done\n    \n").is_empty());

        // An icon line in the middle of the output is released by the next block.
        let mut filter = TupleTailFilter::new(icons.clone());
        let mut printed = Vec::new();
        for line in [
            " \u{1f389} step one\n",
            "plain\n",
            " \u{1f4a2} bad\n",
            "    detail\n",
        ] {
            printed.extend(filter.feed(line.to_string()));
        }
        assert_eq!(printed, [" \u{1f389} step one\n", "plain\n"]);
        // The final result is something else: the held block is shown.
        let rest = filter.finish(" \u{1f4a2} other\n");
        assert_eq!(rest, [" \u{1f4a2} bad\n", "    detail\n"]);

        // ANSI styling does not matter for the comparison.
        let mut filter = TupleTailFilter::new(icons);
        assert!(
            filter
                .feed("\x1b[1;92m \u{1f389} ok\x1b[0m\n".into())
                .is_empty()
        );
        assert!(filter.finish(" \u{1f389} ok\n").is_empty());
    }

    #[test]
    fn remote_output_is_printed_as_it_arrives() {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let mut out = Stamped(writes.clone());
        let mut rt = Runtime::system(&mut out);
        let sess = crate::native::Session::new();
        // The job reports a line, then does not go on until the line has been printed: output held
        // back until the job ends would never get there (the wait gives up after `PATIENCE` and the
        // job records it), so no timing of the machine decides the result.
        const PATIENCE: Duration = Duration::from_secs(20);
        let seen = writes.clone();
        let result = run_streaming(
            &mut rt,
            &sess,
            TupleTailFilter::default(),
            |mut on_line| async move {
                let mut printed_while_running = 0;
                for i in 0..3 {
                    on_line(format!("line {i}\n"));
                    let deadline = Instant::now() + PATIENCE;
                    while seen.lock().unwrap().len() <= i && Instant::now() < deadline {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    if seen.lock().unwrap().len() > i {
                        printed_while_running += 1;
                    }
                }
                SuccessTuple::ok(format!("done {printed_while_running}"))
            },
        );
        assert_eq!(result, SuccessTuple::ok("done 3"));
        let writes = writes.lock().unwrap();
        let lines: Vec<&str> = writes.iter().map(|(_, text)| text.as_str()).collect();
        assert_eq!(lines, ["line 0\n", "line 1\n", "line 2\n"]);
    }
}
