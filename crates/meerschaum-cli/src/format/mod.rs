//! The Rust CLI's formatting toolkit: a port of the parts of `meerschaum/utils/formatting/`
//! (and `meerschaum.utils.warnings.info` / `warn`) that the core actions use.
//!
//! v4 renders through `rich` on a forced truecolor console (`get_console()`), `pprintpp` when ANSI
//! is disabled, and `tabulate` for DataFrames. [`rich`] is a byte-compatible port of the rich
//! pieces involved (styles, `Text` wrapping, `Table`, `Panel`, `Tree`, `Columns`, `Pretty` and
//! `ReprHighlighter`); [`pprintpp`] and [`tabulate`] port the other two. The output of every
//! public function here is checked byte for byte against v4 by `tests/format.rs` (fixture
//! `tests/fixtures/format.json`).
//!
//! `ANSI` / `UNICODE` come from the `formatting:ansi` / `formatting:unicode` config keys; the
//! console width follows rich (`$COLUMNS`, else the terminal of stdin/stdout/stderr, else 80) and
//! `print_options` column fitting follows `get_cols_lines` (the terminal of stdout, else
//! `$COLUMNS`, else 100).

pub mod dataframe;
pub mod graph;
pub mod live;
pub mod pprintpp;
pub mod progress;
pub mod rich;
pub mod tabulate;

use meerschaum_core::config::Config;
use meerschaum_core::pyfmt::{JsonStyle, json_dumps, parse_arguments_str, py_strip};
use meerschaum_core::value::{Map, Value};
use meerschaum_core::{SuccessTuple, static_config};

use rich::console::{Console, Renderable};
use rich::panel::{Columns, Panel, Tree};
use rich::pretty::{Pretty, PyObj};
use rich::style::{Style, StyleRef};
use rich::table::{Column, SIMPLE, Table};
use rich::text::Text;

pub use tabulate::{Cell, Frame, format_dataframe};

/// The `ANSI` / `UNICODE` settings and the terminal geometry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatSettings {
    /// `formatting:ansi`.
    pub ansi: bool,
    /// `formatting:unicode`.
    pub unicode: bool,
    /// The rich console width.
    pub width: usize,
    /// `get_cols_lines()[0]` (used by `print_options`).
    pub cols: usize,
    /// `NO_COLOR` is set.
    pub no_color: bool,
}

/// `os.get_terminal_size(fd)` for stdin (0), stdout (1) or stderr (2).
pub fn terminal_width(fd: i32) -> Option<usize> {
    let size = match fd {
        0 => terminal_size::terminal_size_of(std::io::stdin()),
        1 => terminal_size::terminal_size_of(std::io::stdout()),
        _ => terminal_size::terminal_size_of(std::io::stderr()),
    };
    size.map(|(w, _)| w.0 as usize).filter(|w| *w > 0)
}

/// rich's `Console.size.width` for `Console(force_terminal=True)`: `$COLUMNS` if it is all
/// digits, else the terminal size of stdin, stdout or stderr, else 80 (also 80 for a dumb
/// terminal).
pub fn console_width(
    env: impl Fn(&str) -> Option<String>,
    terminal: impl Fn(i32) -> Option<usize>,
) -> usize {
    if matches!(
        env("TERM").map(|t| t.to_lowercase()).as_deref(),
        Some("dumb" | "unknown")
    ) {
        return 80;
    }
    let mut width = [0, 1, 2].iter().find_map(|fd| terminal(*fd));
    if let Some(columns) = env("COLUMNS")
        && !columns.is_empty()
        && columns.chars().all(|c| c.is_ascii_digit())
    {
        width = columns.parse().ok();
    }
    match width {
        Some(w) if w > 0 => w,
        _ => 80,
    }
}

/// `get_cols_lines()[0]`: the terminal of stdout, else `$COLUMNS`, else 100.
pub fn cols_lines_width(
    env: impl Fn(&str) -> Option<String>,
    terminal: impl Fn(i32) -> Option<usize>,
) -> usize {
    terminal(1)
        .or_else(|| env("COLUMNS").and_then(|c| c.trim().parse().ok()))
        .unwrap_or(100)
}

/// `FORCE_COLOR` asks for ANSI styles even off a terminal (any value but empty, `0`, `false` or
/// `no`).
pub fn force_color(env: impl Fn(&str) -> Option<String>) -> bool {
    env("FORCE_COLOR").is_some_and(|v| {
        let v = v.trim().to_lowercase();
        !v.is_empty() && v != "0" && v != "false" && v != "no"
    })
}

/// `NO_COLOR` (any non-empty value): no colors and no other styles.
pub fn no_color(env: impl Fn(&str) -> Option<String>) -> bool {
    env("NO_COLOR").is_some_and(|v| !v.is_empty())
}

/// Whether the process is a job's (`MRSM_DAEMON_ID` names the job): its log keeps the styles,
/// which the console and `show logs` render.
pub fn in_job(env: impl Fn(&str) -> Option<String>) -> bool {
    env(crate::env::DAEMON_ID).is_some_and(|v| !v.is_empty())
}

/// Whether output may be styled, before `formatting:ansi`: stdout is a terminal, or the process
/// runs in a job, or `FORCE_COLOR` is set. Off a terminal (`mrsm show pipes > pipes.txt`, a pipe
/// into another program) there are no escape sequences.
pub fn ansi_allowed(env: impl Fn(&str) -> Option<String> + Copy, stdout_terminal: bool) -> bool {
    stdout_terminal || in_job(env) || force_color(env)
}

/// The variable to give a child process whose output this process relays through a pipe (a
/// chain step with `--timeout-seconds`): `FORCE_COLOR=1` when this process prints styles, so the
/// child's output looks like this process's. Otherwise the child, writing to a pipe, prints
/// plain text by itself (`NO_COLOR` and `formatting:ansi` are inherited).
pub fn relay_env(settings: &FormatSettings) -> Option<(&'static str, &'static str)> {
    settings.ansi.then_some(("FORCE_COLOR", "1"))
}

impl FormatSettings {
    /// Settings from the config registry, the process environment and whether stdout is a
    /// terminal (see [`ansi_allowed`] and [`no_color`]).
    pub fn detect(config: &Config, env: impl Fn(&str) -> Option<String> + Copy) -> FormatSettings {
        let terminal = std::io::IsTerminal::is_terminal(&std::io::stdout());
        Self::detect_with(config, env, terminal)
    }

    /// [`FormatSettings::detect`] with the terminal check given.
    pub fn detect_with(
        config: &Config,
        env: impl Fn(&str) -> Option<String> + Copy,
        stdout_terminal: bool,
    ) -> FormatSettings {
        let flag = |key: &str, default: bool| {
            config
                .get(&["formatting", key])
                .map(|v| v.truthy())
                .unwrap_or(default)
        };
        FormatSettings {
            ansi: flag("ansi", true) && ansi_allowed(env, stdout_terminal),
            unicode: flag("unicode", !cfg!(windows)),
            width: console_width(env, terminal_width),
            cols: cols_lines_width(env, terminal_width),
            no_color: no_color(env),
        }
    }
}

/// Pipes grouped as `{connector: {metric: [pipes]}}` (in insertion order).
type ConnectorGroup = (String, Vec<(String, Vec<PipeKeys>)>);

/// A pipe's keys, as `pipe_repr` reads them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipeKeys {
    /// `connector_keys`.
    pub connector: String,
    /// `metric_key`.
    pub metric: String,
    /// `location_key`.
    pub location: Option<String>,
    /// `instance_keys` (`None`: the configured default instance).
    pub instance: Option<String>,
}

impl PipeKeys {
    /// Keys without a location or instance.
    pub fn new(connector: &str, metric: &str) -> PipeKeys {
        PipeKeys {
            connector: connector.into(),
            metric: metric.into(),
            location: None,
            instance: None,
        }
    }
}

/// `print_options(...)` keyword arguments.
#[derive(Debug, Clone)]
pub struct OptionsArgs {
    /// `nopretty`.
    pub nopretty: bool,
    /// `name`.
    pub name: String,
    /// `header`.
    pub header: Option<String>,
    /// `num_cols`.
    pub num_cols: Option<usize>,
    /// `adjust_cols`.
    pub adjust_cols: bool,
    /// `sort_options`.
    pub sort_options: bool,
    /// `number_options`.
    pub number_options: bool,
}

impl Default for OptionsArgs {
    fn default() -> Self {
        OptionsArgs {
            nopretty: false,
            name: "options".into(),
            header: None,
            num_cols: None,
            adjust_cols: true,
            sort_options: false,
            number_options: false,
        }
    }
}

/// `print_tuple(...)` keyword arguments.
#[derive(Debug, Clone, Copy)]
pub struct TupleArgs {
    /// `skip_common`.
    pub skip_common: bool,
    /// `common_only`.
    pub common_only: bool,
    /// `upper_padding`.
    pub upper_padding: usize,
    /// `lower_padding`.
    pub lower_padding: usize,
    /// `calm`.
    pub calm: bool,
}

impl Default for TupleArgs {
    fn default() -> Self {
        TupleArgs {
            skip_common: true,
            common_only: false,
            upper_padding: 1,
            lower_padding: 1,
            calm: false,
        }
    }
}

/// The formatting functions, bound to settings and the config registry.
pub struct Formatter<'c> {
    /// The settings.
    pub settings: FormatSettings,
    config: &'c Config,
    console: Console,
    formatting: Map,
    default_instance: String,
}

fn get_path<'v>(map: &'v Map, keys: &[&str]) -> Option<&'v Value> {
    let (first, rest) = keys.split_first()?;
    let mut v = map.get(*first)?;
    for k in rest {
        v = v.get(k)?;
    }
    Some(v)
}

fn get_str(map: &Map, keys: &[&str]) -> String {
    match get_path(map, keys) {
        Some(Value::Str(s)) => s.clone(),
        Some(Value::Null) | None => String::new(),
        Some(v) => v.py_str(),
    }
}

impl<'c> Formatter<'c> {
    /// A formatter over a config registry.
    pub fn new(settings: FormatSettings, config: &'c Config) -> Formatter<'c> {
        let formatting = config
            .get(&["formatting"])
            .and_then(|v| v.as_map().cloned())
            .unwrap_or_default();
        let default_instance = config
            .get(&["meerschaum", "instance"])
            .map(|v| v.py_str())
            .unwrap_or_else(|| "sql:main".into());
        let mut console = Console::new(settings.width);
        console.no_color = settings.no_color;
        Formatter {
            settings,
            config,
            console,
            formatting,
            default_instance,
        }
    }

    /// The config registry.
    pub fn config(&self) -> &Config {
        self.config
    }

    /// The rich console (`get_console()`).
    pub fn console(&self) -> &Console {
        &self.console
    }

    /// `CHARSET`.
    pub fn charset(&self) -> &'static str {
        if self.settings.unicode {
            "unicode"
        } else {
            "ascii"
        }
    }

    /// `get_config('formatting', *keys)` as a string.
    pub fn formatting_str(&self, keys: &[&str]) -> String {
        get_str(&self.formatting, keys)
    }

    /// The configured default instance (`meerschaum:instance`).
    pub fn default_instance(&self) -> &str {
        &self.default_instance
    }

    /// `colored(text, style=style)`: render through the console (wrapping at its width).
    pub fn colored(&self, text: &str, style: &str) -> String {
        self.console.text_to_str(&Text::new(text, style))
    }

    /// `rich_text_to_str(text)`.
    pub fn text_to_str(&self, text: &Text) -> String {
        self.console.text_to_str(text)
    }

    /// `fill_ansi(string, style)`: style the segments that have no style yet.
    pub fn fill_ansi(&self, string: &str, style: &str) -> String {
        let mut msg = Text::from_ansi(string, "");
        let length = msg.len();
        let mut plain: Vec<(usize, usize)> = Vec::new();
        // PARITY: `iterate_chunks(msg.spans, 2)` only looks at the gap inside each pair of spans.
        let spans = msg.spans.clone();
        for pair in spans.chunks(2) {
            let left = pair[0].end;
            let right = pair.get(1).map(|s| s.start).unwrap_or(length);
            if left != right {
                plain.push((left, right));
            }
        }
        if let (Some(first), Some(last)) = (spans.first(), spans.last()) {
            if first.start != 0 {
                plain.insert(0, (0, first.start));
            }
            if !plain.is_empty() && last.end != length && plain.last().map(|p| p.1) != Some(length)
            {
                plain.push((last.end, length));
            }
        }
        if !plain.is_empty() {
            for (left, right) in plain {
                msg.stylize(style, left, Some(right));
            }
        } else {
            msg = Text::new(&msg.plain(), style);
        }
        self.console.text_to_str(&msg)
    }

    /// `pipe_repr(pipe, as_rich_text=True)`.
    pub fn pipe_repr_text(&self, pipe: &PipeKeys) -> Text {
        self.pipe_repr_text_with(pipe, true)
    }

    /// `pipe_repr(pipe, as_rich_text=True, ansi=ansi)`.
    pub fn pipe_repr_text_with(&self, pipe: &PipeKeys, ansi: bool) -> Text {
        let style = |key: &str| -> String {
            if self.settings.ansi && ansi {
                self.formatting_str(&["pipes", "__repr__", "ansi", "styles", key])
            } else {
                String::new()
            }
        };
        let pipe_style = style("Pipe");
        let markup = |s: &str| {
            if pipe_style.is_empty() {
                Text::plain_text(s)
            } else {
                let mut t = Text::plain_text(s);
                t.stylize(pipe_style.as_str(), 0, None);
                t
            }
        };
        let colored = |s: &str, st: &str| Text::new(s, st);
        let instance = pipe
            .instance
            .clone()
            .unwrap_or_else(|| self.default_instance.clone());
        let mut text = markup("Pipe(");
        text.append_text(&colored(
            &format!("'{}'", pipe.connector),
            &style("connector"),
        ));
        text.append_text(&markup(", "));
        text.append_text(&colored(&format!("'{}'", pipe.metric), &style("metric")));
        if let Some(loc) = &pipe.location {
            text.append_text(&colored(", ", &style("punctuation")));
            text.append_text(&colored(&format!("'{loc}'"), &style("location")));
        }
        if instance != self.default_instance {
            text.append_text(&colored(", instance=", &style("punctuation")));
            text.append_text(&colored(&format!("'{instance}'"), &style("instance")));
        }
        text.append_text(&markup(")"));
        text
    }

    /// `Pipeline('name'[, instance='...'])`, styled like `pipe_repr`: the brackets take the `Pipe`
    /// style, the name the metric style and a non-default instance the instance style.
    pub fn pipeline_repr_text(&self, name: &str, instance: &str) -> Text {
        let style = |key: &str| -> String {
            if self.settings.ansi {
                self.formatting_str(&["pipes", "__repr__", "ansi", "styles", key])
            } else {
                String::new()
            }
        };
        let quoted = |s: &str| crate::value::PyValue::str(s).py_repr();
        // A span, not the base style: the base style of the first piece would cover the rest.
        let mut text = Text::plain_text("Pipeline(");
        let pipe_style = style("Pipe");
        if !pipe_style.is_empty() {
            text.stylize(pipe_style.as_str(), 0, None);
        }
        text.append_text(&Text::new(&quoted(name), style("metric").as_str()));
        if instance != self.default_instance {
            text.append_text(&Text::new(", instance=", style("punctuation").as_str()));
            text.append_text(&Text::new(&quoted(instance), style("instance").as_str()));
        }
        text.append_text(&Text::new(")", style("Pipe").as_str()));
        text
    }

    /// `pipe_repr(pipe)`.
    pub fn pipe_repr(&self, pipe: &PipeKeys) -> String {
        self.text_to_str(&self.pipe_repr_text(pipe))
            .replace('\n', "")
    }

    /// `highlight_pipes(message)`.
    pub fn highlight_pipes(&self, message: &str) -> String {
        if !message.contains("Pipe(") {
            return message.to_string();
        }
        let mut msg = String::new();
        for (i, segment) in message.split("Pipe(").enumerate() {
            if i == 0 {
                msg.push_str(segment);
                continue;
            }
            let Some(paren) = segment.find(')') else {
                msg.push_str("Pipe(");
                msg.push_str(segment);
                continue;
            };
            let args_str = &segment[..paren];
            match self.parse_pipe_args(args_str) {
                Some(keys) => {
                    msg.push_str(&self.pipe_repr(&keys));
                    msg.push_str(&segment[paren + 1..]);
                }
                None => {
                    msg.push_str("Pipe(");
                    msg.push_str(segment);
                }
            }
        }
        msg
    }

    fn parse_pipe_args(&self, args_str: &str) -> Option<PipeKeys> {
        let (args, kwargs) = parse_arguments_str(args_str).ok()?;
        let as_str = |v: &Value| match v {
            Value::Str(s) => Some(s.clone()),
            _ => None,
        };
        let connector = as_str(args.first()?)?;
        let metric = as_str(args.get(1)?)?;
        let location = match args.get(2) {
            None | Some(Value::Null) => None,
            Some(v) => Some(as_str(v)?),
        };
        let instance = match kwargs.get("instance") {
            None => None,
            Some(v) => Some(as_str(v)?),
        };
        Some(PipeKeys {
            connector,
            metric,
            location,
            instance,
        })
    }

    /// `format_success_tuple(tup, upper_padding, lower_padding, left_padding, calm)`.
    pub fn format_success_tuple(
        &self,
        tup: &SuccessTuple,
        upper_padding: usize,
        lower_padding: usize,
        left_padding: usize,
        calm: bool,
    ) -> String {
        let mut status = if tup.success { "success" } else { "failure" }.to_string();
        if calm {
            status.push_str("_calm");
        }
        let icon = self.formatting_str(&[&status, self.charset(), "icon"]);
        let msg = format!(
            "{}{icon} {}",
            " ".repeat(left_padding),
            self.highlight_pipes(&tup.message)
        );
        let mut lines: Vec<String> = msg.split('\n').map(str::to_string).collect();
        for line in lines.iter_mut().skip(1) {
            if !line.starts_with(' ') {
                *line = format!("    {line}");
            }
        }
        if self.settings.ansi {
            let style = self.formatting_str(&[&status, "ansi", "rich", "style"]);
            lines[0] = self.fill_ansi(&lines[0], &style);
        }
        format!(
            "{}{}{}",
            "\n".repeat(upper_padding),
            lines.join("\n"),
            "\n".repeat(lower_padding)
        )
    }

    /// `print_tuple(tup, ...)`: the printed text (empty when skipped).
    pub fn print_tuple(&self, tup: &SuccessTuple, args: TupleArgs) -> String {
        let ignored = static_config()
            .system
            .success
            .ignore
            .iter()
            .any(|m| m.as_deref() == Some(py_strip(&tup.message)));
        let mut skip_common = args.skip_common;
        let mut do_print = true;
        if args.common_only {
            skip_common = false;
            do_print = ignored;
        }
        if skip_common {
            do_print = !ignored;
        }
        if !do_print {
            return String::new();
        }
        format!(
            "{}\n",
            self.format_success_tuple(tup, args.upper_padding, args.lower_padding, 1, args.calm)
        )
    }

    /// `make_header(message, ruler, left_pad, top, top_pad)`.
    pub fn make_header_with(
        &self,
        message: &str,
        ruler: &str,
        left_pad: usize,
        top: bool,
        top_pad: usize,
    ) -> String {
        let ruler = if self.settings.unicode { ruler } else { "-" };
        let max_length = message
            .split('\n')
            .map(|w| w.chars().count())
            .max()
            .unwrap_or(0);
        let left = " ".repeat(left_pad);
        let rule = ruler.repeat(max_length);
        format!(
            "{}{left}{}{}\n{left}{rule}",
            if top {
                "\n".repeat(top_pad)
            } else {
                String::new()
            },
            if top {
                format!("{rule}\n")
            } else {
                String::new()
            },
            message.replace('\n', &format!("\n{left}")),
        )
    }

    /// `make_header(message)`.
    pub fn make_header(&self, message: &str) -> String {
        self.make_header_with(message, "─", 2, false, 1)
    }

    /// `print_options(options, ...)`: the printed text.
    pub fn print_options(&self, options: &[String], args: &OptionsArgs) -> String {
        let mut options: Vec<String> = options.to_vec();
        if args.sort_options {
            options.sort();
        }
        let header = args
            .header
            .clone()
            .unwrap_or_else(|| format!("\nAvailable {}", args.name));
        let mut num_cols = args.num_cols.unwrap_or(8);

        if args.nopretty {
            let mut out = String::new();
            for option in &options {
                out.push_str(option);
                out.push('\n');
            }
            return out;
        }

        if args.adjust_cols && !options.is_empty() {
            let cols = self.settings.cols as i64;
            while num_cols > 1 {
                let n = num_cols as i64;
                // `int(x / y)` truncates toward zero.
                let cell_len = (((cols - 4) - 3 * (n - 1)) as f64 / n as f64).trunc() as i64;
                let too_big = options
                    .iter()
                    .filter(|o| string_width(o) as i64 > cell_len)
                    .count();
                if too_big > options.len() / 3 {
                    num_cols -= 1;
                    continue;
                }
                break;
            }
        }

        let mut table = Table::new();
        table.title = Some(Text::new(&header, ""));
        table.box_chars = Some(SIMPLE);
        table.show_header = false;
        table.expand = true;
        for _ in 0..num_cols {
            table.add_column(Column::default());
        }
        let item = |i: usize, option: &str| -> Box<dyn Renderable> {
            let mut item = self.highlight_pipes(option);
            if args.number_options {
                item = format!("{}. {item}", i + 1);
            }
            Box::new(Text::from_ansi(&item, ""))
        };
        if options.len() < 12 {
            for (i, option) in options.iter().enumerate() {
                table.add_row(vec![Some(item(i, option))]);
            }
        } else {
            let num_rows = options.len().div_ceil(num_cols);
            for i in 0..num_rows {
                let mut row: Vec<Option<Box<dyn Renderable>>> = Vec::new();
                for j in 0..num_cols {
                    let index = i + j * num_rows;
                    if index < options.len() {
                        // PARITY: numbered multi-column options use the row number (`i + 1`).
                        row.push(Some(item(i, &options[index])));
                    } else {
                        row.push(Some(Box::new(Text::plain_text(""))));
                    }
                }
                table.add_row(row);
            }
        }
        self.console.print(&table)
    }

    /// [`Formatter::print_options`] for names that must never be cut off (`show actions`): as
    /// many columns as fit the console, each as wide as its longest name, filled top to bottom
    /// (fewer than 12 names: one per line). `--nopretty` prints one name per line.
    pub fn print_names(&self, names: &[String], args: &OptionsArgs) -> String {
        let mut names: Vec<String> = names.to_vec();
        if args.sort_options {
            names.sort();
        }
        if args.nopretty {
            return names.iter().map(|n| format!("{n}\n")).collect();
        }
        let header = args
            .header
            .clone()
            .unwrap_or_else(|| format!("\nAvailable {}", args.name));
        let width = self.settings.width.max(20);
        let (margin, gap) = (2usize, 3usize);
        let layout = |cols: usize| -> (usize, Vec<usize>) {
            let rows = names.len().div_ceil(cols.max(1)).max(1);
            let widths: Vec<usize> = names
                .chunks(rows)
                .map(|column| column.iter().map(|n| string_width(n)).max().unwrap_or(0))
                .collect();
            (rows, widths)
        };
        let mut cols = if names.len() < 12 { 1 } else { 8 };
        let (rows, widths) = loop {
            let (rows, widths) = layout(cols);
            let total =
                margin + widths.iter().sum::<usize>() + gap * widths.len().saturating_sub(1);
            if cols == 1 || total <= width {
                break (rows, widths);
            }
            cols -= 1;
        };
        let mut out = String::new();
        for line in header.split('\n') {
            let pad = width.saturating_sub(string_width(line)) / 2;
            let centered = format!("{}{line}", " ".repeat(pad));
            out.push_str(centered.trim_end());
            out.push('\n');
        }
        out.push('\n');
        for r in 0..rows {
            let mut line = " ".repeat(margin);
            for (c, w) in widths.iter().enumerate() {
                let Some(name) = names.get(c * rows + r) else {
                    continue;
                };
                if c > 0 {
                    line.push_str(&" ".repeat(gap));
                }
                line.push_str(name);
                line.push_str(&" ".repeat(w.saturating_sub(string_width(name))));
            }
            out.push_str(line.trim_end());
            out.push('\n');
        }
        out.push('\n');
        out
    }

    /// `print_options` without rich (`nopretty=False, no_rich=True`): the header and a bullet
    /// list.
    pub fn print_options_plain(&self, options: &[String], args: &OptionsArgs) -> String {
        let header = args
            .header
            .clone()
            .unwrap_or_else(|| format!("\nAvailable {}", args.name));
        let mut out = format!("\n{}\n", self.make_header(&header));
        for (i, option) in options.iter().enumerate() {
            let marker = if args.number_options {
                format!("{}.", i + 1)
            } else {
                "-".into()
            };
            out.push_str(&format!("  {marker} {option}\n"));
        }
        out.push('\n');
        out
    }

    /// `pprint(obj, nopretty=...)`: the printed text.
    pub fn pprint(&self, obj: &PyObj, nopretty: bool) -> String {
        if let PyObj::Tuple(items) = obj
            && items.len() == 2
            && let (PyObj::Bool(success), PyObj::Str(message)) = (&items[0], &items[1])
        {
            return self.print_tuple(
                &SuccessTuple {
                    success: *success,
                    message: message.clone(),
                },
                TupleArgs::default(),
            );
        }
        let obj = match obj {
            PyObj::Dict(_) => replace_password(obj),
            other => other.clone(),
        };
        if nopretty {
            let text = match obj.to_value() {
                Some(v) => json_dumps(&v, JsonStyle::Default, true),
                None => obj.py_str(),
            };
            return format!("{text}\n");
        }
        if self.settings.ansi {
            match &obj {
                PyObj::Dict(_) | PyObj::List(_) | PyObj::Tuple(_) | PyObj::Set(_) => {
                    self.console.print(&Pretty {
                        obj: &obj,
                        highlight: true,
                    })
                }
                other => {
                    // `console.print(obj)` highlights `str(obj)` with `ReprHighlighter`.
                    let mut t = Text::plain_text(&other.py_str());
                    rich::pretty::highlight_repr(&mut t);
                    self.console.print_text(&t)
                }
            }
        } else {
            pprintpp::pprint(&obj, 4, 80)
        }
    }

    /// `pprint_pipes(pipes)`: the pipes tree by connector, metric and location.
    pub fn pprint_pipes(&self, pipes: &[PipeKeys]) -> String {
        // Group as `{connector: {metric: {location: pipe}}}` in insertion order.
        let mut grouped: Vec<ConnectorGroup> = Vec::new();
        for p in pipes {
            let ci = match grouped.iter().position(|(c, _)| *c == p.connector) {
                Some(i) => i,
                None => {
                    grouped.push((p.connector.clone(), Vec::new()));
                    grouped.len() - 1
                }
            };
            let metrics = &mut grouped[ci].1;
            let mi = match metrics.iter().position(|(m, _)| *m == p.metric) {
                Some(i) => i,
                None => {
                    metrics.push((p.metric.clone(), Vec::new()));
                    metrics.len() - 1
                }
            };
            let locations = &mut metrics[mi].1;
            match locations.iter().position(|l| l.location == p.location) {
                Some(i) => locations[i] = p.clone(),
                None => locations.push(p.clone()),
            }
        }
        let icon = |k: &str| self.formatting_str(&["pipes", self.charset(), "icons", k]);
        let style = |k: &str| {
            if self.settings.ansi {
                self.formatting_str(&["pipes", "ansi", "styles", k])
            } else {
                String::new()
            }
        };
        let mut out = String::from("\n");
        if !self.settings.unicode {
            out.push_str(&self.ascii_pipes(&grouped, &icon, &style));
            return out;
        }
        // PARITY: `sorted_dict(pipes)` sorts by the values (dicts), which raises TypeError for
        // two or more connectors and returns the dictionary unchanged (`utils/misc.py:426`).
        let mut key = Text::plain_text("\n");
        key.append_text(&Text::new(
            &format!("{}Connector", icon("connector")),
            style("connector"),
        ));
        key.append_text(&Text::plain_text("\n\n"));
        key.append_text(&Text::new(
            &format!("{}Metric", icon("metric")),
            style("metric"),
        ));
        key.append_text(&Text::plain_text("\n\n"));
        key.append_text(&Text::new(
            &format!("{}Location", icon("location")),
            style("location"),
        ));
        key.append_text(&Text::plain_text("\n"));
        let mut panel = Panel::new(Box::new(key));
        panel.title = Some(Text::new(&format!("{}Keys", icon("key")), style("guide")));
        panel.border_style = StyleRef::Name(style("guide"));
        panel.expand = true;

        let mut cols: Vec<Box<dyn Renderable>> = vec![Box::new(panel)];
        for (conn, metrics) in &grouped {
            let mut conn_tree = Tree::new(
                Box::new(Text::new(
                    &format!("{}{conn}", icon("connector")),
                    style("connector"),
                )),
                style("connector"),
            );
            for (metric, locations) in metrics {
                let mut metric_tree = Tree::new(
                    Box::new(Text::new(
                        &format!("{}{metric}", icon("metric")),
                        style("metric"),
                    )),
                    style("metric"),
                );
                for pipe in locations {
                    let loc = match &pipe.location {
                        None => Text::new("None", style("none")),
                        Some(l) => Text::new(l, style("location")),
                    };
                    let mut label = Text::plain_text(&icon("location"));
                    label.append_text(&loc);
                    label.append_text(&Text::plain_text("\n"));
                    label.append_text(&self.pipe_repr_text(pipe));
                    label.append_text(&Text::plain_text("\n"));
                    metric_tree.add(Box::new(label));
                }
                conn_tree.add(Box::new(metric_tree));
            }
            cols.push(Box::new(conn_tree));
        }
        out.push_str(&self.console.print(&Columns {
            renderables: cols,
            equal: false,
        }));
        out
    }

    fn ascii_pipes(
        &self,
        grouped: &[ConnectorGroup],
        icon: &dyn Fn(&str) -> String,
        style: &dyn Fn(&str) -> String,
    ) -> String {
        // `asciitree.LeftAligned()` over `{connector: {metric: {location + repr: {}}}}`.
        fn child(lines: &mut Vec<String>, label_lines: Vec<String>, last: bool) {
            for (i, l) in label_lines.into_iter().enumerate() {
                let prefix = match (i, last) {
                    (0, _) => " +-- ",
                    (_, false) => " |  ",
                    (_, true) => "    ",
                };
                lines.push(format!("{prefix}{l}"));
            }
        }
        let mut cols: Vec<Text> = Vec::new();
        let mut key = Text::plain_text("     ");
        key.append_text(&Text::new("Key", "underline"));
        key.append_text(&Text::plain_text("\n\n  "));
        key.append_text(&Text::new("Connector", style("connector")));
        key.append_text(&Text::plain_text("\n   +-- "));
        key.append_text(&Text::new("Metric", style("metric")));
        key.append_text(&Text::plain_text("\n       +-- "));
        key.append_text(&Text::new("Location", style("location")));
        key.append_text(&Text::plain_text("\n\n"));
        cols.push(key);
        for (conn, metrics) in grouped {
            let conn_label =
                self.colored(&format!("{}{conn}", icon("connector")), &style("connector"));
            let mut replace: Vec<(String, Text)> =
                vec![(conn_label.clone(), Text::new(conn, style("connector")))];
            let mut lines = vec![conn_label];
            for (mi, (metric, locations)) in metrics.iter().enumerate() {
                let metric_label =
                    self.colored(&format!("{}{metric}", icon("metric")), &style("metric"));
                replace.push((metric_label.clone(), Text::new(metric, style("metric"))));
                let mut metric_lines = vec![metric_label];
                for (li, pipe) in locations.iter().enumerate() {
                    let loc_style = if pipe.location.is_none() {
                        style("none")
                    } else {
                        style("location")
                    };
                    let loc = pipe.location.clone().unwrap_or_else(|| "None".into());
                    let colored_loc =
                        self.colored(&format!("{}{loc}", icon("location")), &loc_style);
                    replace.push((colored_loc.clone(), Text::new(&loc, loc_style.as_str())));
                    // `pipe.__repr__()` is plain outside an interactive interpreter.
                    let repr = self
                        .text_to_str(&self.pipe_repr_text_with(pipe, false))
                        .replace('\n', "");
                    let label = format!("{colored_loc}\n         {repr}\n");
                    let label_lines: Vec<String> = vec![label];
                    child(&mut metric_lines, label_lines, li + 1 == locations.len());
                }
                child(&mut lines, metric_lines, mi + 1 == metrics.len());
            }
            let tree = lines.join("\n");
            let col = if !self.settings.unicode && !self.settings.ansi {
                Text::plain_text(&tree)
            } else {
                replace_tree_text(&tree, &replace)
            };
            cols.push(col);
        }
        let renderables: Vec<Box<dyn Renderable>> = cols
            .into_iter()
            .map(|t| Box::new(t) as Box<dyn Renderable>)
            .collect();
        self.console.print(&Columns {
            renderables,
            equal: false,
        })
    }

    /// `info(message, icon=True)`: the printed text.
    pub fn info(&self, message: &str, icon: bool) -> String {
        let mut message = message.to_string();
        if icon {
            message = format!(
                " {} {message}",
                self.formatting_str(&["info", self.charset(), "icon"])
            );
        }
        if self.settings.ansi {
            message = self.highlight_pipes(&message);
            let style = self.formatting_str(&["info", "ansi", "rich", "style"]);
            let lines: Vec<&str> = message.split('\n').collect();
            let mut out = self.fill_ansi(lines[0], &style);
            if lines.len() > 1 {
                out.push('\n');
                out.push_str(&lines[1..].join("\n"));
            }
            message = out;
        }
        format!("{message}\n")
    }

    /// `warn(message, stack=False)`: the text written to stderr.
    pub fn warn(&self, message: &str) -> String {
        let icon = self.formatting_str(&["warnings", self.charset(), "icon"]);
        let mut msg = format!(" {icon} {message}");
        if self.settings.ansi {
            let style = self.formatting_str(&["warnings", "ansi", "rich", "style"]);
            msg = self.fill_ansi(&self.highlight_pipes(&msg), &style);
        }
        format!("{msg}\n")
    }
}

/// `replace_tree_text`: swap each colored label in the tree for a styled `Text`.
fn replace_tree_text(tree: &str, replace: &[(String, Text)]) -> Text {
    let mut tree_text = Text::plain_text(tree);
    for (colored, text) in replace {
        let lines = tree_text.split_str(colored, false);
        let mut parts: Vec<Text> = Vec::new();
        for part in &lines {
            parts.push(part.clone());
            parts.push(text.clone());
        }
        let last_is_blank = lines
            .last()
            .is_some_and(|l| l.is_empty() && l.spans.is_empty());
        if !last_is_blank {
            parts.pop();
        }
        let mut joined = Text::plain_text("");
        for part in &parts {
            joined = joined.plus(part);
        }
        tree_text = joined;
    }
    tree_text
}

/// `string_width(string)`: the longest line, in code points.
pub fn string_width(s: &str) -> usize {
    s.split('\n').map(|w| w.chars().count()).max().unwrap_or(0)
}

/// `replace_password(d)`: mask `password` values and the password inside `uri` values.
pub fn replace_password(obj: &PyObj) -> PyObj {
    let PyObj::Dict(items) = obj else {
        return obj.clone();
    };
    PyObj::Dict(
        items
            .iter()
            .map(|(k, v)| {
                let key = k.py_str();
                let new = if let PyObj::Dict(_) = v {
                    replace_password(v)
                } else if key.to_lowercase().contains("password") {
                    PyObj::Str("*".repeat(v.py_str().chars().count()))
                } else if key.to_lowercase() == "uri" {
                    match v {
                        PyObj::Str(uri) => match uri_user_password(uri) {
                            Some((user, password)) => PyObj::Str(uri.replace(
                                &format!("{user}:{password}"),
                                &format!("{user}:{}", "*".repeat(password.chars().count())),
                            )),
                            None => v.clone(),
                        },
                        _ => v.clone(),
                    }
                } else {
                    v.clone()
                };
                (k.clone(), new)
            })
            .collect(),
    )
}

/// The username and password of a SQLAlchemy URL (`make_url(uri)`), if both are present.
fn uri_user_password(uri: &str) -> Option<(String, String)> {
    let (scheme, rest) = uri.split_once("://")?;
    if scheme.is_empty()
        || !scheme
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '+')
    {
        return None;
    }
    let at = rest.rfind('@')?;
    let userinfo = &rest[..at];
    let (user, password) = userinfo.split_once(':')?;
    if user.contains('/') {
        return None;
    }
    let decode = |s: &str| percent_decode(s);
    Some((decode(user), decode(password)))
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(b) = u8::from_str_radix(&s[i + 1..i + 3], 16)
        {
            out.push(b);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Strip SGR sequences (`remove_ansi`).
pub fn remove_ansi(s: &str) -> String {
    static RE: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"\x1b\[[0-9;]*m").expect("regex"));
    RE.replace_all(s, "").into_owned()
}

/// A style definition is truthy (non-empty).
pub fn style_is_set(style: &str) -> bool {
    !style.is_empty()
}

/// The null style (re-exported for callers building texts).
pub fn null_style() -> Style {
    Style::null()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(root: &std::path::Path, patch: Option<&str>) -> Config {
        let mut env = vec![
            (
                "MRSM_ROOT_DIR".to_string(),
                root.to_string_lossy().into_owned(),
            ),
            (
                "MRSM_PLUGINS_DIR".to_string(),
                root.join("plugins").to_string_lossy().into_owned(),
            ),
        ];
        if let Some(patch) = patch {
            env.push(("MRSM_CONFIG".to_string(), patch.to_string()));
        }
        let mut opts = meerschaum_core::config::ConfigOptions::with_env(env);
        opts.allow_writes = false;
        opts.home = root.to_path_buf();
        Config::new(opts).unwrap()
    }

    fn env_of(
        vars: &'static [(&'static str, &'static str)],
    ) -> impl Fn(&str) -> Option<String> + Copy {
        move |key: &str| {
            vars.iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| v.to_string())
        }
    }

    #[test]
    fn styles_only_on_a_terminal_in_a_job_or_when_forced() {
        let tmp = tempfile::tempdir().unwrap();
        let registry = config(tmp.path(), None);
        let detect = |vars: &'static [(&'static str, &'static str)], terminal: bool| {
            FormatSettings::detect_with(&registry, env_of(vars), terminal)
        };
        assert!(detect(&[], true).ansi);
        assert!(!detect(&[], false).ansi, "a pipe or a file gets plain text");
        assert!(detect(&[("FORCE_COLOR", "1")], false).ansi);
        assert!(detect(&[("FORCE_COLOR", "true")], false).ansi);
        for off in ["", "0", "false", "no"] {
            let vars: &'static [(&'static str, &'static str)] =
                Box::leak(vec![("FORCE_COLOR", off)].into_boxed_slice());
            assert!(!detect(vars, false).ansi, "FORCE_COLOR={off:?}");
        }
        assert!(
            detect(&[("MRSM_DAEMON_ID", "my-job")], false).ansi,
            "a job's log keeps its colors"
        );
        assert!(!detect(&[("MRSM_DAEMON_ID", "")], false).ansi);
        let no_color = detect(&[("NO_COLOR", "1")], true);
        assert!(no_color.no_color);
        assert!(
            !detect(&[("NO_COLOR", "")], true).no_color,
            "an empty value is unset"
        );
        // `formatting:ansi: false` still turns styles off.
        let plain = config(tmp.path(), Some(r#"{"formatting": {"ansi": false}}"#));
        assert!(!FormatSettings::detect_with(&plain, env_of(&[("FORCE_COLOR", "1")]), true).ansi);
    }

    #[test]
    fn no_color_renders_without_any_style() {
        let tmp = tempfile::tempdir().unwrap();
        let config = config(tmp.path(), None);
        let mut settings = FormatSettings::detect_with(&config, env_of(&[]), true);
        let styled = Formatter::new(settings.clone(), &config).warn("Careful.");
        assert!(styled.contains('\x1b'), "{styled:?}");
        settings.no_color = true;
        let plain = Formatter::new(settings, &config).warn("Careful.");
        assert!(!plain.contains('\x1b'), "{plain:?}");
        assert_eq!(remove_ansi(&styled), plain);
    }

    #[test]
    fn names_are_never_cut_off() {
        let tmp = tempfile::tempdir().unwrap();
        let config = config(tmp.path(), None);
        let mut settings = FormatSettings::detect_with(&config, env_of(&[]), false);
        settings.width = 80;
        settings.cols = 100;
        let f = Formatter::new(settings, &config);
        let names: Vec<String> = [
            "analyze",
            "api",
            "attach",
            "backup",
            "bootstrap",
            "clear",
            "compose",
            "compress",
            "copy",
            "decompress",
            "deduplicate",
            "delete",
            "doctor",
            "drop",
            "edit",
            "flush",
            "help",
            "index",
            "install",
            "login",
            "partition",
            "pause",
            "plan",
            "prune",
            "python",
            "register",
            "reload",
            "restart",
            "restore",
            "setup",
            "show",
            "sql",
            "stack",
            "start",
            "stop",
            "sync",
            "tag",
            "uninstall",
            "upgrade",
            "vacuum",
            "verify",
            "watch",
            "a_rather_long_plugin_action_name",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let opts = OptionsArgs {
            name: "actions".into(),
            sort_options: true,
            ..OptionsArgs::default()
        };
        let text = f.print_names(&names, &opts);
        assert!(!text.contains('…'), "{text}");
        for name in &names {
            assert!(
                text.split_whitespace().any(|w| w == name),
                "{name} missing:\n{text}"
            );
        }
        assert!(text.lines().all(|l| string_width(l) <= 80), "{text}");
        assert!(text.contains("Available actions"), "{text}");
        // Fewer than 12 names: one per line. `--nopretty`: one per line, nothing else.
        let few = f.print_names(&names[..3], &opts);
        assert_eq!(
            few.lines().filter(|l| !l.trim().is_empty()).count(),
            4,
            "{few}"
        );
        let plain = f.print_names(
            &names[..3],
            &OptionsArgs {
                nopretty: true,
                ..opts
            },
        );
        assert_eq!(plain, "analyze\napi\nattach\n");
    }
}
