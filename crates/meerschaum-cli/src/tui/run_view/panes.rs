//! Draw the run header, Gantt chart, node table, log and details pane.

use super::{
    Phase, RunMonitor, Theme, Tone, bound_str, centered, first_line, fmt_duration, short_label,
    truncate,
};
use chrono::{DateTime, Utc};
use ratatui::Frame;
use ratatui::layout::{Constraint, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Clear, Paragraph, Row, Table, Wrap};

/// One Gantt bar as cells: `(waited, planned-only, active)` spans in `width` cells.
///
/// `start` / `end` are seconds from the run start (`end` is now for a running node); the
/// planned span shades the cells where the node was expected but has not run.
pub fn gantt_cells(
    span: f64,
    width: usize,
    actual: Option<(f64, f64)>,
    planned: Option<(f64, f64)>,
) -> Vec<char> {
    let mut cells = vec![' '; width];
    if width == 0 {
        return cells;
    }
    let span = span.max(0.001);
    let cell = |secs: f64| -> usize {
        ((secs.max(0.0) / span) * width as f64)
            .floor()
            .min(width as f64) as usize
    };
    if let Some((s, e)) = planned {
        let (a, b) = (cell(s).min(width - 1), cell(e).max(cell(s) + 1).min(width));
        for c in &mut cells[a..b] {
            *c = 'p';
        }
    }
    if let Some((s, e)) = actual {
        let a = cell(s).min(width - 1);
        let b = cell(e).max(a + 1).min(width);
        for c in &mut cells[..a] {
            if *c == ' ' {
                *c = 'w';
            }
        }
        for c in &mut cells[a..b] {
            *c = 'a';
        }
    }
    cells
}

impl RunMonitor {
    pub(super) fn draw_header(&self, frame: &mut Frame<'_>, area: Rect, theme: &Theme) {
        let now = self.now();
        let (running, ok, failed, other, waiting) = self.state.tally();
        let status = self.state.status_name();
        let tone = match status {
            "running" => Tone::Active,
            "failed" => Tone::Bad,
            _ => Tone::Good,
        };
        let total = self.state.num_nodes.max(self.state.nodes.len());
        let mut spans = vec![
            Span::styled(format!(" {status} "), theme.style(tone)),
            Span::raw(format!(
                " wall {}  nodes {total}  workers {}  ",
                fmt_duration(self.state.wall_seconds(now)),
                self.state.workers
            )),
            Span::styled(format!("{running} running "), theme.style(Tone::Active)),
            Span::styled(format!("{ok} ok "), theme.style(Tone::Good)),
            Span::styled(format!("{failed} failed "), theme.style(Tone::Bad)),
        ];
        if other > 0 {
            spans.push(Span::styled(
                format!("{other} skipped "),
                theme.style(Tone::Warn),
            ));
        }
        spans.push(Span::styled(
            format!("{waiting} waiting"),
            theme.style(Tone::Dim),
        ));
        let mut lines = vec![Line::from(spans)];
        if let Some(message) = &self.state.message {
            lines.push(Line::from(Span::styled(
                format!(" {}", first_line(message)),
                theme.style(tone),
            )));
        }
        frame.render_widget(Paragraph::new(lines), area);
    }

    pub(super) fn draw_gantt(&self, frame: &mut Frame<'_>, area: Rect, theme: &Theme) {
        let block = Block::default()
            .borders(Borders::ALL)
            .border_set(theme.border())
            .title(" Timeline ");
        let inner = block.inner(area);
        frame.render_widget(block, area);
        if inner.height == 0 || inner.width < 4 {
            return;
        }
        let now = self.now();
        let start = self.state.started;
        let label_w = (inner.width as usize / 3).clamp(4, 40);
        let dur_w = 8;
        let bar_w = (inner.width as usize).saturating_sub(label_w + dur_w + 2);
        let secs_of = |t: DateTime<Utc>| -> f64 {
            start.map_or(0.0, |s| (t - s).num_milliseconds().max(0) as f64 / 1000.0)
        };
        // D24: the axis is the observed wall time; forecasts never stretch it.
        let span = self.state.wall_seconds(now).max(1.0);
        let (done, waited, planned) = theme.bars();
        let rows = inner.height as usize;
        let offset = scroll_offset(self.selected, rows, self.state.nodes.len());
        let mut lines = Vec::new();
        for (i, node) in self
            .state
            .nodes
            .values()
            .enumerate()
            .skip(offset)
            .take(rows)
        {
            let actual = node
                .started
                .map(|s| (secs_of(s), node.finished.map_or(secs_of(now), secs_of)));
            // Forecasts are opt-in (`p`, D24).
            let plan = node
                .planned_start_seconds
                .zip(node.planned_duration_seconds)
                .filter(|(_, d)| self.show_plan && *d > 0.0)
                .map(|(s, d)| (s, s + d));
            let cells = gantt_cells(span, bar_w, actual, plan);
            let label = truncate(&short_label(&node.pipe_ref), label_w, theme.ellipsis());
            let label_style = if i == self.selected {
                theme.selected()
            } else {
                Style::default()
            };
            let mut spans = vec![Span::styled(format!("{label:<label_w$}"), label_style)];
            spans.push(Span::raw(" "));
            let bar_tone = node.phase.tone();
            let mut run = String::new();
            let mut kind = ' ';
            let flush = |spans: &mut Vec<Span<'static>>, run: &mut String, kind: char| {
                if run.is_empty() {
                    return;
                }
                let style = match kind {
                    'a' => theme.style(bar_tone),
                    'p' | 'w' => theme.style(Tone::Dim),
                    _ => Style::default(),
                };
                spans.push(Span::styled(std::mem::take(run), style));
            };
            for c in cells {
                if c != kind {
                    flush(&mut spans, &mut run, kind);
                    kind = c;
                }
                run.push_str(match c {
                    'a' => done,
                    'w' => waited,
                    'p' => planned,
                    _ => " ",
                });
            }
            flush(&mut spans, &mut run, kind);
            let dur = node
                .duration_seconds(now)
                .map(fmt_duration)
                .unwrap_or_default();
            spans.push(Span::styled(
                format!(" {dur:>dur_w$}", dur_w = dur_w - 1),
                theme.style(Tone::Dim),
            ));
            lines.push(Line::from(spans));
        }
        frame.render_widget(Paragraph::new(lines), inner);
    }

    pub(super) fn draw_table(&self, frame: &mut Frame<'_>, area: Rect, theme: &Theme) {
        let now = self.now();
        let header = Row::new(
            [
                "node", "state", "action", "chunks", "ins", "upd", "rows/s", "try", "time",
            ]
            .map(|h| Cell::from(h).style(theme.style(Tone::Accent))),
        );
        let rows_visible = area.height.saturating_sub(3) as usize;
        let offset = scroll_offset(self.selected, rows_visible, self.state.nodes.len());
        let rows: Vec<Row> = self
            .state
            .nodes
            .values()
            .enumerate()
            .skip(offset)
            .take(rows_visible)
            .map(|(i, n)| {
                let tries = if n.retries > 0 {
                    format!("{} ({}r)", n.attempt, n.retries)
                } else if n.attempt > 0 {
                    n.attempt.to_string()
                } else {
                    String::new()
                };
                let row = Row::new(vec![
                    Cell::from(short_label(&n.pipe_ref)),
                    Cell::from(n.phase.name()).style(theme.style(n.phase.tone())),
                    Cell::from(n.action.map(|a| a.name()).unwrap_or("")),
                    Cell::from(n.chunk_progress()),
                    Cell::from(if n.inserted > 0 {
                        n.inserted.to_string()
                    } else {
                        String::new()
                    }),
                    Cell::from(if n.updated + n.upserted > 0 {
                        (n.updated + n.upserted).to_string()
                    } else {
                        String::new()
                    }),
                    Cell::from(
                        n.rows_per_second(now)
                            .map(|r| format!("{r:.0}"))
                            .unwrap_or_default(),
                    ),
                    Cell::from(tries),
                    Cell::from(
                        n.duration_seconds(now)
                            .map(fmt_duration)
                            .unwrap_or_default(),
                    ),
                ]);
                if i == self.selected {
                    row.style(theme.selected())
                } else {
                    row
                }
            })
            .collect();
        let table = Table::new(
            rows,
            [
                Constraint::Min(12),
                Constraint::Length(15),
                Constraint::Length(11),
                Constraint::Length(10),
                Constraint::Length(8),
                Constraint::Length(8),
                Constraint::Length(7),
                Constraint::Length(6),
                Constraint::Length(7),
            ],
        )
        .header(header)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_set(theme.border())
                .title(" Nodes "),
        );
        frame.render_widget(table, area);
    }

    pub(super) fn draw_log(&self, frame: &mut Frame<'_>, area: Rect, theme: &Theme) {
        let title = if self.log_scroll > 0 {
            format!(" Events (scrolled {} up, End follows) ", self.log_scroll)
        } else {
            " Events ".to_string()
        };
        let block = Block::default()
            .borders(Borders::ALL)
            .border_set(theme.border())
            .title(title);
        let inner = block.inner(area);
        frame.render_widget(block, area);
        let rows = inner.height as usize;
        let total = self.state.log.len();
        let end = total.saturating_sub(self.log_scroll.min(total.saturating_sub(rows.min(total))));
        let start = end.saturating_sub(rows);
        let lines: Vec<Line> = self
            .state
            .log
            .range(start..end)
            .map(|l| {
                let mut spans = vec![Span::styled(
                    format!("{} ", l.ts.format("%H:%M:%S")),
                    theme.style(Tone::Dim),
                )];
                if let Some(node) = &l.node {
                    spans.push(Span::raw(format!("{node}  ")));
                }
                spans.extend(crate::tui::theme::ansi_spans(
                    &l.text,
                    theme.style(l.tone),
                    theme.color,
                ));
                Line::from(spans)
            })
            .collect();
        frame.render_widget(Paragraph::new(lines), inner);
    }

    pub(super) fn draw_details(&self, frame: &mut Frame<'_>, area: Rect, theme: &Theme) {
        let Some(n) = self.selected_node() else {
            return;
        };
        let now = self.now();
        let fmt_ts = |t: Option<DateTime<Utc>>| {
            t.map(|t| t.format("%Y-%m-%d %H:%M:%S UTC").to_string())
                .unwrap_or_else(|| "-".into())
        };
        let mut rows: Vec<(&str, String)> = vec![
            ("pipe", n.pipe_ref.label()),
            ("instance", n.pipe_ref.instance_keys().to_string()),
            ("state", n.phase.name().to_string()),
            (
                "action",
                n.action
                    .map(|a| format!("{a}{}", if n.provisional { " (provisional)" } else { "" }))
                    .unwrap_or_else(|| "-".into()),
            ),
            ("reason", n.reason.clone()),
            ("attempt", format!("{} ({} retried)", n.attempt, n.retries)),
            ("chunks", n.chunk_progress()),
        ];
        if let Some((begin, end)) = &n.chunk_window {
            rows.push((
                "window",
                format!("{} -> {}", bound_str(begin), bound_str(end)),
            ));
        }
        rows.extend([
            ("rows", n.rows.to_string()),
            (
                "changed",
                format!(
                    "{} inserted, {} updated, {} upserted",
                    n.inserted, n.updated, n.upserted
                ),
            ),
            (
                "rows/s",
                n.rows_per_second(now)
                    .map(|r| format!("{r:.1}"))
                    .unwrap_or_else(|| "-".into()),
            ),
            ("started", fmt_ts(n.started)),
            ("finished", fmt_ts(n.finished)),
            (
                "duration",
                n.duration_seconds(now)
                    .map(fmt_duration)
                    .unwrap_or_else(|| "-".into()),
            ),
        ]);
        if let (Some(s), Some(d)) = (n.planned_start_seconds, n.planned_duration_seconds) {
            rows.push((
                "planned",
                format!("+{} for {}", fmt_duration(s), fmt_duration(d)),
            ));
        }
        let mut lines: Vec<Line> = rows
            .into_iter()
            .map(|(k, v)| {
                Line::from(vec![
                    Span::styled(format!("{k:>9}  "), theme.style(Tone::Accent)),
                    Span::raw(v),
                ])
            })
            .collect();
        if let Some(message) = &n.message {
            lines.push(Line::from(""));
            for l in message.lines().take(12) {
                lines.push(Line::from(Span::styled(
                    l.to_string(),
                    theme.style(if n.phase == Phase::Failed {
                        Tone::Bad
                    } else {
                        Tone::Normal
                    }),
                )));
            }
        }
        let w = area.width.saturating_sub(4).min(100);
        let h = (lines.len() as u16 + 2).min(area.height);
        let rect = centered(area, w, h);
        frame.render_widget(Clear, rect);
        frame.render_widget(
            Paragraph::new(lines).wrap(Wrap { trim: false }).block(
                Block::default()
                    .borders(Borders::ALL)
                    .border_set(theme.border())
                    .title(format!(" {} (Esc closes) ", short_label(&n.pipe_ref))),
            ),
            rect,
        );
    }
}

/// The first row to show so that `selected` stays visible in `rows` rows.
pub fn scroll_offset(selected: usize, rows: usize, total: usize) -> usize {
    if rows == 0 || total <= rows {
        return 0;
    }
    selected.saturating_sub(rows - 1).min(total - rows)
}
