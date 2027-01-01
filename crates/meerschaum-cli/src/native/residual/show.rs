//! Render schedule and target listings.

use super::{
    ActionError, ActionResult, ArgsMap, Column, Group, HEAVY_HEAD, OptionsArgs, Overflow,
    Renderable, Runtime, SuccessTuple, Table, Value, dumps, flag, hydrate, pipe_keys, pipe_meta,
    selected_pipes, words,
};

/// `show schedules <schedule> [count]`.
pub fn show_schedules(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let action = words(args, "action");
    let nopretty = flag(args, "nopretty");
    if action.is_empty() {
        return Ok(SuccessTuple::fail("Provide a schedule to be parsed."));
    }
    let schedule = &action[0];
    let default_count = 5i64;
    let count = action
        .get(1)
        .map(|s| s.trim().parse::<i64>().unwrap_or(default_count))
        .unwrap_or(default_count);
    let now = chrono::Utc::now().fixed_offset();
    let mut trigger = match meerschaum_jobs::parse_schedule_warned(schedule, now, None) {
        Ok((t, warnings)) => {
            for message in warnings {
                crate::native::warn(rt, &message);
            }
            t
        }
        Err(meerschaum_jobs::schedule::ScheduleError::Frequency(message)) => {
            return Ok(SuccessTuple::fail(message));
        }
        Err(e) => return Err(ActionError::new("Exception", e.to_string())),
    };
    let mut next: Vec<String> = Vec::new();
    for _ in 0..count.max(0) {
        match trigger.next() {
            Some(dt) => next.push(meerschaum_jobs::schedule::isoformat(&dt).replacen('T', " ", 1)),
            None => break,
        }
    }
    let opts = OptionsArgs {
        num_cols: Some(1),
        nopretty,
        header: Some(format!(
            "Next {} timestamps for schedule '{schedule}':",
            count.min(next.len() as i64)
        )),
        ..OptionsArgs::default()
    };
    let text = rt.with_formatter(|f| f.print_options(&next, &opts));
    rt.print(&text);
    Ok(SuccessTuple::ok("Success"))
}

/// One `show targets` row: `(schema, target)` and the pipes writing to it.
type TargetRow = ((Option<String>, String), Vec<meerschaum_core::Pipe>);

/// `show targets [targets ...]`.
pub fn show_targets(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let action = words(args, "action");
    let nopretty = flag(args, "nopretty");
    let (inst, mut pipes) = selected_pipes(rt, args)?;
    let connector_schema = inst.sql().and_then(|s| s.schema().map(str::to_string));
    let flavor = inst.sql().map(|s| s.flavor().to_string());
    // `{(schema, target): [pipes]}` in first-seen order.
    let mut targets: Vec<TargetRow> = Vec::new();
    for sp in pipes.iter_mut() {
        hydrate(rt, &inst, sp);
        let raw = sp.pipe.raw_parameters().clone();
        let truthy = |k: &str| raw.get(k).filter(|v| v.truthy()).map(Value::py_str);
        let schema = truthy("schema").or_else(|| connector_schema.clone());
        let explicit = truthy("target")
            .or_else(|| truthy("target_name"))
            .or_else(|| truthy("target_table"))
            .or_else(|| truthy("target_table_name"));
        let target = match explicit {
            Some(t) => t,
            None => {
                let legacy = sp.pipe.target_legacy();
                match &flavor {
                    Some(f) => {
                        meerschaum_core::pipe::truncate_item_name(&legacy, f).unwrap_or(legacy)
                    }
                    None => legacy,
                }
            }
        };
        let key = (schema, target);
        match targets.iter().position(|(k, _)| *k == key) {
            Some(i) => targets[i].1.push(sp.pipe.clone()),
            None => targets.push((key, vec![sp.pipe.clone()])),
        }
    }
    if !action.is_empty() {
        targets.retain(|((_, target), _)| action.contains(target));
    }
    if targets.is_empty() {
        return Ok(SuccessTuple::fail("No targets to show."));
    }
    if nopretty {
        let mut out = String::new();
        for ((schema, target), pipes) in &targets {
            match schema.as_deref().filter(|s| !s.is_empty()) {
                Some(s) => out.push_str(&format!("{s}.{target}\n")),
                None => out.push_str(&format!("{target}\n")),
            }
            for pipe in pipes {
                out.push_str(&format!("{}\n", dumps(&Value::Map(pipe_meta(pipe)))));
            }
        }
        rt.print(&out);
        return Ok(SuccessTuple::ok("Success"));
    }
    targets.sort_by(|a, b| {
        let key =
            |t: &((Option<String>, String), _)| (t.0.0.clone().unwrap_or_default(), t.0.1.clone());
        key(a).cmp(&key(b))
    });
    let text = rt.with_formatter(|f| {
        let mut table = Table::new();
        table.box_chars = Some(HEAVY_HEAD);
        table.show_lines = true;
        table.header_style = crate::format::rich::style::StyleRef::Name("bold".into());
        for header in ["Schema", "Target", "Pipes"] {
            table.add_column(Column {
                header: crate::format::rich::text::Text::plain_text(header),
                overflow: Overflow::Fold,
                ..Column::default()
            });
        }
        for ((schema, target), pipes) in &targets {
            let texts: Vec<Box<dyn Renderable>> = pipes
                .iter()
                .map(|p| Box::new(f.pipe_repr_text(&pipe_keys(p))) as Box<dyn Renderable>)
                .collect();
            table.add_row(vec![
                Some(Box::new(crate::format::rich::text::Text::plain_text(
                    schema.as_deref().unwrap_or(""),
                )) as Box<dyn Renderable>),
                Some(Box::new(crate::format::rich::text::Text::plain_text(
                    target,
                ))),
                Some(Box::new(Group { renderables: texts })),
            ]);
        }
        f.console().print(&table)
    });
    rt.print(&text);
    Ok(SuccessTuple::ok("Success"))
}
