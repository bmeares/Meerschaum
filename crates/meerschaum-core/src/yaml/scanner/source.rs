//! Character offsets, line and column marks, and source snippets for diagnostics.

/// A position in the source (`yaml.error.Mark`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mark {
    /// The character offset.
    pub index: usize,
    /// The zero-based line.
    pub line: usize,
    /// The zero-based column.
    pub column: usize,
}

/// The input text, shared by every component that formats an error.
#[derive(Debug)]
pub struct Source {
    /// `<unicode string>`, `<byte string>` or the stream's name.
    pub name: String,
    /// The characters, terminated by a `'\0'` sentinel like the PyYAML reader's buffer.
    pub chars: Vec<char>,
    /// Whether error messages show a snippet (PyYAML shows none for file objects).
    pub snippets: bool,
}

impl Source {
    /// Build a source from text (the sentinel is appended).
    pub fn new(text: &str, name: &str, snippets: bool) -> Source {
        let mut chars: Vec<char> = text.chars().collect();
        chars.push('\0');
        Source {
            name: name.to_string(),
            chars,
            snippets,
        }
    }

    fn snippet(&self, mark: &Mark) -> Option<String> {
        if !self.snippets {
            return None;
        }
        let buffer = &self.chars;
        let pointer = mark.index;
        let max_length = 75.0_f64;
        let is_break =
            |c: char| matches!(c, '\0' | '\r' | '\n' | '\u{85}' | '\u{2028}' | '\u{2029}');
        let mut head = "";
        let mut start = pointer;
        while start > 0 && !is_break(buffer[start - 1]) {
            start -= 1;
            if (pointer - start) as f64 > max_length / 2.0 - 1.0 {
                head = " ... ";
                start += 5;
                break;
            }
        }
        let mut tail = "";
        let mut end = pointer;
        while end < buffer.len() && !is_break(buffer[end]) {
            end += 1;
            if (end - pointer) as f64 > max_length / 2.0 - 1.0 {
                tail = " ... ";
                end -= 5;
                break;
            }
        }
        let snippet: String = buffer[start..end].iter().collect();
        Some(format!(
            "    {head}{snippet}{tail}\n{}^",
            " ".repeat(4 + pointer - start + head.chars().count())
        ))
    }

    /// `str(mark)`.
    pub fn mark_str(&self, mark: &Mark) -> String {
        let mut where_ = format!(
            "  in \"{}\", line {}, column {}",
            self.name,
            mark.line + 1,
            mark.column + 1
        );
        if let Some(snippet) = self.snippet(mark) {
            where_.push_str(":\n");
            where_.push_str(&snippet);
        }
        where_
    }

    /// `str(MarkedYAMLError(context, context_mark, problem, problem_mark))`.
    pub fn marked(
        &self,
        context: Option<&str>,
        context_mark: Option<&Mark>,
        problem: Option<&str>,
        problem_mark: Option<&Mark>,
    ) -> String {
        let mut lines: Vec<String> = Vec::new();
        if let Some(c) = context {
            lines.push(c.to_string());
        }
        if let Some(cm) = context_mark {
            let show = match (problem, problem_mark) {
                (Some(_), Some(pm)) => cm.line != pm.line || cm.column != pm.column,
                _ => true,
            };
            if show {
                lines.push(self.mark_str(cm));
            }
        }
        if let Some(p) = problem {
            lines.push(p.to_string());
        }
        if let Some(pm) = problem_mark {
            lines.push(self.mark_str(pm));
        }
        lines.join("\n")
    }
}
