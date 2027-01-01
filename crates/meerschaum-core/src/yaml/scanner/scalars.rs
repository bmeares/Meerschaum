//! Block, quoted and plain scalars, including line folding and escape sequences.

use super::{
    ErrorKind, Mark, NUL_BREAK, NUL_SP_BREAK, NUL_WS_BREAK, PyYamlError, ScanResult, Scanner,
    Token, TokenKind, is_in, repr_char,
};

impl Scanner {
    pub(super) fn fetch_block_scalar(&mut self, style: char) -> ScanResult<()> {
        self.allow_simple_key = true;
        self.remove_possible_simple_key()?;
        let token = self.scan_block_scalar(style)?;
        self.tokens.push_back(token);
        Ok(())
    }

    pub(super) fn fetch_flow_scalar(&mut self, style: char) -> ScanResult<()> {
        self.save_possible_simple_key()?;
        self.allow_simple_key = false;
        let token = self.scan_flow_scalar(style)?;
        self.tokens.push_back(token);
        Ok(())
    }

    pub(super) fn fetch_plain(&mut self) -> ScanResult<()> {
        self.save_possible_simple_key()?;
        self.allow_simple_key = false;
        let token = self.scan_plain()?;
        self.tokens.push_back(token);
        Ok(())
    }

    pub(super) fn check_plain(&self) -> bool {
        let ch = self.peek();
        !is_in(ch, "\0 \t\r\n\u{85}\u{2028}\u{2029}-?:,[]{}#&*!|>'\"%@`")
            || (!is_in(self.peek_at(1), NUL_WS_BREAK)
                && (ch == '-' || (self.flow_level == 0 && (ch == '?' || ch == ':'))))
    }

    fn scan_block_scalar(&mut self, style: char) -> ScanResult<Token> {
        let folded = style == '>';
        let mut chunks: Vec<String> = Vec::new();
        let start_mark = self.get_mark();
        self.forward();
        let (chomping, increment) = self.scan_block_scalar_indicators(start_mark)?;
        self.scan_block_scalar_ignored_line(start_mark)?;

        let mut min_indent = self.indent + 1;
        if min_indent < 1 {
            min_indent = 1;
        }
        let mut breaks: Vec<String>;
        let mut end_mark;
        let indent: i64;
        match increment {
            None => {
                let (b, max_indent, e) = self.scan_block_scalar_indentation();
                breaks = b;
                end_mark = e;
                indent = min_indent.max(max_indent as i64);
            }
            Some(inc) => {
                indent = min_indent + inc as i64 - 1;
                let (b, e) = self.scan_block_scalar_breaks(indent);
                breaks = b;
                end_mark = e;
            }
        }
        let mut line_break = String::new();

        while self.column as i64 == indent && self.peek() != '\0' {
            chunks.extend(breaks.iter().cloned());
            let leading_non_space = !is_in(self.peek(), " \t");
            let mut length = 0;
            while !is_in(self.peek_at(length), NUL_BREAK) {
                length += 1;
            }
            chunks.push(self.prefix(length));
            self.forward_n(length);
            line_break = self.scan_line_break();
            let (b, e) = self.scan_block_scalar_breaks(indent);
            breaks = b;
            end_mark = e;
            if self.column as i64 == indent && self.peek() != '\0' {
                if folded && line_break == "\n" && leading_non_space && !is_in(self.peek(), " \t") {
                    if breaks.is_empty() {
                        chunks.push(" ".to_string());
                    }
                } else {
                    chunks.push(line_break.clone());
                }
            } else {
                break;
            }
        }

        if chomping != Some(false) {
            chunks.push(line_break);
        }
        if chomping == Some(true) {
            chunks.extend(breaks);
        }
        Ok(Token {
            kind: TokenKind::Scalar(chunks.concat(), false, Some(style)),
            start: start_mark,
            end: end_mark,
        })
    }

    fn scan_block_scalar_indicators(
        &mut self,
        start_mark: Mark,
    ) -> ScanResult<(Option<bool>, Option<usize>)> {
        let mut chomping = None;
        let mut increment = None;
        let mut ch = self.peek();
        let zero_err = |s: &Scanner| {
            s.err(
                Some("while scanning a block scalar"),
                Some(start_mark),
                "expected indentation indicator in the range 1-9, but found 0",
                s.get_mark(),
            )
        };
        if ch == '+' || ch == '-' {
            chomping = Some(ch == '+');
            self.forward();
            ch = self.peek();
            if ch.is_ascii_digit() {
                let inc = ch.to_digit(10).unwrap_or(0) as usize;
                if inc == 0 {
                    return Err(zero_err(self));
                }
                increment = Some(inc);
                self.forward();
            }
        } else if ch.is_ascii_digit() {
            let inc = ch.to_digit(10).unwrap_or(0) as usize;
            if inc == 0 {
                return Err(zero_err(self));
            }
            increment = Some(inc);
            self.forward();
            ch = self.peek();
            if ch == '+' || ch == '-' {
                chomping = Some(ch == '+');
                self.forward();
            }
        }
        let ch = self.peek();
        if !is_in(ch, NUL_SP_BREAK) {
            return Err(self.err(
                Some("while scanning a block scalar"),
                Some(start_mark),
                &format!(
                    "expected chomping or indentation indicators, but found {}",
                    repr_char(ch)
                ),
                self.get_mark(),
            ));
        }
        Ok((chomping, increment))
    }

    fn scan_block_scalar_ignored_line(&mut self, start_mark: Mark) -> ScanResult<()> {
        while self.peek() == ' ' {
            self.forward();
        }
        if self.peek() == '#' {
            while !is_in(self.peek(), NUL_BREAK) {
                self.forward();
            }
        }
        let ch = self.peek();
        if !is_in(ch, NUL_BREAK) {
            return Err(self.err(
                Some("while scanning a block scalar"),
                Some(start_mark),
                &format!(
                    "expected a comment or a line break, but found {}",
                    repr_char(ch)
                ),
                self.get_mark(),
            ));
        }
        self.scan_line_break();
        Ok(())
    }

    fn scan_block_scalar_indentation(&mut self) -> (Vec<String>, usize, Mark) {
        let mut chunks = Vec::new();
        let mut max_indent = 0;
        let mut end_mark = self.get_mark();
        while is_in(self.peek(), " \r\n\u{85}\u{2028}\u{2029}") {
            if self.peek() != ' ' {
                chunks.push(self.scan_line_break());
                end_mark = self.get_mark();
            } else {
                self.forward();
                if self.column > max_indent {
                    max_indent = self.column;
                }
            }
        }
        (chunks, max_indent, end_mark)
    }

    fn scan_block_scalar_breaks(&mut self, indent: i64) -> (Vec<String>, Mark) {
        let mut chunks = Vec::new();
        let mut end_mark = self.get_mark();
        while (self.column as i64) < indent && self.peek() == ' ' {
            self.forward();
        }
        while is_in(self.peek(), "\r\n\u{85}\u{2028}\u{2029}") {
            chunks.push(self.scan_line_break());
            end_mark = self.get_mark();
            while (self.column as i64) < indent && self.peek() == ' ' {
                self.forward();
            }
        }
        (chunks, end_mark)
    }

    fn scan_flow_scalar(&mut self, style: char) -> ScanResult<Token> {
        let double = style == '"';
        let mut chunks: Vec<String> = Vec::new();
        let start_mark = self.get_mark();
        let quote = self.peek();
        self.forward();
        chunks.extend(self.scan_flow_scalar_non_spaces(double, start_mark)?);
        while self.peek() != quote {
            chunks.extend(self.scan_flow_scalar_spaces(double, start_mark)?);
            chunks.extend(self.scan_flow_scalar_non_spaces(double, start_mark)?);
        }
        self.forward();
        let end_mark = self.get_mark();
        Ok(Token {
            kind: TokenKind::Scalar(chunks.concat(), false, Some(style)),
            start: start_mark,
            end: end_mark,
        })
    }

    fn scan_flow_scalar_non_spaces(
        &mut self,
        double: bool,
        start_mark: Mark,
    ) -> ScanResult<Vec<String>> {
        let mut chunks: Vec<String> = Vec::new();
        loop {
            let mut length = 0;
            while !is_in(self.peek_at(length), "'\"\\\0 \t\r\n\u{85}\u{2028}\u{2029}") {
                length += 1;
            }
            if length > 0 {
                chunks.push(self.prefix(length));
                self.forward_n(length);
            }
            let ch = self.peek();
            if !double && ch == '\'' && self.peek_at(1) == '\'' {
                chunks.push("'".to_string());
                self.forward_n(2);
            } else if (double && ch == '\'') || (!double && (ch == '"' || ch == '\\')) {
                chunks.push(ch.to_string());
                self.forward();
            } else if double && ch == '\\' {
                self.forward();
                let ch = self.peek();
                if let Some(rep) = escape_replacement(ch) {
                    chunks.push(rep.to_string());
                    self.forward();
                } else if let Some(length) = escape_code_length(ch) {
                    self.forward();
                    for k in 0..length {
                        if !self.peek_at(k).is_ascii_hexdigit() {
                            return Err(self.err(
                                Some("while scanning a double-quoted scalar"),
                                Some(start_mark),
                                &format!(
                                    "expected escape sequence of {} hexadecimal numbers, but found {}",
                                    length,
                                    repr_char(self.peek_at(k))
                                ),
                                self.get_mark(),
                            ));
                        }
                    }
                    let code = u32::from_str_radix(&self.prefix(length), 16).unwrap_or(0);
                    match char::from_u32(code) {
                        Some(c) => chunks.push(c.to_string()),
                        None if code > 0x10ffff => {
                            return Err(PyYamlError {
                                kind: ErrorKind::Value,
                                message: "chr() arg not in range(0x110000)".to_string(),
                            });
                        }
                        // PARITY: Python keeps a lone surrogate; a Rust string cannot.
                        None => chunks.push('\u{fffd}'.to_string()),
                    }
                    self.forward_n(length);
                } else if is_in(ch, "\r\n\u{85}\u{2028}\u{2029}") {
                    self.scan_line_break();
                    chunks.extend(self.scan_flow_scalar_breaks(double, start_mark)?);
                } else {
                    return Err(self.err(
                        Some("while scanning a double-quoted scalar"),
                        Some(start_mark),
                        &format!("found unknown escape character {}", repr_char(ch)),
                        self.get_mark(),
                    ));
                }
            } else {
                return Ok(chunks);
            }
        }
    }

    fn scan_flow_scalar_spaces(
        &mut self,
        double: bool,
        start_mark: Mark,
    ) -> ScanResult<Vec<String>> {
        let mut chunks: Vec<String> = Vec::new();
        let mut length = 0;
        while is_in(self.peek_at(length), " \t") {
            length += 1;
        }
        let whitespaces = self.prefix(length);
        self.forward_n(length);
        let ch = self.peek();
        if ch == '\0' {
            return Err(self.err(
                Some("while scanning a quoted scalar"),
                Some(start_mark),
                "found unexpected end of stream",
                self.get_mark(),
            ));
        } else if is_in(ch, "\r\n\u{85}\u{2028}\u{2029}") {
            let line_break = self.scan_line_break();
            let breaks = self.scan_flow_scalar_breaks(double, start_mark)?;
            if line_break != "\n" {
                chunks.push(line_break);
            } else if breaks.is_empty() {
                chunks.push(" ".to_string());
            }
            chunks.extend(breaks);
        } else {
            chunks.push(whitespaces);
        }
        Ok(chunks)
    }

    fn scan_flow_scalar_breaks(
        &mut self,
        _double: bool,
        start_mark: Mark,
    ) -> ScanResult<Vec<String>> {
        let mut chunks = Vec::new();
        loop {
            let prefix = self.prefix(3);
            if (prefix == "---" || prefix == "...") && is_in(self.peek_at(3), NUL_WS_BREAK) {
                return Err(self.err(
                    Some("while scanning a quoted scalar"),
                    Some(start_mark),
                    "found unexpected document separator",
                    self.get_mark(),
                ));
            }
            while is_in(self.peek(), " \t") {
                self.forward();
            }
            if is_in(self.peek(), "\r\n\u{85}\u{2028}\u{2029}") {
                chunks.push(self.scan_line_break());
            } else {
                return Ok(chunks);
            }
        }
    }

    fn scan_plain(&mut self) -> ScanResult<Token> {
        let mut chunks: Vec<String> = Vec::new();
        let start_mark = self.get_mark();
        let mut end_mark = start_mark;
        let indent = self.indent + 1;
        let mut spaces: Vec<String> = Vec::new();
        loop {
            let mut length = 0;
            if self.peek() == '#' {
                break;
            }
            loop {
                let ch = self.peek_at(length);
                let flow_extra = if self.flow_level > 0 { ",[]{}" } else { "" };
                if is_in(ch, NUL_WS_BREAK)
                    || (ch == ':'
                        && (is_in(self.peek_at(length + 1), NUL_WS_BREAK)
                            || (!flow_extra.is_empty()
                                && is_in(self.peek_at(length + 1), flow_extra))))
                    || (self.flow_level > 0 && is_in(ch, ",?[]{}"))
                {
                    break;
                }
                length += 1;
            }
            if length == 0 {
                break;
            }
            self.allow_simple_key = false;
            chunks.extend(spaces.iter().cloned());
            chunks.push(self.prefix(length));
            self.forward_n(length);
            end_mark = self.get_mark();
            match self.scan_plain_spaces(indent) {
                Some(s) => spaces = s,
                None => break,
            }
            if spaces.is_empty()
                || self.peek() == '#'
                || (self.flow_level == 0 && (self.column as i64) < indent)
            {
                break;
            }
        }
        Ok(Token {
            kind: TokenKind::Scalar(chunks.concat(), true, None),
            start: start_mark,
            end: end_mark,
        })
    }

    /// `None` stands for Python's bare `return` (a document separator follows).
    fn scan_plain_spaces(&mut self, _indent: i64) -> Option<Vec<String>> {
        let mut chunks: Vec<String> = Vec::new();
        let mut length = 0;
        while self.peek_at(length) == ' ' {
            length += 1;
        }
        let whitespaces = self.prefix(length);
        self.forward_n(length);
        let ch = self.peek();
        if is_in(ch, "\r\n\u{85}\u{2028}\u{2029}") {
            let line_break = self.scan_line_break();
            self.allow_simple_key = true;
            let prefix = self.prefix(3);
            if (prefix == "---" || prefix == "...") && is_in(self.peek_at(3), NUL_WS_BREAK) {
                return None;
            }
            let mut breaks: Vec<String> = Vec::new();
            while is_in(self.peek(), " \r\n\u{85}\u{2028}\u{2029}") {
                if self.peek() == ' ' {
                    self.forward();
                } else {
                    breaks.push(self.scan_line_break());
                    let prefix = self.prefix(3);
                    if (prefix == "---" || prefix == "...") && is_in(self.peek_at(3), NUL_WS_BREAK)
                    {
                        return None;
                    }
                }
            }
            if line_break != "\n" {
                chunks.push(line_break);
            } else if breaks.is_empty() {
                chunks.push(" ".to_string());
            }
            chunks.extend(breaks);
        } else if !whitespaces.is_empty() {
            chunks.push(whitespaces);
        }
        Some(chunks)
    }
}

fn escape_replacement(ch: char) -> Option<char> {
    Some(match ch {
        '0' => '\0',
        'a' => '\x07',
        'b' => '\x08',
        't' | '\t' => '\x09',
        'n' => '\x0A',
        'v' => '\x0B',
        'f' => '\x0C',
        'r' => '\x0D',
        'e' => '\x1B',
        ' ' => '\x20',
        '"' => '"',
        '\\' => '\\',
        '/' => '/',
        'N' => '\u{85}',
        '_' => '\u{a0}',
        'L' => '\u{2028}',
        'P' => '\u{2029}',
        _ => return None,
    })
}

fn escape_code_length(ch: char) -> Option<usize> {
    match ch {
        'x' => Some(2),
        'u' => Some(4),
        'U' => Some(8),
        _ => None,
    }
}
