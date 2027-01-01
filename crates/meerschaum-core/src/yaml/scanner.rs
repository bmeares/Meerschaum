//! A port of PyYAML's `reader.py` and `scanner.py` (PyYAML 6.0.3, pure-Python implementation).
//!
//! The scanner turns the character stream into tokens exactly the way PyYAML does, including
//! the error messages (`while scanning a simple key`, `found character '\t' that cannot start
//! any token`, ...), because those messages reach users through `read_config` warnings.

use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use crate::pyfmt::str_repr;

mod block;
mod directives;
mod error;
mod indicators;
mod scalars;
mod source;
mod token;

use block::SimpleKey;
pub(crate) use error::ScanResult;
pub use error::{ErrorKind, PyYamlError, check_printable};
pub use source::{Mark, Source};
pub use token::{DirectiveValue, Token, TokenKind};

const NUL_WS_BREAK: &str = "\0 \t\r\n\u{85}\u{2028}\u{2029}";
const NUL_SP_BREAK: &str = "\0 \r\n\u{85}\u{2028}\u{2029}";
const NUL_BREAK: &str = "\0\r\n\u{85}\u{2028}\u{2029}";

fn is_in(ch: char, set: &str) -> bool {
    set.contains(ch)
}

fn repr_char(ch: char) -> String {
    str_repr(&ch.to_string())
}

/// The scanner (`yaml.scanner.Scanner` plus the `Reader` it sits on).
pub struct Scanner {
    src: Rc<Source>,
    pointer: usize,
    index: usize,
    line: usize,
    column: usize,
    done: bool,
    flow_level: usize,
    tokens: VecDeque<Token>,
    tokens_taken: usize,
    indent: i64,
    indents: Vec<i64>,
    allow_simple_key: bool,
    possible_simple_keys: BTreeMap<usize, SimpleKey>,
}

impl Scanner {
    /// Create a scanner over `src` and queue the `STREAM-START` token.
    pub fn new(src: Rc<Source>) -> Scanner {
        let mut s = Scanner {
            src,
            pointer: 0,
            index: 0,
            line: 0,
            column: 0,
            done: false,
            flow_level: 0,
            tokens: VecDeque::new(),
            tokens_taken: 0,
            indent: -1,
            indents: Vec::new(),
            allow_simple_key: true,
            possible_simple_keys: BTreeMap::new(),
        };
        // fetch_stream_start
        let mark = s.get_mark();
        s.tokens.push_back(Token {
            kind: TokenKind::StreamStart,
            start: mark,
            end: mark,
        });
        s
    }

    /// The shared source.
    pub fn source(&self) -> &Rc<Source> {
        &self.src
    }

    // ---- reader ----

    fn peek_at(&self, i: usize) -> char {
        self.src
            .chars
            .get(self.pointer + i)
            .copied()
            .unwrap_or('\0')
    }

    fn peek(&self) -> char {
        self.peek_at(0)
    }

    fn prefix(&self, length: usize) -> String {
        let end = (self.pointer + length).min(self.src.chars.len());
        self.src.chars[self.pointer.min(end)..end].iter().collect()
    }

    fn forward_n(&mut self, length: usize) {
        for _ in 0..length {
            let ch = self.src.chars.get(self.pointer).copied().unwrap_or('\0');
            self.pointer += 1;
            self.index += 1;
            let next = self.src.chars.get(self.pointer).copied().unwrap_or('\0');
            if matches!(ch, '\n' | '\u{85}' | '\u{2028}' | '\u{2029}')
                || (ch == '\r' && next != '\n')
            {
                self.line += 1;
                self.column = 0;
            } else if ch != '\u{feff}' {
                self.column += 1;
            }
        }
    }

    fn forward(&mut self) {
        self.forward_n(1);
    }

    fn get_mark(&self) -> Mark {
        Mark {
            index: self.index,
            line: self.line,
            column: self.column,
        }
    }

    fn err(
        &self,
        context: Option<&str>,
        context_mark: Option<Mark>,
        problem: &str,
        problem_mark: Mark,
    ) -> PyYamlError {
        PyYamlError {
            kind: ErrorKind::Scanner,
            message: self.src.marked(
                context,
                context_mark.as_ref(),
                Some(problem),
                Some(&problem_mark),
            ),
        }
    }

    // ---- public methods ----

    /// The next token without consuming it (`peek_token`).
    pub fn peek_token(&mut self) -> ScanResult<Option<&Token>> {
        while self.need_more_tokens()? {
            self.fetch_more_tokens()?;
        }
        Ok(self.tokens.front())
    }

    /// The next token's kind, cloned.
    pub fn peek_kind(&mut self) -> ScanResult<Option<TokenKind>> {
        Ok(self.peek_token()?.map(|t| t.kind.clone()))
    }

    /// Consume and return the next token (`get_token`).
    pub fn get_token(&mut self) -> ScanResult<Option<Token>> {
        while self.need_more_tokens()? {
            self.fetch_more_tokens()?;
        }
        if let Some(t) = self.tokens.pop_front() {
            self.tokens_taken += 1;
            return Ok(Some(t));
        }
        Ok(None)
    }

    fn need_more_tokens(&mut self) -> ScanResult<bool> {
        if self.done {
            return Ok(false);
        }
        if self.tokens.is_empty() {
            return Ok(true);
        }
        self.stale_possible_simple_keys()?;
        Ok(self.next_possible_simple_key() == Some(self.tokens_taken))
    }

    fn fetch_more_tokens(&mut self) -> ScanResult<()> {
        self.scan_to_next_token();
        self.stale_possible_simple_keys()?;
        self.unwind_indent(self.column as i64);
        let ch = self.peek();
        if ch == '\0' {
            return self.fetch_stream_end();
        }
        if ch == '%' && self.check_directive() {
            return self.fetch_directive();
        }
        if ch == '-' && self.check_document_start() {
            return self.fetch_document_indicator(TokenKind::DocumentStart);
        }
        if ch == '.' && self.check_document_end() {
            return self.fetch_document_indicator(TokenKind::DocumentEnd);
        }
        if ch == '[' {
            return self.fetch_flow_collection_start(TokenKind::FlowSequenceStart);
        }
        if ch == '{' {
            return self.fetch_flow_collection_start(TokenKind::FlowMappingStart);
        }
        if ch == ']' {
            return self.fetch_flow_collection_end(TokenKind::FlowSequenceEnd);
        }
        if ch == '}' {
            return self.fetch_flow_collection_end(TokenKind::FlowMappingEnd);
        }
        if ch == ',' {
            return self.fetch_flow_entry();
        }
        if ch == '-' && self.check_block_entry() {
            return self.fetch_block_entry();
        }
        if ch == '?' && self.check_key() {
            return self.fetch_key();
        }
        if ch == ':' && self.check_value() {
            return self.fetch_value();
        }
        if ch == '*' {
            return self.fetch_alias_or_anchor(true);
        }
        if ch == '&' {
            return self.fetch_alias_or_anchor(false);
        }
        if ch == '!' {
            return self.fetch_tag();
        }
        if ch == '|' && self.flow_level == 0 {
            return self.fetch_block_scalar('|');
        }
        if ch == '>' && self.flow_level == 0 {
            return self.fetch_block_scalar('>');
        }
        if ch == '\'' {
            return self.fetch_flow_scalar('\'');
        }
        if ch == '"' {
            return self.fetch_flow_scalar('"');
        }
        if self.check_plain() {
            return self.fetch_plain();
        }
        Err(self.err(
            Some("while scanning for the next token"),
            None,
            &format!(
                "found character {} that cannot start any token",
                repr_char(ch)
            ),
            self.get_mark(),
        ))
    }

    fn push(&mut self, kind: TokenKind, start: Mark, end: Mark) {
        self.tokens.push_back(Token { kind, start, end });
    }

    fn scan_to_next_token(&mut self) {
        if self.index == 0 && self.peek() == '\u{feff}' {
            self.forward();
        }
        let mut found = false;
        while !found {
            while self.peek() == ' ' {
                self.forward();
            }
            if self.peek() == '#' {
                while !is_in(self.peek(), NUL_BREAK) {
                    self.forward();
                }
            }
            if !self.scan_line_break().is_empty() {
                if self.flow_level == 0 {
                    self.allow_simple_key = true;
                }
            } else {
                found = true;
            }
        }
    }

    fn scan_line_break(&mut self) -> String {
        let ch = self.peek();
        if is_in(ch, "\r\n\u{85}") {
            if self.prefix(2) == "\r\n" {
                self.forward_n(2);
            } else {
                self.forward();
            }
            return "\n".to_string();
        } else if ch == '\u{2028}' || ch == '\u{2029}' {
            self.forward();
            return ch.to_string();
        }
        String::new()
    }
}
