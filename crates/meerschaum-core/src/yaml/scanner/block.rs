//! Block indentation, sequence entries and mapping keys, including implied simple keys.

use super::{Mark, NUL_WS_BREAK, ScanResult, Scanner, Token, TokenKind, is_in};

#[derive(Debug, Clone)]
pub(super) struct SimpleKey {
    token_number: usize,
    required: bool,
    index: usize,
    line: usize,
    mark: Mark,
    column: usize,
}

impl Scanner {
    // ---- simple keys ----

    pub(super) fn next_possible_simple_key(&self) -> Option<usize> {
        self.possible_simple_keys
            .values()
            .map(|k| k.token_number)
            .min()
    }

    pub(super) fn stale_possible_simple_keys(&mut self) -> ScanResult<()> {
        let levels: Vec<usize> = self.possible_simple_keys.keys().copied().collect();
        for level in levels {
            let key = self.possible_simple_keys[&level].clone();
            if key.line != self.line || self.index - key.index > 1024 {
                if key.required {
                    return Err(self.err(
                        Some("while scanning a simple key"),
                        Some(key.mark),
                        "could not find expected ':'",
                        self.get_mark(),
                    ));
                }
                self.possible_simple_keys.remove(&level);
            }
        }
        Ok(())
    }

    pub(super) fn save_possible_simple_key(&mut self) -> ScanResult<()> {
        let required = self.flow_level == 0 && self.indent == self.column as i64;
        if self.allow_simple_key {
            self.remove_possible_simple_key()?;
            let token_number = self.tokens_taken + self.tokens.len();
            let key = SimpleKey {
                token_number,
                required,
                index: self.index,
                line: self.line,
                column: self.column,
                mark: self.get_mark(),
            };
            self.possible_simple_keys.insert(self.flow_level, key);
        }
        Ok(())
    }

    pub(super) fn remove_possible_simple_key(&mut self) -> ScanResult<()> {
        if let Some(key) = self.possible_simple_keys.get(&self.flow_level) {
            if key.required {
                return Err(self.err(
                    Some("while scanning a simple key"),
                    Some(key.mark),
                    "could not find expected ':'",
                    self.get_mark(),
                ));
            }
            self.possible_simple_keys.remove(&self.flow_level);
        }
        Ok(())
    }

    // ---- indentation ----

    pub(super) fn unwind_indent(&mut self, column: i64) {
        if self.flow_level > 0 {
            return;
        }
        while self.indent > column {
            let mark = self.get_mark();
            self.indent = self.indents.pop().unwrap_or(-1);
            self.tokens.push_back(Token {
                kind: TokenKind::BlockEnd,
                start: mark,
                end: mark,
            });
        }
    }

    fn add_indent(&mut self, column: i64) -> bool {
        if self.indent < column {
            self.indents.push(self.indent);
            self.indent = column;
            return true;
        }
        false
    }

    pub(super) fn fetch_block_entry(&mut self) -> ScanResult<()> {
        if self.flow_level == 0 {
            if !self.allow_simple_key {
                return Err(self.err(
                    None,
                    None,
                    "sequence entries are not allowed here",
                    self.get_mark(),
                ));
            }
            if self.add_indent(self.column as i64) {
                let mark = self.get_mark();
                self.push(TokenKind::BlockSequenceStart, mark, mark);
            }
        }
        self.allow_simple_key = true;
        self.remove_possible_simple_key()?;
        let start = self.get_mark();
        self.forward();
        let end = self.get_mark();
        self.push(TokenKind::BlockEntry, start, end);
        Ok(())
    }

    pub(super) fn fetch_key(&mut self) -> ScanResult<()> {
        if self.flow_level == 0 {
            if !self.allow_simple_key {
                return Err(self.err(
                    None,
                    None,
                    "mapping keys are not allowed here",
                    self.get_mark(),
                ));
            }
            if self.add_indent(self.column as i64) {
                let mark = self.get_mark();
                self.push(TokenKind::BlockMappingStart, mark, mark);
            }
        }
        self.allow_simple_key = self.flow_level == 0;
        self.remove_possible_simple_key()?;
        let start = self.get_mark();
        self.forward();
        let end = self.get_mark();
        self.push(TokenKind::Key, start, end);
        Ok(())
    }

    pub(super) fn fetch_value(&mut self) -> ScanResult<()> {
        if let Some(key) = self.possible_simple_keys.remove(&self.flow_level) {
            let pos = key.token_number - self.tokens_taken;
            self.tokens.insert(
                pos,
                Token {
                    kind: TokenKind::Key,
                    start: key.mark,
                    end: key.mark,
                },
            );
            if self.flow_level == 0 && self.add_indent(key.column as i64) {
                self.tokens.insert(
                    pos,
                    Token {
                        kind: TokenKind::BlockMappingStart,
                        start: key.mark,
                        end: key.mark,
                    },
                );
            }
            self.allow_simple_key = false;
        } else {
            if self.flow_level == 0 {
                if !self.allow_simple_key {
                    return Err(self.err(
                        None,
                        None,
                        "mapping values are not allowed here",
                        self.get_mark(),
                    ));
                }
                if self.add_indent(self.column as i64) {
                    let mark = self.get_mark();
                    self.push(TokenKind::BlockMappingStart, mark, mark);
                }
            }
            self.allow_simple_key = self.flow_level == 0;
            self.remove_possible_simple_key()?;
        }
        let start = self.get_mark();
        self.forward();
        let end = self.get_mark();
        self.push(TokenKind::Value, start, end);
        Ok(())
    }

    pub(super) fn check_block_entry(&self) -> bool {
        is_in(self.peek_at(1), NUL_WS_BREAK)
    }

    pub(super) fn check_key(&self) -> bool {
        if self.flow_level > 0 {
            true
        } else {
            is_in(self.peek_at(1), NUL_WS_BREAK)
        }
    }

    pub(super) fn check_value(&self) -> bool {
        if self.flow_level > 0 {
            true
        } else {
            is_in(self.peek_at(1), NUL_WS_BREAK)
        }
    }
}
