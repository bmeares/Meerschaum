//! Directives, tags, URI escapes, aliases and anchors.

use super::{
    DirectiveValue, Mark, NUL_BREAK, NUL_SP_BREAK, NUL_WS_BREAK, ScanResult, Scanner, Token,
    TokenKind, is_in, repr_char,
};

fn is_alnum_dash(ch: char) -> bool {
    ch.is_ascii_digit()
        || ch.is_ascii_uppercase()
        || ch.is_ascii_lowercase()
        || ch == '-'
        || ch == '_'
}

impl Scanner {
    pub(super) fn fetch_directive(&mut self) -> ScanResult<()> {
        self.unwind_indent(-1);
        self.remove_possible_simple_key()?;
        self.allow_simple_key = false;
        let token = self.scan_directive()?;
        self.tokens.push_back(token);
        Ok(())
    }

    pub(super) fn fetch_alias_or_anchor(&mut self, alias: bool) -> ScanResult<()> {
        self.save_possible_simple_key()?;
        self.allow_simple_key = false;
        let token = self.scan_anchor(alias)?;
        self.tokens.push_back(token);
        Ok(())
    }

    pub(super) fn fetch_tag(&mut self) -> ScanResult<()> {
        self.save_possible_simple_key()?;
        self.allow_simple_key = false;
        let token = self.scan_tag()?;
        self.tokens.push_back(token);
        Ok(())
    }

    pub(super) fn check_directive(&self) -> bool {
        self.column == 0
    }

    fn scan_directive(&mut self) -> ScanResult<Token> {
        let start_mark = self.get_mark();
        self.forward();
        let name = self.scan_directive_name(start_mark)?;
        let (value, end_mark);
        if name == "YAML" {
            value = self.scan_yaml_directive_value(start_mark)?;
            end_mark = self.get_mark();
        } else if name == "TAG" {
            value = self.scan_tag_directive_value(start_mark)?;
            end_mark = self.get_mark();
        } else {
            value = DirectiveValue::None;
            end_mark = self.get_mark();
            while !is_in(self.peek(), NUL_BREAK) {
                self.forward();
            }
        }
        self.scan_directive_ignored_line(start_mark)?;
        Ok(Token {
            kind: TokenKind::Directive(name, value),
            start: start_mark,
            end: end_mark,
        })
    }

    fn scan_directive_name(&mut self, start_mark: Mark) -> ScanResult<String> {
        let mut length = 0;
        let mut ch = self.peek_at(length);
        while is_alnum_dash(ch) {
            length += 1;
            ch = self.peek_at(length);
        }
        if length == 0 {
            return Err(self.err(
                Some("while scanning a directive"),
                Some(start_mark),
                &format!(
                    "expected alphabetic or numeric character, but found {}",
                    repr_char(ch)
                ),
                self.get_mark(),
            ));
        }
        let value = self.prefix(length);
        self.forward_n(length);
        let ch = self.peek();
        if !is_in(ch, NUL_SP_BREAK) {
            return Err(self.err(
                Some("while scanning a directive"),
                Some(start_mark),
                &format!(
                    "expected alphabetic or numeric character, but found {}",
                    repr_char(ch)
                ),
                self.get_mark(),
            ));
        }
        Ok(value)
    }

    fn scan_yaml_directive_value(&mut self, start_mark: Mark) -> ScanResult<DirectiveValue> {
        while self.peek() == ' ' {
            self.forward();
        }
        let major = self.scan_yaml_directive_number(start_mark)?;
        if self.peek() != '.' {
            return Err(self.err(
                Some("while scanning a directive"),
                Some(start_mark),
                &format!(
                    "expected a digit or '.', but found {}",
                    repr_char(self.peek())
                ),
                self.get_mark(),
            ));
        }
        self.forward();
        let minor = self.scan_yaml_directive_number(start_mark)?;
        if !is_in(self.peek(), NUL_SP_BREAK) {
            return Err(self.err(
                Some("while scanning a directive"),
                Some(start_mark),
                &format!(
                    "expected a digit or ' ', but found {}",
                    repr_char(self.peek())
                ),
                self.get_mark(),
            ));
        }
        Ok(DirectiveValue::Yaml(major, minor))
    }

    fn scan_yaml_directive_number(&mut self, start_mark: Mark) -> ScanResult<i64> {
        let ch = self.peek();
        if !ch.is_ascii_digit() {
            return Err(self.err(
                Some("while scanning a directive"),
                Some(start_mark),
                &format!("expected a digit, but found {}", repr_char(ch)),
                self.get_mark(),
            ));
        }
        let mut length = 0;
        while self.peek_at(length).is_ascii_digit() {
            length += 1;
        }
        let value = self.prefix(length).parse::<i64>().unwrap_or(i64::MAX);
        self.forward_n(length);
        Ok(value)
    }

    fn scan_tag_directive_value(&mut self, start_mark: Mark) -> ScanResult<DirectiveValue> {
        while self.peek() == ' ' {
            self.forward();
        }
        let handle = self.scan_tag_handle("directive", start_mark)?;
        let ch = self.peek();
        if ch != ' ' {
            return Err(self.err(
                Some("while scanning a directive"),
                Some(start_mark),
                &format!("expected ' ', but found {}", repr_char(ch)),
                self.get_mark(),
            ));
        }
        while self.peek() == ' ' {
            self.forward();
        }
        let prefix = self.scan_tag_uri("directive", start_mark)?;
        let ch = self.peek();
        if !is_in(ch, NUL_SP_BREAK) {
            return Err(self.err(
                Some("while scanning a directive"),
                Some(start_mark),
                &format!("expected ' ', but found {}", repr_char(ch)),
                self.get_mark(),
            ));
        }
        Ok(DirectiveValue::Tag(handle, prefix))
    }

    fn scan_directive_ignored_line(&mut self, start_mark: Mark) -> ScanResult<()> {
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
                Some("while scanning a directive"),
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

    fn scan_anchor(&mut self, alias: bool) -> ScanResult<Token> {
        let start_mark = self.get_mark();
        let name = if alias { "alias" } else { "anchor" };
        self.forward();
        let mut length = 0;
        let mut ch = self.peek_at(length);
        while is_alnum_dash(ch) {
            length += 1;
            ch = self.peek_at(length);
        }
        if length == 0 {
            return Err(self.err(
                Some(&format!("while scanning an {name}")),
                Some(start_mark),
                &format!(
                    "expected alphabetic or numeric character, but found {}",
                    repr_char(ch)
                ),
                self.get_mark(),
            ));
        }
        let value = self.prefix(length);
        self.forward_n(length);
        let ch = self.peek();
        if !is_in(ch, "\0 \t\r\n\u{85}\u{2028}\u{2029}?:,]}%@`") {
            return Err(self.err(
                Some(&format!("while scanning an {name}")),
                Some(start_mark),
                &format!(
                    "expected alphabetic or numeric character, but found {}",
                    repr_char(ch)
                ),
                self.get_mark(),
            ));
        }
        let end_mark = self.get_mark();
        Ok(Token {
            kind: if alias {
                TokenKind::Alias(value)
            } else {
                TokenKind::Anchor(value)
            },
            start: start_mark,
            end: end_mark,
        })
    }

    fn scan_tag(&mut self) -> ScanResult<Token> {
        let start_mark = self.get_mark();
        let mut ch = self.peek_at(1);
        let handle: Option<String>;
        let suffix: String;
        if ch == '<' {
            handle = None;
            self.forward_n(2);
            suffix = self.scan_tag_uri("tag", start_mark)?;
            if self.peek() != '>' {
                return Err(self.err(
                    Some("while parsing a tag"),
                    Some(start_mark),
                    &format!("expected '>', but found {}", repr_char(self.peek())),
                    self.get_mark(),
                ));
            }
            self.forward();
        } else if is_in(ch, NUL_WS_BREAK) {
            handle = None;
            suffix = "!".to_string();
            self.forward();
        } else {
            let mut length = 1;
            let mut use_handle = false;
            while !is_in(ch, NUL_SP_BREAK) {
                if ch == '!' {
                    use_handle = true;
                    break;
                }
                length += 1;
                ch = self.peek_at(length);
            }
            if use_handle {
                handle = Some(self.scan_tag_handle("tag", start_mark)?);
            } else {
                handle = Some("!".to_string());
                self.forward();
            }
            suffix = self.scan_tag_uri("tag", start_mark)?;
        }
        let ch = self.peek();
        if !is_in(ch, NUL_SP_BREAK) {
            return Err(self.err(
                Some("while scanning a tag"),
                Some(start_mark),
                &format!("expected ' ', but found {}", repr_char(ch)),
                self.get_mark(),
            ));
        }
        let end_mark = self.get_mark();
        Ok(Token {
            kind: TokenKind::Tag(handle, suffix),
            start: start_mark,
            end: end_mark,
        })
    }

    fn scan_tag_handle(&mut self, name: &str, start_mark: Mark) -> ScanResult<String> {
        let ch = self.peek();
        if ch != '!' {
            return Err(self.err(
                Some(&format!("while scanning a {name}")),
                Some(start_mark),
                &format!("expected '!', but found {}", repr_char(ch)),
                self.get_mark(),
            ));
        }
        let mut length = 1;
        let mut ch = self.peek_at(length);
        if ch != ' ' {
            while is_alnum_dash(ch) {
                length += 1;
                ch = self.peek_at(length);
            }
            if ch != '!' {
                self.forward_n(length);
                return Err(self.err(
                    Some(&format!("while scanning a {name}")),
                    Some(start_mark),
                    &format!("expected '!', but found {}", repr_char(ch)),
                    self.get_mark(),
                ));
            }
            length += 1;
        }
        let value = self.prefix(length);
        self.forward_n(length);
        Ok(value)
    }

    fn scan_tag_uri(&mut self, name: &str, start_mark: Mark) -> ScanResult<String> {
        let mut chunks: Vec<String> = Vec::new();
        let mut length = 0;
        let mut ch = self.peek_at(length);
        while ch.is_ascii_alphanumeric() || is_in(ch, "-;/?:@&=+$,_.!~*'()[]%") {
            if ch == '%' {
                chunks.push(self.prefix(length));
                self.forward_n(length);
                length = 0;
                chunks.push(self.scan_uri_escapes(name, start_mark)?);
            } else {
                length += 1;
            }
            ch = self.peek_at(length);
        }
        if length > 0 {
            chunks.push(self.prefix(length));
            self.forward_n(length);
        }
        if chunks.is_empty() {
            return Err(self.err(
                Some(&format!("while parsing a {name}")),
                Some(start_mark),
                &format!("expected URI, but found {}", repr_char(ch)),
                self.get_mark(),
            ));
        }
        Ok(chunks.concat())
    }

    fn scan_uri_escapes(&mut self, name: &str, start_mark: Mark) -> ScanResult<String> {
        let mut codes: Vec<u8> = Vec::new();
        let mark = self.get_mark();
        while self.peek() == '%' {
            self.forward();
            for k in 0..2 {
                if !self.peek_at(k).is_ascii_hexdigit() {
                    return Err(self.err(
                        Some(&format!("while scanning a {name}")),
                        Some(start_mark),
                        &format!(
                            "expected URI escape sequence of 2 hexadecimal numbers, but found {}",
                            repr_char(self.peek_at(k))
                        ),
                        self.get_mark(),
                    ));
                }
            }
            codes.push(u8::from_str_radix(&self.prefix(2), 16).unwrap_or(0));
            self.forward_n(2);
        }
        match String::from_utf8(codes) {
            Ok(s) => Ok(s),
            Err(e) => Err(self.err(
                Some(&format!("while scanning a {name}")),
                Some(start_mark),
                &format!("'utf-8' codec can't decode bytes: {}", e.utf8_error()),
                mark,
            )),
        }
    }
}
