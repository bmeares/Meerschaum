//! Parse Python literals, call arguments and parameter dictionaries.

use super::{Map, Value, json_key, parse_py_float, parse_py_int, valid_digit_run};

/// Python's `ast.literal_eval` for the literal forms Meerschaum uses.
///
/// Supported: strings (all quote styles, `r`/`u` prefixes, escapes, implicit concatenation),
/// integers (decimal, hex, octal, binary, underscores), floats, `None`/`True`/`False`, unary
/// `+`/`-` on numbers, and `[...]`, `(...)`, `{...}` containers (tuples and sets become lists).
/// Bytes, complex numbers and integers beyond 64 bits are rejected.
pub fn literal_eval(src: &str) -> Result<Value, String> {
    let src = src.trim_start_matches([' ', '\t']);
    let mut p = LitParser::new(src);
    p.skip_ws();
    let v = p.parse_expr(false)?;
    p.skip_ws();
    if p.pos < p.chars.len() {
        return Err(format!("malformed node or string: {src:?}"));
    }
    Ok(v)
}

/// Like [`literal_eval`] but only accepts a single constant (an `ast.Constant` node): strings,
/// numbers without a sign, `None`, `True`, `False`. Used for `{{ Pipe() }}` subscripts.
pub fn literal_eval_constant(src: &str) -> Result<Value, String> {
    let mut p = LitParser::new(src);
    p.skip_ws();
    let v = p.parse_atom(true)?;
    p.skip_ws();
    if p.pos < p.chars.len() {
        return Err(format!("unsupported expression: {src:?}"));
    }
    Ok(v)
}

struct LitParser {
    chars: Vec<char>,
    pos: usize,
}

impl LitParser {
    fn new(s: &str) -> Self {
        LitParser {
            chars: s.chars().collect(),
            pos: 0,
        }
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn peek_at(&self, offset: usize) -> Option<char> {
        self.chars.get(self.pos + offset).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(c) = self.peek() {
            if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\x0c' {
                self.pos += 1;
            } else if c == '\\' && self.peek_at(1) == Some('\n') {
                self.pos += 2;
            } else if c == '#' {
                // A comment, to the end of its line (Python's tokenizer drops it).
                while self.peek().is_some_and(|c| c != '\n') {
                    self.pos += 1;
                }
            } else {
                break;
            }
        }
    }

    fn parse_expr(&mut self, constant_only: bool) -> Result<Value, String> {
        self.skip_ws();
        match self.peek() {
            Some('-') | Some('+') if !constant_only => {
                let neg = self.peek() == Some('-');
                self.pos += 1;
                self.skip_ws();
                let v = self.parse_expr(false)?;
                match v {
                    Value::Int(i) => Ok(Value::Int(if neg { -i } else { i })),
                    Value::Bool(b) => {
                        let i = i64::from(b);
                        Ok(Value::Int(if neg { -i } else { i }))
                    }
                    Value::Float(f) => Ok(Value::Float(if neg { -f } else { f })),
                    _ => Err("malformed node or string".to_string()),
                }
            }
            _ => self.parse_atom(constant_only),
        }
    }

    fn parse_atom(&mut self, constant_only: bool) -> Result<Value, String> {
        self.skip_ws();
        let c = self.peek().ok_or("unexpected EOF")?;
        if c == '[' && !constant_only {
            self.pos += 1;
            let items = self.parse_items(']')?;
            return Ok(Value::List(items.0));
        }
        if c == '(' && !constant_only {
            self.pos += 1;
            let (items, trailing_comma) = self.parse_items(')')?;
            if items.len() == 1 && !trailing_comma {
                return Ok(items.into_iter().next().unwrap_or(Value::Null));
            }
            return Ok(Value::List(items));
        }
        if c == '{' && !constant_only {
            self.pos += 1;
            return self.parse_brace();
        }
        if c.is_ascii_digit() || (c == '.' && self.peek_at(1).is_some_and(|d| d.is_ascii_digit())) {
            return self.parse_number();
        }
        if c == '\'' || c == '"' {
            return self.parse_strings();
        }
        if c.is_alphabetic() || c == '_' {
            // Either a string prefix or a name.
            let start = self.pos;
            while self
                .peek()
                .is_some_and(|ch| ch.is_alphanumeric() || ch == '_')
            {
                self.pos += 1;
            }
            let word: String = self.chars[start..self.pos].iter().collect();
            if matches!(self.peek(), Some('\'') | Some('"')) && word.len() <= 2 {
                let lower = word.to_ascii_lowercase();
                if lower.contains('b') {
                    return Err("bytes literals are not supported".to_string());
                }
                if lower.contains('f') {
                    return Err("malformed node or string: f-string".to_string());
                }
                if matches!(lower.as_str(), "r" | "u") {
                    self.pos = start;
                    return self.parse_strings();
                }
            }
            return match word.as_str() {
                "None" => Ok(Value::Null),
                "True" => Ok(Value::Bool(true)),
                "False" => Ok(Value::Bool(false)),
                _ => Err(format!("malformed node or string: name {word:?}")),
            };
        }
        Err(format!("malformed node or string at {c:?}"))
    }

    fn parse_items(&mut self, close: char) -> Result<(Vec<Value>, bool), String> {
        let mut items = Vec::new();
        let mut trailing_comma = false;
        loop {
            self.skip_ws();
            if self.peek() == Some(close) {
                self.pos += 1;
                return Ok((items, trailing_comma));
            }
            items.push(self.parse_expr(false)?);
            self.skip_ws();
            match self.peek() {
                Some(',') => {
                    self.pos += 1;
                    trailing_comma = true;
                }
                Some(ch) if ch == close => {
                    self.pos += 1;
                    trailing_comma = false;
                    return Ok((items, trailing_comma));
                }
                _ => return Err("invalid syntax".to_string()),
            }
        }
    }

    fn parse_brace(&mut self) -> Result<Value, String> {
        let mut map = Map::new();
        let mut set_items: Vec<Value> = Vec::new();
        let mut is_set: Option<bool> = None;
        loop {
            self.skip_ws();
            if self.peek() == Some('}') {
                self.pos += 1;
                break;
            }
            let key = self.parse_expr(false)?;
            self.skip_ws();
            if self.peek() == Some(':') {
                if is_set == Some(true) {
                    return Err("invalid syntax".to_string());
                }
                is_set = Some(false);
                self.pos += 1;
                let val = self.parse_expr(false)?;
                map.insert(dict_key(&key)?, val);
            } else {
                if is_set == Some(false) {
                    return Err("invalid syntax".to_string());
                }
                is_set = Some(true);
                set_items.push(key);
            }
            self.skip_ws();
            match self.peek() {
                Some(',') => self.pos += 1,
                Some('}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err("invalid syntax".to_string()),
            }
        }
        if is_set == Some(true) {
            // Python sets are unordered; dedupe in first-seen order.
            let mut out: Vec<Value> = Vec::new();
            for item in set_items {
                if !out.contains(&item) {
                    out.push(item);
                }
            }
            return Ok(Value::List(out));
        }
        Ok(Value::Map(map))
    }

    fn parse_number(&mut self) -> Result<Value, String> {
        let start = self.pos;
        let c0 = self.peek().unwrap_or('0');
        let c1 = self.peek_at(1).map(|c| c.to_ascii_lowercase());
        if c0 == '0' && matches!(c1, Some('x') | Some('o') | Some('b')) {
            let radix = match c1 {
                Some('x') => 16,
                Some('o') => 8,
                _ => 2,
            };
            self.pos += 2;
            let body_start = self.pos;
            while self
                .peek()
                .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                self.pos += 1;
            }
            let body: String = self.chars[body_start..self.pos].iter().collect();
            let body = body.strip_prefix('_').unwrap_or(&body);
            if !valid_digit_run(body, |c| c.is_digit(radix)) {
                return Err("invalid syntax".to_string());
            }
            let digits: String = body.chars().filter(|c| *c != '_').collect();
            return i64::from_str_radix(&digits, radix)
                .map(Value::Int)
                .map_err(|_| "integer out of range".to_string());
        }
        let mut is_float = false;
        while let Some(c) = self.peek() {
            if c.is_ascii_digit() || c == '_' {
                self.pos += 1;
            } else if c == '.' {
                is_float = true;
                self.pos += 1;
            } else if c == 'e' || c == 'E' {
                is_float = true;
                self.pos += 1;
                if matches!(self.peek(), Some('+') | Some('-')) {
                    self.pos += 1;
                }
            } else {
                break;
            }
        }
        if matches!(self.peek(), Some('j') | Some('J')) {
            return Err("complex numbers are not supported".to_string());
        }
        let text: String = self.chars[start..self.pos].iter().collect();
        if is_float {
            return parse_py_float(&text)
                .map(Value::Float)
                .ok_or_else(|| "invalid syntax".to_string());
        }
        if text.len() > 1 && text.starts_with('0') && text.chars().any(|c| c != '0' && c != '_') {
            return Err("leading zeros in decimal integer literals are not permitted".to_string());
        }
        parse_py_int(&text)
            .map(Value::Int)
            .ok_or_else(|| "invalid syntax or integer out of range".to_string())
    }

    /// Parse one or more adjacent string literals (implicit concatenation).
    fn parse_strings(&mut self) -> Result<Value, String> {
        let mut out = String::new();
        loop {
            self.skip_ws();
            let start = self.pos;
            let mut raw = false;
            while let Some(c) = self.peek() {
                match c.to_ascii_lowercase() {
                    'r' => raw = true,
                    'u' => {}
                    'b' => return Err("bytes literals are not supported".to_string()),
                    'f' => return Err("malformed node or string: f-string".to_string()),
                    _ => break,
                }
                self.pos += 1;
            }
            match self.peek() {
                Some('\'') | Some('"') => {}
                _ => {
                    self.pos = start;
                    break;
                }
            }
            out.push_str(&self.parse_one_string(raw)?);
            let save = self.pos;
            self.skip_ws();
            let next = self.peek();
            let next_is_str = matches!(next, Some('\'') | Some('"'))
                || (matches!(next, Some('r') | Some('R') | Some('u') | Some('U'))
                    && matches!(self.peek_at(1), Some('\'') | Some('"')));
            if !next_is_str {
                self.pos = save;
                break;
            }
        }
        Ok(Value::Str(out))
    }

    fn parse_one_string(&mut self, raw: bool) -> Result<String, String> {
        let q = self.peek().ok_or("unexpected EOF")?;
        let triple = self.peek_at(1) == Some(q) && self.peek_at(2) == Some(q);
        self.pos += if triple { 3 } else { 1 };
        let mut out = String::new();
        loop {
            let c = self.peek().ok_or("unterminated string literal")?;
            if c == q {
                if !triple {
                    self.pos += 1;
                    return Ok(out);
                }
                if self.peek_at(1) == Some(q) && self.peek_at(2) == Some(q) {
                    self.pos += 3;
                    return Ok(out);
                }
                out.push(c);
                self.pos += 1;
                continue;
            }
            if c == '\n' && !triple {
                return Err("unterminated string literal".to_string());
            }
            if c == '\\' {
                let n = self.peek_at(1).ok_or("unterminated string literal")?;
                if raw {
                    out.push('\\');
                    out.push(n);
                    self.pos += 2;
                    continue;
                }
                self.pos += 2;
                match n {
                    '\n' => {}
                    '\\' => out.push('\\'),
                    '\'' => out.push('\''),
                    '"' => out.push('"'),
                    'a' => out.push('\u{7}'),
                    'b' => out.push('\u{8}'),
                    'f' => out.push('\u{c}'),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    'v' => out.push('\u{b}'),
                    '0'..='7' => {
                        let mut code = n.to_digit(8).unwrap_or(0);
                        for _ in 0..2 {
                            match self.peek().and_then(|d| d.to_digit(8)) {
                                Some(d) => {
                                    code = code * 8 + d;
                                    self.pos += 1;
                                }
                                None => break,
                            }
                        }
                        out.push(char::from_u32(code).ok_or("invalid escape")?);
                    }
                    'x' | 'u' | 'U' => {
                        let len = match n {
                            'x' => 2,
                            'u' => 4,
                            _ => 8,
                        };
                        let hex: String = (0..len).filter_map(|i| self.peek_at(i)).collect();
                        if hex.len() != len || !hex.chars().all(|h| h.is_ascii_hexdigit()) {
                            return Err(format!("truncated \\{n} escape"));
                        }
                        self.pos += len;
                        let code = u32::from_str_radix(&hex, 16).map_err(|e| e.to_string())?;
                        out.push(char::from_u32(code).ok_or("illegal Unicode character")?);
                    }
                    'N' => return Err("\\N{...} escapes are not supported".to_string()),
                    other => {
                        // Unknown escapes keep the backslash (Python emits a SyntaxWarning).
                        out.push('\\');
                        out.push(other);
                    }
                }
                continue;
            }
            out.push(c);
            self.pos += 1;
        }
    }
}

/// Convert a literal dict key to a string key (Python allows any hashable key).
fn dict_key(key: &Value) -> Result<String, String> {
    match key {
        Value::Str(s) => Ok(s.clone()),
        Value::List(_) | Value::Map(_) => Err("unhashable type".to_string()),
        other => Ok(json_key(other)),
    }
}

/// Port of `meerschaum.utils.misc.parse_arguments_str`: parse the inside of a call
/// (`"'a', 'b', instance='sql:main'"`) into positional and keyword arguments.
///
/// PARITY: the Python function splits on every `,` and on the first `=` of each part, so string
/// arguments containing `,` or `=` are split apart (`utils/misc.py:1476`).
///
/// PARITY 531-CONFIG-REFERENCES: v4 also accepts references and templates written with escapes or
/// in pieces (`'\x4dRSM{...}'`, `'Pi' 'pe(...)'`), which no check of the text can see.
pub fn parse_arguments_str(args_str: &str) -> Result<(Vec<Value>, Map), String> {
    let mut args = Vec::new();
    let mut kwargs = Map::new();
    for part in args_str.split(',') {
        let (key, text) = match part.split_once('=') {
            Some((key, text)) => (Some(key.trim()), text),
            None => (None, part.trim()),
        };
        let value = literal_eval(text)?;
        if let Some(opening) = hidden_opening(&value, text) {
            return Err(format!("`{opening}` may not be written with escapes"));
        }
        match key {
            Some(key) => {
                kwargs.insert(key.to_string(), value);
            }
            None => args.push(value),
        }
    }
    Ok((args, kwargs))
}

/// What opens a reference or a template in a string or key of `value` that `text`, its source,
/// does not spell out.
fn hidden_opening(value: &Value, text: &str) -> Option<&'static str> {
    let hidden = |s: &str| {
        let opening = ["MRSM{", "{{", "Pipe("].into_iter().find(|o| s.contains(o));
        opening.filter(|_| !text.contains(s))
    };
    match value {
        Value::Str(s) => hidden(s),
        Value::List(list) => list.iter().find_map(|value| hidden_opening(value, text)),
        Value::Map(map) => map
            .iter()
            .find_map(|(key, value)| hidden(key).or_else(|| hidden_opening(value, text))),
        _ => None,
    }
}

/// Port of `meerschaum.utils.misc.string_to_dict`: parse JSON or the simple `a:1,b:2` syntax.
pub fn string_to_dict(params_string: &str) -> Result<Map, String> {
    if params_string.is_empty() {
        return Ok(Map::new());
    }
    let chars: Vec<char> = params_string.chars().collect();
    // PARITY: "a weird edge case" for strings wrapped in one extra character (misc.py:185).
    if chars.len() > 4 && chars[1] == '{' && chars[chars.len() - 2] == '}' {
        let inner: String = chars[1..chars.len() - 1].iter().collect();
        return parse_json_map(&inner);
    }
    if params_string.starts_with('{') {
        return parse_json_map(params_string);
    }

    let mut items: Vec<String> = Vec::new();
    let (mut bracket_level, mut brace_level) = (0i32, 0i32);
    let mut current = String::new();
    let mut in_quotes = false;
    let mut quote_char = '\0';
    for (i, &c) in chars.iter().enumerate() {
        if in_quotes {
            if c == quote_char && (i == 0 || chars[i - 1] != '\\') {
                in_quotes = false;
            }
        } else if c == '"' || c == '\'' {
            in_quotes = true;
            quote_char = c;
        } else if c == '[' {
            bracket_level += 1;
        } else if c == ']' {
            bracket_level -= 1;
        } else if c == '{' {
            brace_level += 1;
        } else if c == '}' {
            brace_level -= 1;
        } else if c == ',' && bracket_level == 0 && brace_level == 0 {
            items.push(std::mem::take(&mut current));
            continue;
        }
        current.push(c);
    }
    if !current.is_empty() {
        items.push(current);
    }

    let mut out = Map::new();
    for param in items {
        let param = param.trim();
        if param.is_empty() {
            continue;
        }
        let Some((key, raw_val)) = param.split_once(':') else {
            continue;
        };
        let val = literal_eval(raw_val).unwrap_or_else(|_| Value::Str(raw_val.to_string()));
        out.insert(key.to_string(), val);
    }
    Ok(out)
}

fn parse_json_map(s: &str) -> Result<Map, String> {
    match Value::from_json_str(s).map_err(|e| e.to_string())? {
        Value::Map(m) => Ok(m),
        other => Err(format!("expected a JSON object, got {}", other.type_name())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn literals() {
        assert_eq!(literal_eval(" 'x'").unwrap(), Value::from("x"));
        assert_eq!(literal_eval("'a' \"b\"").unwrap(), Value::from("ab"));
        assert_eq!(literal_eval("-1").unwrap(), Value::Int(-1));
        assert_eq!(literal_eval("0x1_f").unwrap(), Value::Int(31));
        assert_eq!(literal_eval("1_000.5").unwrap(), Value::Float(1000.5));
        assert_eq!(literal_eval("None").unwrap(), Value::Null);
        assert_eq!(literal_eval("'1.0'  # bump").unwrap(), Value::from("1.0"));
        assert_eq!(literal_eval("'#' # x").unwrap(), Value::from("#"));
        assert_eq!(
            literal_eval("[1, # one\n 2]").unwrap(),
            Value::List(vec![Value::Int(1), Value::Int(2)])
        );
        assert!(literal_eval("").is_err());
        assert!(literal_eval("foo").is_err());
        assert_eq!(
            literal_eval("['a', (1,), {'k': None}]").unwrap(),
            Value::from_json_str(r#"["a", [1], {"k": null}]"#).unwrap()
        );
        assert!(literal_eval_constant("-1").is_err());
    }
}
