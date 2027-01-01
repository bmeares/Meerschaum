//! PyYAML exception classes, messages and reader character checks.

/// Which PyYAML exception class an error belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// `yaml.reader.ReaderError`.
    Reader,
    /// `yaml.scanner.ScannerError`.
    Scanner,
    /// `yaml.parser.ParserError`.
    Parser,
    /// `yaml.composer.ComposerError`.
    Composer,
    /// `yaml.constructor.ConstructorError`.
    Constructor,
    /// `yaml.representer.RepresenterError`.
    Representer,
    /// `yaml.emitter.EmitterError`.
    Emitter,
    /// A Python `ValueError` raised from a constructor (`int()`, `datetime`, ...).
    Value,
    /// A Python `KeyError`.
    Key,
    /// A Python `IndexError`.
    Index,
    /// A Python `RecursionError`.
    Recursion,
    /// A Python `AttributeError`.
    Attribute,
}

/// A YAML error: the exception class and its `str()`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct PyYamlError {
    /// The PyYAML exception class.
    pub kind: ErrorKind,
    /// `str(exception)`.
    pub message: String,
}

pub(crate) type ScanResult<T> = Result<T, PyYamlError>;

/// `yaml.reader.Reader.check_printable`: the first character PyYAML refuses.
pub fn check_printable(text: &str) -> Option<(usize, u32)> {
    for (position, c) in text.chars().enumerate() {
        let ok = matches!(c, '\x09' | '\x0A' | '\x0D' | '\x20'..='\x7E' | '\u{85}')
            || ('\u{a0}'..='\u{d7ff}').contains(&c)
            || ('\u{e000}'..='\u{fffd}').contains(&c)
            || ('\u{10000}'..='\u{10ffff}').contains(&c);
        if !ok {
            return Some((position, c as u32));
        }
    }
    None
}
