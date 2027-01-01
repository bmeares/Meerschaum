//! Marked tokens, directive payloads and the names used in parser errors.

use super::source::Mark;

/// The token kinds (`yaml.tokens`).
#[derive(Debug, Clone, PartialEq)]
pub enum TokenKind {
    /// `STREAM-START`.
    StreamStart,
    /// `STREAM-END`.
    StreamEnd,
    /// `DIRECTIVE(name, value)`.
    Directive(String, DirectiveValue),
    /// `DOCUMENT-START`.
    DocumentStart,
    /// `DOCUMENT-END`.
    DocumentEnd,
    /// `BLOCK-SEQUENCE-START`.
    BlockSequenceStart,
    /// `BLOCK-MAPPING-START`.
    BlockMappingStart,
    /// `BLOCK-END`.
    BlockEnd,
    /// `[`.
    FlowSequenceStart,
    /// `{`.
    FlowMappingStart,
    /// `]`.
    FlowSequenceEnd,
    /// `}`.
    FlowMappingEnd,
    /// `-`.
    BlockEntry,
    /// `,`.
    FlowEntry,
    /// `?` (explicit or implied by a simple key).
    Key,
    /// `:`.
    Value,
    /// `*alias`.
    Alias(String),
    /// `&anchor`.
    Anchor(String),
    /// `!handle!suffix`: `(handle, suffix)`.
    Tag(Option<String>, String),
    /// A scalar: value, plain flag and style (`'`, `"`, `|`, `>`).
    Scalar(String, bool, Option<char>),
}

/// The payload of a directive token.
#[derive(Debug, Clone, PartialEq)]
pub enum DirectiveValue {
    /// `%YAML major.minor`.
    Yaml(i64, i64),
    /// `%TAG handle prefix`.
    Tag(String, String),
    /// Any other directive.
    None,
}

impl TokenKind {
    /// The token's `id` as used in PyYAML's error messages.
    pub fn id(&self) -> &'static str {
        match self {
            TokenKind::StreamStart => "<stream start>",
            TokenKind::StreamEnd => "<stream end>",
            TokenKind::Directive(..) => "<directive>",
            TokenKind::DocumentStart => "<document start>",
            TokenKind::DocumentEnd => "<document end>",
            TokenKind::BlockSequenceStart => "<block sequence start>",
            TokenKind::BlockMappingStart => "<block mapping start>",
            TokenKind::BlockEnd => "<block end>",
            TokenKind::FlowSequenceStart => "[",
            TokenKind::FlowMappingStart => "{",
            TokenKind::FlowSequenceEnd => "]",
            TokenKind::FlowMappingEnd => "}",
            TokenKind::BlockEntry => "-",
            TokenKind::FlowEntry => ",",
            TokenKind::Key => "?",
            TokenKind::Value => ":",
            TokenKind::Alias(_) => "<alias>",
            TokenKind::Anchor(_) => "<anchor>",
            TokenKind::Tag(..) => "<tag>",
            TokenKind::Scalar(..) => "<scalar>",
        }
    }
}

/// A token with its marks.
#[derive(Debug, Clone)]
pub struct Token {
    /// What the token is.
    pub kind: TokenKind,
    /// Where it starts.
    pub start: Mark,
    /// Where it ends.
    pub end: Mark,
}
