/// Token kinds produced by the StormFlow SQL lexer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TokenKind {
    // ── Literals ──
    IntLit,
    FloatLit,
    StringLit,
    DurationLit,

    // ── Identifier ──
    Ident,

    // ── Keywords ──
    Select,
    From,
    Where,
    Group,
    By,
    Having,
    As,
    Create,
    Stream,
    View,
    Materialized,
    Function,
    Window,
    Tumble,
    Hop,
    Session,
    Emit,
    Changes,
    Final,
    Early,
    Late,
    Into,
    With,
    Inner,
    Left,
    Right,
    Full,
    Outer,
    Join,
    On,
    And,
    Or,
    Not,
    In,
    Between,
    Like,
    Is,
    Null,
    True,
    False,
    Case,
    When,
    Then,
    Else,
    End,
    Cast,
    Distinct,
    Interval,
    Returns,
    Language,
    // Type keywords
    Int,
    Float,
    StringType,
    Bool,
    Timestamp,

    // ── Operators ──
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    Eq,
    Neq,
    Lt,
    Gt,
    LtEq,
    GtEq,
    Concat,

    // ── Delimiters ──
    LParen,
    RParen,
    Comma,
    Semicolon,
    Dot,

    // ── Special ──
    Eof,
    Error,
}

/// Source location span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub start: usize,
    pub end: usize,
    pub line: usize,
    pub col: usize,
}

/// A lexed token with its kind, text, and location.
#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    pub kind: TokenKind,
    pub lexeme: String,
    pub span: Span,
}
