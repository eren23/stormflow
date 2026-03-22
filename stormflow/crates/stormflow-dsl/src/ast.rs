//! AST node definitions for the StormFlow SQL dialect.

use crate::token::Span;

// ---------------------------------------------------------------------------
// Statements
// ---------------------------------------------------------------------------

/// Top-level statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    CreateStream(CreateStreamStmt),
    CreateView(CreateViewStmt),
    CreateFunction(CreateFunctionStmt),
    Select(SelectStmt),
}

impl Statement {
    pub fn span(&self) -> &Span {
        match self {
            Statement::CreateStream(s) => &s.span,
            Statement::CreateView(s) => &s.span,
            Statement::CreateFunction(s) => &s.span,
            Statement::Select(s) => &s.span,
        }
    }
}

/// `CREATE STREAM name (fields...) [WITH (properties...)]`
#[derive(Debug, Clone, PartialEq)]
pub struct CreateStreamStmt {
    pub name: String,
    pub fields: Vec<FieldDef>,
    pub with_properties: Vec<Property>,
    pub span: Span,
}

/// Field definition: `name type [NOT NULL]`
#[derive(Debug, Clone, PartialEq)]
pub struct FieldDef {
    pub name: String,
    pub data_type: DataTypeAst,
    pub not_null: bool,
    pub span: Span,
}

/// SQL data type as written in DDL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataTypeAst {
    Int,
    Float,
    String,
    Bool,
    Timestamp,
}

/// Key-value property in a WITH clause.
#[derive(Debug, Clone, PartialEq)]
pub struct Property {
    pub key: String,
    pub value: String,
    pub span: Span,
}

/// `CREATE [MATERIALIZED] VIEW name AS select`
#[derive(Debug, Clone, PartialEq)]
pub struct CreateViewStmt {
    pub name: String,
    pub materialized: bool,
    pub query: Box<SelectStmt>,
    pub span: Span,
}

/// `CREATE FUNCTION name(params) RETURNS type LANGUAGE 'lang' AS 'body'`
#[derive(Debug, Clone, PartialEq)]
pub struct CreateFunctionStmt {
    pub name: String,
    pub params: Vec<FieldDef>,
    pub return_type: DataTypeAst,
    pub language: String,
    pub body: String,
    pub span: Span,
}

// ---------------------------------------------------------------------------
// SELECT
// ---------------------------------------------------------------------------

/// `SELECT [DISTINCT] items FROM ... [WHERE ...] [GROUP BY ...] ...`
#[derive(Debug, Clone, PartialEq)]
pub struct SelectStmt {
    pub distinct: bool,
    pub items: Vec<SelectItem>,
    pub from: Option<FromClause>,
    pub joins: Vec<JoinClause>,
    pub where_clause: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub window: Option<WindowClause>,
    pub emit: Option<EmitClause>,
    pub span: Span,
}

/// An item in a SELECT list.
#[derive(Debug, Clone, PartialEq)]
pub enum SelectItem {
    Expr { expr: Expr, alias: Option<String> },
    Wildcard { span: Span },
}

/// FROM clause source.
#[derive(Debug, Clone, PartialEq)]
pub struct FromClause {
    pub source: String,
    pub alias: Option<String>,
    pub span: Span,
}

/// JOIN clause.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinClause {
    pub join_type: JoinType,
    pub source: String,
    pub alias: Option<String>,
    pub on: Expr,
    pub span: Span,
}

/// Type of join.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
}

// ---------------------------------------------------------------------------
// Window & Emit
// ---------------------------------------------------------------------------

/// Window specification.
#[derive(Debug, Clone, PartialEq)]
pub enum WindowClause {
    Tumble {
        column: String,
        duration: Duration,
        span: Span,
    },
    Hop {
        column: String,
        size: Duration,
        advance: Duration,
        span: Span,
    },
    Session {
        column: String,
        gap: Duration,
        span: Span,
    },
}

/// A duration literal value (e.g. `5s`, `30m`).
#[derive(Debug, Clone, PartialEq)]
pub struct Duration {
    pub value: u64,
    pub unit: char,
    pub span: Span,
}

/// EMIT clause.
#[derive(Debug, Clone, PartialEq)]
pub enum EmitClause {
    Changes { span: Span },
    Final { span: Span },
    Early { interval: Duration, span: Span },
    Late { interval: Duration, span: Span },
}

// ---------------------------------------------------------------------------
// Expressions
// ---------------------------------------------------------------------------

/// Expression.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// Column reference, optionally qualified: `table.column`
    Column {
        name: String,
        table: Option<String>,
        span: Span,
    },
    /// Literal value.
    Literal {
        value: LiteralValue,
        span: Span,
    },
    /// Binary operation: `left op right`
    BinaryOp {
        left: Box<Expr>,
        op: BinaryOperator,
        right: Box<Expr>,
        span: Span,
    },
    /// Unary operation: `op operand`
    UnaryOp {
        op: UnaryOperator,
        operand: Box<Expr>,
        span: Span,
    },
    /// Function call: `name([DISTINCT] args...)`
    FunctionCall {
        name: String,
        args: Vec<Expr>,
        distinct: bool,
        span: Span,
    },
    /// `CAST(expr AS type)`
    Cast {
        expr: Box<Expr>,
        data_type: DataTypeAst,
        span: Span,
    },
    /// `CASE [operand] WHEN ... THEN ... [ELSE ...] END`
    Case {
        operand: Option<Box<Expr>>,
        when_clauses: Vec<(Expr, Expr)>,
        else_clause: Option<Box<Expr>>,
        span: Span,
    },
    /// `expr IS [NOT] NULL`
    IsNull {
        expr: Box<Expr>,
        negated: bool,
        span: Span,
    },
    /// `expr [NOT] BETWEEN low AND high`
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
        span: Span,
    },
    /// `expr [NOT] LIKE pattern`
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        negated: bool,
        span: Span,
    },
    /// `expr [NOT] IN (list...)`
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
        span: Span,
    },
    /// Parenthesized expression.
    Nested {
        expr: Box<Expr>,
        span: Span,
    },
    /// `*` wildcard (e.g. in `COUNT(*)`)
    Star {
        span: Span,
    },
}

impl Expr {
    pub fn span(&self) -> &Span {
        match self {
            Expr::Column { span, .. }
            | Expr::Literal { span, .. }
            | Expr::BinaryOp { span, .. }
            | Expr::UnaryOp { span, .. }
            | Expr::FunctionCall { span, .. }
            | Expr::Cast { span, .. }
            | Expr::Case { span, .. }
            | Expr::IsNull { span, .. }
            | Expr::Between { span, .. }
            | Expr::Like { span, .. }
            | Expr::InList { span, .. }
            | Expr::Nested { span, .. }
            | Expr::Star { span } => span,
        }
    }
}

/// Binary operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BinaryOperator {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Neq,
    Lt,
    Gt,
    LtEq,
    GtEq,
    And,
    Or,
    Concat,
}

/// Unary operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnaryOperator {
    Not,
    Minus,
}

/// Literal value.
#[derive(Debug, Clone, PartialEq)]
pub enum LiteralValue {
    Int(i64),
    Float(f64),
    String(String),
    Bool(bool),
    Null,
    Duration(String),
}
