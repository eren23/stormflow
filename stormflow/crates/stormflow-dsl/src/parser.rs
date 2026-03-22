//! Recursive-descent parser with Pratt-style precedence climbing for
//! the StormFlow SQL dialect.

use crate::ast::*;
use crate::token::{Span, Token, TokenKind};

// ---------------------------------------------------------------------------
// ParseError
// ---------------------------------------------------------------------------

/// A parse error carrying the error message and source location.
#[derive(Debug, Clone, PartialEq)]
pub struct ParseError {
    pub message: String,
    pub line: usize,
    pub col: usize,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "parse error at {}:{}: {}", self.line, self.col, self.message)
    }
}

impl std::error::Error for ParseError {}

impl From<ParseError> for stormflow_core::StormFlowError {
    fn from(e: ParseError) -> Self {
        stormflow_core::StormFlowError::ParseError(e.to_string())
    }
}

// ---------------------------------------------------------------------------
// Parser
// ---------------------------------------------------------------------------

pub struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    pub fn new(tokens: Vec<Token>) -> Self {
        Self { tokens, pos: 0 }
    }

    /// Parse a complete program (zero or more statements separated by `;`).
    pub fn parse(&mut self) -> Result<Vec<Statement>, ParseError> {
        let mut stmts = Vec::new();
        while !self.at_end() {
            // Skip stray semicolons.
            while self.check(TokenKind::Semicolon) {
                self.advance();
            }
            if self.at_end() {
                break;
            }
            stmts.push(self.parse_statement()?);
            // Optional trailing semicolon.
            if self.check(TokenKind::Semicolon) {
                self.advance();
            }
        }
        Ok(stmts)
    }

    /// Parse a single expression (public for testing).
    pub fn parse_expression(&mut self) -> Result<Expr, ParseError> {
        self.parse_expr(0)
    }
}

// ---------------------------------------------------------------------------
// Token navigation
// ---------------------------------------------------------------------------

impl Parser {
    fn peek(&self) -> &Token {
        &self.tokens[self.pos]
    }

    fn peek_kind(&self) -> TokenKind {
        self.tokens[self.pos].kind
    }

    fn at_end(&self) -> bool {
        self.peek_kind() == TokenKind::Eof
    }

    fn check(&self, kind: TokenKind) -> bool {
        self.peek_kind() == kind
    }

    /// Consume and return the current token.
    fn advance(&mut self) -> Token {
        let tok = self.tokens[self.pos].clone();
        if tok.kind != TokenKind::Eof {
            self.pos += 1;
        }
        tok
    }

    /// Consume the current token if it matches `kind`, otherwise error.
    fn expect(&mut self, kind: TokenKind) -> Result<Token, ParseError> {
        if self.check(kind) {
            Ok(self.advance())
        } else {
            let tok = self.peek();
            let found = if tok.kind == TokenKind::Eof {
                "end of input".to_string()
            } else {
                format!("{:?} '{}'", tok.kind, tok.lexeme)
            };
            Err(ParseError {
                message: format!("expected {:?}, found {}", kind, found),
                line: tok.span.line,
                col: tok.span.col,
            })
        }
    }

    fn error(&self, message: String) -> ParseError {
        let tok = self.peek();
        ParseError {
            message,
            line: tok.span.line,
            col: tok.span.col,
        }
    }

    fn current_span(&self) -> Span {
        self.peek().span
    }

    /// Build a span from `start` to the end of the most recently consumed token.
    fn span_from(&self, start: Span) -> Span {
        let end = if self.pos > 0 {
            self.tokens[self.pos - 1].span.end
        } else {
            start.end
        };
        Span {
            start: start.start,
            end,
            line: start.line,
            col: start.col,
        }
    }
}

// ---------------------------------------------------------------------------
// Statement parsing
// ---------------------------------------------------------------------------

impl Parser {
    fn parse_statement(&mut self) -> Result<Statement, ParseError> {
        match self.peek_kind() {
            TokenKind::Create => self.parse_create(),
            TokenKind::Select => {
                let stmt = self.parse_select()?;
                Ok(Statement::Select(stmt))
            }
            _ => Err(self.error(format!(
                "expected CREATE or SELECT, found {:?}",
                self.peek_kind()
            ))),
        }
    }

    fn parse_create(&mut self) -> Result<Statement, ParseError> {
        let start = self.current_span();
        self.expect(TokenKind::Create)?;

        match self.peek_kind() {
            TokenKind::Stream => {
                self.advance();
                let stmt = self.parse_create_stream_body(start)?;
                Ok(Statement::CreateStream(stmt))
            }
            TokenKind::View => {
                self.advance();
                let stmt = self.parse_create_view_body(start, false)?;
                Ok(Statement::CreateView(stmt))
            }
            TokenKind::Materialized => {
                self.advance();
                self.expect(TokenKind::View)?;
                let stmt = self.parse_create_view_body(start, true)?;
                Ok(Statement::CreateView(stmt))
            }
            TokenKind::Function => {
                self.advance();
                let stmt = self.parse_create_function_body(start)?;
                Ok(Statement::CreateFunction(stmt))
            }
            _ => Err(self.error(format!(
                "expected STREAM, VIEW, MATERIALIZED, or FUNCTION after CREATE, found {:?}",
                self.peek_kind()
            ))),
        }
    }

    // -- CREATE STREAM -----------------------------------------------------

    fn parse_create_stream_body(&mut self, start: Span) -> Result<CreateStreamStmt, ParseError> {
        let name = self.expect(TokenKind::Ident)?.lexeme;

        self.expect(TokenKind::LParen)?;
        let mut fields = vec![self.parse_field_def()?];
        while self.check(TokenKind::Comma) {
            self.advance();
            fields.push(self.parse_field_def()?);
        }
        self.expect(TokenKind::RParen)?;

        let with_properties = if self.check(TokenKind::With) {
            self.parse_with_properties()?
        } else {
            Vec::new()
        };

        let span = self.span_from(start);
        Ok(CreateStreamStmt { name, fields, with_properties, span })
    }

    fn parse_field_def(&mut self) -> Result<FieldDef, ParseError> {
        let start = self.current_span();
        let name = self.expect(TokenKind::Ident)?.lexeme;
        let data_type = self.parse_data_type()?;
        let not_null = if self.check(TokenKind::Not) {
            self.advance();
            self.expect(TokenKind::Null)?;
            true
        } else {
            false
        };
        let span = self.span_from(start);
        Ok(FieldDef { name, data_type, not_null, span })
    }

    fn parse_data_type(&mut self) -> Result<DataTypeAst, ParseError> {
        match self.peek_kind() {
            TokenKind::Int => { self.advance(); Ok(DataTypeAst::Int) }
            TokenKind::Float => { self.advance(); Ok(DataTypeAst::Float) }
            TokenKind::StringType => { self.advance(); Ok(DataTypeAst::String) }
            TokenKind::Bool => { self.advance(); Ok(DataTypeAst::Bool) }
            TokenKind::Timestamp => { self.advance(); Ok(DataTypeAst::Timestamp) }
            _ => Err(self.error(format!(
                "expected data type (INT, FLOAT, STRING, BOOL, TIMESTAMP), found {:?}",
                self.peek_kind()
            ))),
        }
    }

    fn parse_with_properties(&mut self) -> Result<Vec<Property>, ParseError> {
        self.expect(TokenKind::With)?;
        self.expect(TokenKind::LParen)?;
        let mut props = vec![self.parse_property()?];
        while self.check(TokenKind::Comma) {
            self.advance();
            props.push(self.parse_property()?);
        }
        self.expect(TokenKind::RParen)?;
        Ok(props)
    }

    fn parse_property(&mut self) -> Result<Property, ParseError> {
        let start = self.current_span();
        let key = self.expect(TokenKind::Ident)?.lexeme;
        self.expect(TokenKind::Eq)?;
        let val_tok = self.expect(TokenKind::StringLit)?;
        let value = strip_string_quotes(&val_tok.lexeme);
        let span = self.span_from(start);
        Ok(Property { key, value, span })
    }

    // -- CREATE VIEW -------------------------------------------------------

    fn parse_create_view_body(
        &mut self,
        start: Span,
        materialized: bool,
    ) -> Result<CreateViewStmt, ParseError> {
        let name = self.expect(TokenKind::Ident)?.lexeme;
        self.expect(TokenKind::As)?;
        let query = self.parse_select()?;
        let span = self.span_from(start);
        Ok(CreateViewStmt { name, materialized, query: Box::new(query), span })
    }

    // -- CREATE FUNCTION ---------------------------------------------------

    fn parse_create_function_body(&mut self, start: Span) -> Result<CreateFunctionStmt, ParseError> {
        let name = self.expect(TokenKind::Ident)?.lexeme;

        self.expect(TokenKind::LParen)?;
        let mut params = Vec::new();
        if !self.check(TokenKind::RParen) {
            params.push(self.parse_field_def()?);
            while self.check(TokenKind::Comma) {
                self.advance();
                params.push(self.parse_field_def()?);
            }
        }
        self.expect(TokenKind::RParen)?;

        self.expect(TokenKind::Returns)?;
        let return_type = self.parse_data_type()?;

        self.expect(TokenKind::Language)?;
        let lang_tok = self.expect(TokenKind::StringLit)?;
        let language = strip_string_quotes(&lang_tok.lexeme);

        self.expect(TokenKind::As)?;
        let body_tok = self.expect(TokenKind::StringLit)?;
        let body = strip_string_quotes(&body_tok.lexeme);

        let span = self.span_from(start);
        Ok(CreateFunctionStmt { name, params, return_type, language, body, span })
    }

    // -- SELECT ------------------------------------------------------------

    fn parse_select(&mut self) -> Result<SelectStmt, ParseError> {
        let start = self.current_span();
        self.expect(TokenKind::Select)?;

        let distinct = if self.check(TokenKind::Distinct) {
            self.advance();
            true
        } else {
            false
        };

        // Select items
        let mut items = vec![self.parse_select_item()?];
        while self.check(TokenKind::Comma) {
            self.advance();
            items.push(self.parse_select_item()?);
        }

        // FROM
        let from = if self.check(TokenKind::From) {
            self.advance();
            Some(self.parse_from_clause()?)
        } else {
            None
        };

        // JOINs
        let mut joins = Vec::new();
        while self.at_join_start() {
            joins.push(self.parse_join()?);
        }

        // WHERE
        let where_clause = if self.check(TokenKind::Where) {
            self.advance();
            Some(self.parse_expr(0)?)
        } else {
            None
        };

        // GROUP BY
        let group_by = if self.check(TokenKind::Group) {
            self.advance();
            self.expect(TokenKind::By)?;
            let mut exprs = vec![self.parse_expr(0)?];
            while self.check(TokenKind::Comma) {
                self.advance();
                exprs.push(self.parse_expr(0)?);
            }
            exprs
        } else {
            Vec::new()
        };

        // HAVING
        let having = if self.check(TokenKind::Having) {
            self.advance();
            Some(self.parse_expr(0)?)
        } else {
            None
        };

        // WINDOW
        let window = if self.check(TokenKind::Window) {
            Some(self.parse_window_clause()?)
        } else {
            None
        };

        // EMIT
        let emit = if self.check(TokenKind::Emit) {
            Some(self.parse_emit_clause()?)
        } else {
            None
        };

        let span = self.span_from(start);
        Ok(SelectStmt {
            distinct, items, from, joins, where_clause,
            group_by, having, window, emit, span,
        })
    }

    fn parse_select_item(&mut self) -> Result<SelectItem, ParseError> {
        if self.check(TokenKind::Star) {
            let span = self.current_span();
            self.advance();
            return Ok(SelectItem::Wildcard { span });
        }

        let expr = self.parse_expr(0)?;
        let alias = if self.check(TokenKind::As) {
            self.advance();
            Some(self.expect(TokenKind::Ident)?.lexeme)
        } else {
            None
        };
        Ok(SelectItem::Expr { expr, alias })
    }

    fn parse_from_clause(&mut self) -> Result<FromClause, ParseError> {
        let start = self.current_span();
        let source = self.expect(TokenKind::Ident)?.lexeme;
        let alias = if self.check(TokenKind::As) {
            self.advance();
            Some(self.expect(TokenKind::Ident)?.lexeme)
        } else if self.check(TokenKind::Ident) {
            Some(self.advance().lexeme)
        } else {
            None
        };
        let span = self.span_from(start);
        Ok(FromClause { source, alias, span })
    }

    // -- JOINs -------------------------------------------------------------

    fn at_join_start(&self) -> bool {
        matches!(
            self.peek_kind(),
            TokenKind::Inner | TokenKind::Left | TokenKind::Right
                | TokenKind::Full | TokenKind::Join
        )
    }

    fn parse_join(&mut self) -> Result<JoinClause, ParseError> {
        let start = self.current_span();

        let join_type = match self.peek_kind() {
            TokenKind::Inner => {
                self.advance();
                JoinType::Inner
            }
            TokenKind::Left => {
                self.advance();
                if self.check(TokenKind::Outer) { self.advance(); }
                JoinType::Left
            }
            TokenKind::Right => {
                self.advance();
                if self.check(TokenKind::Outer) { self.advance(); }
                JoinType::Right
            }
            TokenKind::Full => {
                self.advance();
                if self.check(TokenKind::Outer) { self.advance(); }
                JoinType::Full
            }
            TokenKind::Join => JoinType::Inner, // bare JOIN is INNER
            _ => unreachable!(),
        };

        self.expect(TokenKind::Join)?;

        let source = self.expect(TokenKind::Ident)?.lexeme;
        let alias = if self.check(TokenKind::As) {
            self.advance();
            Some(self.expect(TokenKind::Ident)?.lexeme)
        } else if self.check(TokenKind::Ident) {
            Some(self.advance().lexeme)
        } else {
            None
        };

        self.expect(TokenKind::On)?;
        let on = self.parse_expr(0)?;

        let span = self.span_from(start);
        Ok(JoinClause { join_type, source, alias, on, span })
    }

    // -- WINDOW ------------------------------------------------------------

    fn parse_window_clause(&mut self) -> Result<WindowClause, ParseError> {
        let start = self.current_span();
        self.expect(TokenKind::Window)?;

        match self.peek_kind() {
            TokenKind::Tumble => {
                self.advance();
                self.expect(TokenKind::LParen)?;
                let column = self.expect(TokenKind::Ident)?.lexeme;
                self.expect(TokenKind::Comma)?;
                let duration = self.parse_duration()?;
                self.expect(TokenKind::RParen)?;
                let span = self.span_from(start);
                Ok(WindowClause::Tumble { column, duration, span })
            }
            TokenKind::Hop => {
                self.advance();
                self.expect(TokenKind::LParen)?;
                let column = self.expect(TokenKind::Ident)?.lexeme;
                self.expect(TokenKind::Comma)?;
                let size = self.parse_duration()?;
                self.expect(TokenKind::Comma)?;
                let advance = self.parse_duration()?;
                self.expect(TokenKind::RParen)?;
                let span = self.span_from(start);
                Ok(WindowClause::Hop { column, size, advance, span })
            }
            TokenKind::Session => {
                self.advance();
                self.expect(TokenKind::LParen)?;
                let column = self.expect(TokenKind::Ident)?.lexeme;
                self.expect(TokenKind::Comma)?;
                let gap = self.parse_duration()?;
                self.expect(TokenKind::RParen)?;
                let span = self.span_from(start);
                Ok(WindowClause::Session { column, gap, span })
            }
            _ => Err(self.error(format!(
                "expected TUMBLE, HOP, or SESSION after WINDOW, found {:?}",
                self.peek_kind()
            ))),
        }
    }

    // -- EMIT --------------------------------------------------------------

    fn parse_emit_clause(&mut self) -> Result<EmitClause, ParseError> {
        let start = self.current_span();
        self.expect(TokenKind::Emit)?;

        match self.peek_kind() {
            TokenKind::Changes => {
                self.advance();
                Ok(EmitClause::Changes { span: self.span_from(start) })
            }
            TokenKind::Final => {
                self.advance();
                Ok(EmitClause::Final { span: self.span_from(start) })
            }
            TokenKind::Early => {
                self.advance();
                let interval = self.parse_duration()?;
                Ok(EmitClause::Early { interval, span: self.span_from(start) })
            }
            TokenKind::Late => {
                self.advance();
                let interval = self.parse_duration()?;
                Ok(EmitClause::Late { interval, span: self.span_from(start) })
            }
            _ => Err(self.error(format!(
                "expected CHANGES, FINAL, EARLY, or LATE after EMIT, found {:?}",
                self.peek_kind()
            ))),
        }
    }

    // -- Duration ----------------------------------------------------------

    fn parse_duration(&mut self) -> Result<Duration, ParseError> {
        let tok = self.expect(TokenKind::DurationLit)?;
        let span = tok.span;
        let lexeme = tok.lexeme;
        let unit = lexeme.chars().last().unwrap();
        let num_str = lexeme[..lexeme.len() - 1].replace('_', "");
        let value: u64 = num_str.parse().map_err(|_| ParseError {
            message: format!("invalid duration value: {}", lexeme),
            line: span.line,
            col: span.col,
        })?;
        Ok(Duration { value, unit, span })
    }
}

// ---------------------------------------------------------------------------
// Expression parsing — Pratt-style precedence climbing
// ---------------------------------------------------------------------------
//
// Precedence (low → high):
//   OR(1) < AND(3) < NOT-prefix(5) < comparison(7) <
//   addition(9) < multiplication(11) < unary-minus(13) < primary
//
// Postfix-like operators (IS NULL, BETWEEN, LIKE, IN) bind at level 7.

impl Parser {
    /// Parse an expression with the given minimum binding power.
    fn parse_expr(&mut self, min_bp: u8) -> Result<Expr, ParseError> {
        let mut left = self.parse_prefix_expr()?;

        loop {
            // Postfix-like operators (IS, BETWEEN, LIKE, IN, NOT BETWEEN/LIKE/IN)
            if let Some(bp) = self.postfix_bp() {
                if bp < min_bp {
                    break;
                }
                left = self.parse_postfix_expr(left)?;
                continue;
            }

            // Infix operators
            if let Some((l_bp, r_bp)) = self.infix_bp() {
                if l_bp < min_bp {
                    break;
                }
                left = self.parse_infix_expr(left, r_bp)?;
                continue;
            }

            break;
        }

        Ok(left)
    }

    // -- binding power queries ---------------------------------------------

    fn infix_bp(&self) -> Option<(u8, u8)> {
        match self.peek_kind() {
            TokenKind::Or => Some((1, 2)),
            TokenKind::And => Some((3, 4)),
            TokenKind::Eq | TokenKind::Neq | TokenKind::Lt
            | TokenKind::Gt | TokenKind::LtEq | TokenKind::GtEq => Some((7, 8)),
            TokenKind::Plus | TokenKind::Minus | TokenKind::Concat => Some((9, 10)),
            TokenKind::Star | TokenKind::Slash | TokenKind::Percent => Some((11, 12)),
            _ => None,
        }
    }

    fn postfix_bp(&self) -> Option<u8> {
        match self.peek_kind() {
            TokenKind::Is | TokenKind::Between | TokenKind::Like | TokenKind::In => Some(7),
            TokenKind::Not => {
                // NOT BETWEEN | NOT LIKE | NOT IN
                if self.pos + 1 < self.tokens.len() {
                    match self.tokens[self.pos + 1].kind {
                        TokenKind::Between | TokenKind::Like | TokenKind::In => Some(7),
                        _ => None,
                    }
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    // -- prefix (nud) ------------------------------------------------------

    fn parse_prefix_expr(&mut self) -> Result<Expr, ParseError> {
        match self.peek_kind() {
            // ── Literals ──
            TokenKind::IntLit => {
                let tok = self.advance();
                let value: i64 = tok.lexeme.replace('_', "").parse().map_err(|_| ParseError {
                    message: format!("invalid integer: {}", tok.lexeme),
                    line: tok.span.line,
                    col: tok.span.col,
                })?;
                Ok(Expr::Literal { value: LiteralValue::Int(value), span: tok.span })
            }
            TokenKind::FloatLit => {
                let tok = self.advance();
                let value: f64 = tok.lexeme.replace('_', "").parse().map_err(|_| ParseError {
                    message: format!("invalid float: {}", tok.lexeme),
                    line: tok.span.line,
                    col: tok.span.col,
                })?;
                Ok(Expr::Literal { value: LiteralValue::Float(value), span: tok.span })
            }
            TokenKind::StringLit => {
                let tok = self.advance();
                let value = strip_string_quotes(&tok.lexeme);
                Ok(Expr::Literal { value: LiteralValue::String(value), span: tok.span })
            }
            TokenKind::DurationLit => {
                let tok = self.advance();
                Ok(Expr::Literal {
                    value: LiteralValue::Duration(tok.lexeme.clone()),
                    span: tok.span,
                })
            }
            TokenKind::True => {
                let tok = self.advance();
                Ok(Expr::Literal { value: LiteralValue::Bool(true), span: tok.span })
            }
            TokenKind::False => {
                let tok = self.advance();
                Ok(Expr::Literal { value: LiteralValue::Bool(false), span: tok.span })
            }
            TokenKind::Null => {
                let tok = self.advance();
                Ok(Expr::Literal { value: LiteralValue::Null, span: tok.span })
            }

            // ── Star ──
            TokenKind::Star => {
                let tok = self.advance();
                Ok(Expr::Star { span: tok.span })
            }

            // ── Identifier / qualified column / function call ──
            TokenKind::Ident => {
                let tok = self.advance();
                let name = tok.lexeme;
                let start = tok.span;

                // Qualified column: table.column
                if self.check(TokenKind::Dot) {
                    self.advance();
                    let col_tok = self.expect(TokenKind::Ident)?;
                    let span = self.span_from(start);
                    return Ok(Expr::Column { name: col_tok.lexeme, table: Some(name), span });
                }

                // Function call: name(...)
                if self.check(TokenKind::LParen) {
                    return self.parse_function_call(name, start);
                }

                Ok(Expr::Column { name, table: None, span: start })
            }

            // ── Parenthesized expression ──
            TokenKind::LParen => {
                let start = self.current_span();
                self.advance();
                let expr = self.parse_expr(0)?;
                self.expect(TokenKind::RParen)?;
                let span = self.span_from(start);
                Ok(Expr::Nested { expr: Box::new(expr), span })
            }

            // ── NOT prefix ──
            TokenKind::Not => {
                let start = self.current_span();
                self.advance();
                let operand = self.parse_expr(5)?; // NOT prefix bp
                let span = self.span_from(start);
                Ok(Expr::UnaryOp { op: UnaryOperator::Not, operand: Box::new(operand), span })
            }

            // ── Unary minus ──
            TokenKind::Minus => {
                let start = self.current_span();
                self.advance();
                let operand = self.parse_expr(13)?; // unary-minus prefix bp
                let span = self.span_from(start);
                Ok(Expr::UnaryOp { op: UnaryOperator::Minus, operand: Box::new(operand), span })
            }

            // ── CAST ──
            TokenKind::Cast => {
                let start = self.current_span();
                self.advance();
                self.parse_cast_expr(start)
            }

            // ── CASE ──
            TokenKind::Case => {
                let start = self.current_span();
                self.advance();
                self.parse_case_expr(start)
            }

            _ => {
                let tok = self.peek();
                let found = if tok.kind == TokenKind::Eof {
                    "end of input".to_string()
                } else {
                    format!("{:?} '{}'", tok.kind, tok.lexeme)
                };
                Err(ParseError {
                    message: format!("expected expression, found {}", found),
                    line: tok.span.line,
                    col: tok.span.col,
                })
            }
        }
    }

    // -- infix (led) -------------------------------------------------------

    fn parse_infix_expr(&mut self, left: Expr, r_bp: u8) -> Result<Expr, ParseError> {
        let op_tok = self.advance();
        let op = match op_tok.kind {
            TokenKind::Or => BinaryOperator::Or,
            TokenKind::And => BinaryOperator::And,
            TokenKind::Eq => BinaryOperator::Eq,
            TokenKind::Neq => BinaryOperator::Neq,
            TokenKind::Lt => BinaryOperator::Lt,
            TokenKind::Gt => BinaryOperator::Gt,
            TokenKind::LtEq => BinaryOperator::LtEq,
            TokenKind::GtEq => BinaryOperator::GtEq,
            TokenKind::Plus => BinaryOperator::Add,
            TokenKind::Minus => BinaryOperator::Sub,
            TokenKind::Concat => BinaryOperator::Concat,
            TokenKind::Star => BinaryOperator::Mul,
            TokenKind::Slash => BinaryOperator::Div,
            TokenKind::Percent => BinaryOperator::Mod,
            _ => unreachable!(),
        };
        let right = self.parse_expr(r_bp)?;
        let span = Span {
            start: left.span().start,
            end: right.span().end,
            line: left.span().line,
            col: left.span().col,
        };
        Ok(Expr::BinaryOp { left: Box::new(left), op, right: Box::new(right), span })
    }

    // -- postfix (IS NULL, BETWEEN, LIKE, IN) ------------------------------

    fn parse_postfix_expr(&mut self, left: Expr) -> Result<Expr, ParseError> {
        match self.peek_kind() {
            TokenKind::Is => {
                self.advance();
                let negated = if self.check(TokenKind::Not) {
                    self.advance();
                    true
                } else {
                    false
                };
                self.expect(TokenKind::Null)?;
                let span = self.span_from(*left.span());
                Ok(Expr::IsNull { expr: Box::new(left), negated, span })
            }
            TokenKind::Not => {
                self.advance(); // consume NOT
                match self.peek_kind() {
                    TokenKind::Between => self.parse_between(left, true),
                    TokenKind::Like => self.parse_like(left, true),
                    TokenKind::In => self.parse_in(left, true),
                    _ => Err(self.error(format!(
                        "expected BETWEEN, LIKE, or IN after NOT, found {:?}",
                        self.peek_kind()
                    ))),
                }
            }
            TokenKind::Between => self.parse_between(left, false),
            TokenKind::Like => self.parse_like(left, false),
            TokenKind::In => self.parse_in(left, false),
            _ => unreachable!(),
        }
    }

    fn parse_between(&mut self, expr: Expr, negated: bool) -> Result<Expr, ParseError> {
        self.advance(); // consume BETWEEN
        // Parse operands above comparison level so AND is not consumed.
        let low = self.parse_expr(8)?;
        self.expect(TokenKind::And)?;
        let high = self.parse_expr(8)?;
        let span = Span {
            start: expr.span().start,
            end: high.span().end,
            line: expr.span().line,
            col: expr.span().col,
        };
        Ok(Expr::Between {
            expr: Box::new(expr), low: Box::new(low), high: Box::new(high), negated, span,
        })
    }

    fn parse_like(&mut self, expr: Expr, negated: bool) -> Result<Expr, ParseError> {
        self.advance(); // consume LIKE
        let pattern = self.parse_expr(8)?;
        let span = Span {
            start: expr.span().start,
            end: pattern.span().end,
            line: expr.span().line,
            col: expr.span().col,
        };
        Ok(Expr::Like { expr: Box::new(expr), pattern: Box::new(pattern), negated, span })
    }

    fn parse_in(&mut self, expr: Expr, negated: bool) -> Result<Expr, ParseError> {
        self.advance(); // consume IN
        self.expect(TokenKind::LParen)?;
        let mut list = vec![self.parse_expr(0)?];
        while self.check(TokenKind::Comma) {
            self.advance();
            list.push(self.parse_expr(0)?);
        }
        self.expect(TokenKind::RParen)?;
        let span = self.span_from(*expr.span());
        Ok(Expr::InList { expr: Box::new(expr), list, negated, span })
    }

    // -- function call -----------------------------------------------------

    fn parse_function_call(&mut self, name: String, start: Span) -> Result<Expr, ParseError> {
        self.expect(TokenKind::LParen)?;

        // Empty argument list
        if self.check(TokenKind::RParen) {
            self.advance();
            let span = self.span_from(start);
            return Ok(Expr::FunctionCall { name, args: Vec::new(), distinct: false, span });
        }

        // DISTINCT
        let distinct = if self.check(TokenKind::Distinct) {
            self.advance();
            true
        } else {
            false
        };

        // Star argument: COUNT(*)
        if !distinct && self.check(TokenKind::Star) {
            let star_span = self.current_span();
            self.advance();
            self.expect(TokenKind::RParen)?;
            let span = self.span_from(start);
            return Ok(Expr::FunctionCall {
                name,
                args: vec![Expr::Star { span: star_span }],
                distinct: false,
                span,
            });
        }

        // Regular arguments
        let mut args = vec![self.parse_expr(0)?];
        while self.check(TokenKind::Comma) {
            self.advance();
            args.push(self.parse_expr(0)?);
        }
        self.expect(TokenKind::RParen)?;
        let span = self.span_from(start);
        Ok(Expr::FunctionCall { name, args, distinct, span })
    }

    // -- CAST --------------------------------------------------------------

    fn parse_cast_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.expect(TokenKind::LParen)?;
        let expr = self.parse_expr(0)?;
        self.expect(TokenKind::As)?;
        let data_type = self.parse_data_type()?;
        self.expect(TokenKind::RParen)?;
        let span = self.span_from(start);
        Ok(Expr::Cast { expr: Box::new(expr), data_type, span })
    }

    // -- CASE --------------------------------------------------------------

    fn parse_case_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        // Simple CASE vs searched CASE: if next token is not WHEN, it's simple.
        let operand = if !self.check(TokenKind::When) {
            Some(Box::new(self.parse_expr(0)?))
        } else {
            None
        };

        let mut when_clauses = Vec::new();
        while self.check(TokenKind::When) {
            self.advance();
            let condition = self.parse_expr(0)?;
            self.expect(TokenKind::Then)?;
            let result = self.parse_expr(0)?;
            when_clauses.push((condition, result));
        }

        if when_clauses.is_empty() {
            return Err(self.error("expected at least one WHEN clause in CASE".to_string()));
        }

        let else_clause = if self.check(TokenKind::Else) {
            self.advance();
            Some(Box::new(self.parse_expr(0)?))
        } else {
            None
        };

        self.expect(TokenKind::End)?;
        let span = self.span_from(start);
        Ok(Expr::Case { operand, when_clauses, else_clause, span })
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Remove surrounding single-quotes and unescape `''` → `'`.
fn strip_string_quotes(lexeme: &str) -> String {
    lexeme[1..lexeme.len() - 1].replace("''", "'")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lexer::Lexer;

    // -- helpers -----------------------------------------------------------

    fn parse_program(input: &str) -> Result<Vec<Statement>, ParseError> {
        let tokens = Lexer::new(input).tokenize();
        Parser::new(tokens).parse()
    }

    fn parse_one(input: &str) -> Statement {
        let stmts = parse_program(input).unwrap();
        assert_eq!(stmts.len(), 1, "expected exactly one statement");
        stmts.into_iter().next().unwrap()
    }

    fn parse_expr_ok(input: &str) -> Expr {
        let tokens = Lexer::new(input).tokenize();
        Parser::new(tokens).parse_expression().unwrap()
    }

    fn parse_expr_err(input: &str) -> ParseError {
        let tokens = Lexer::new(input).tokenize();
        Parser::new(tokens).parse_expression().unwrap_err()
    }

    fn parse_err(input: &str) -> ParseError {
        let tokens = Lexer::new(input).tokenize();
        Parser::new(tokens).parse().unwrap_err()
    }

    // =====================================================================
    // CREATE STREAM
    // =====================================================================

    #[test]
    fn create_stream_basic() {
        let stmt = parse_one("CREATE STREAM clicks (user_id STRING, page_url STRING)");
        match stmt {
            Statement::CreateStream(s) => {
                assert_eq!(s.name, "clicks");
                assert_eq!(s.fields.len(), 2);
                assert_eq!(s.fields[0].name, "user_id");
                assert_eq!(s.fields[0].data_type, DataTypeAst::String);
                assert!(!s.fields[0].not_null);
                assert_eq!(s.fields[1].name, "page_url");
            }
            _ => panic!("expected CreateStream"),
        }
    }

    #[test]
    fn create_stream_not_null() {
        let stmt = parse_one("CREATE STREAM events (id INT NOT NULL)");
        match stmt {
            Statement::CreateStream(s) => {
                assert_eq!(s.fields[0].not_null, true);
                assert_eq!(s.fields[0].data_type, DataTypeAst::Int);
            }
            _ => panic!("expected CreateStream"),
        }
    }

    #[test]
    fn create_stream_with_properties() {
        let stmt = parse_one(
            "CREATE STREAM clicks (id INT) WITH (connector = 'tcp', port = '9001')"
        );
        match stmt {
            Statement::CreateStream(s) => {
                assert_eq!(s.with_properties.len(), 2);
                assert_eq!(s.with_properties[0].key, "connector");
                assert_eq!(s.with_properties[0].value, "tcp");
                assert_eq!(s.with_properties[1].key, "port");
                assert_eq!(s.with_properties[1].value, "9001");
            }
            _ => panic!("expected CreateStream"),
        }
    }

    #[test]
    fn create_stream_single_field() {
        let stmt = parse_one("CREATE STREAM s (x INT)");
        match stmt {
            Statement::CreateStream(s) => {
                assert_eq!(s.fields.len(), 1);
                assert_eq!(s.fields[0].name, "x");
            }
            _ => panic!("expected CreateStream"),
        }
    }

    #[test]
    fn create_stream_all_types() {
        let stmt = parse_one(
            "CREATE STREAM s (a INT, b FLOAT, c STRING, d BOOL, e TIMESTAMP)"
        );
        match stmt {
            Statement::CreateStream(s) => {
                assert_eq!(s.fields.len(), 5);
                assert_eq!(s.fields[0].data_type, DataTypeAst::Int);
                assert_eq!(s.fields[1].data_type, DataTypeAst::Float);
                assert_eq!(s.fields[2].data_type, DataTypeAst::String);
                assert_eq!(s.fields[3].data_type, DataTypeAst::Bool);
                assert_eq!(s.fields[4].data_type, DataTypeAst::Timestamp);
            }
            _ => panic!("expected CreateStream"),
        }
    }

    // =====================================================================
    // CREATE VIEW
    // =====================================================================

    #[test]
    fn create_view_basic() {
        let stmt = parse_one("CREATE VIEW v AS SELECT * FROM s");
        match stmt {
            Statement::CreateView(v) => {
                assert_eq!(v.name, "v");
                assert!(!v.materialized);
                assert!(matches!(v.query.items[0], SelectItem::Wildcard { .. }));
            }
            _ => panic!("expected CreateView"),
        }
    }

    #[test]
    fn create_materialized_view() {
        let stmt = parse_one("CREATE MATERIALIZED VIEW mv AS SELECT * FROM s");
        match stmt {
            Statement::CreateView(v) => {
                assert_eq!(v.name, "mv");
                assert!(v.materialized);
            }
            _ => panic!("expected CreateView"),
        }
    }

    // =====================================================================
    // CREATE FUNCTION
    // =====================================================================

    #[test]
    fn create_function_basic() {
        let stmt = parse_one(
            "CREATE FUNCTION my_func(x INT, y FLOAT) RETURNS STRING LANGUAGE 'rust' AS 'fn body'"
        );
        match stmt {
            Statement::CreateFunction(f) => {
                assert_eq!(f.name, "my_func");
                assert_eq!(f.params.len(), 2);
                assert_eq!(f.params[0].name, "x");
                assert_eq!(f.params[0].data_type, DataTypeAst::Int);
                assert_eq!(f.params[1].name, "y");
                assert_eq!(f.return_type, DataTypeAst::String);
                assert_eq!(f.language, "rust");
                assert_eq!(f.body, "fn body");
            }
            _ => panic!("expected CreateFunction"),
        }
    }

    #[test]
    fn create_function_no_params() {
        let stmt = parse_one(
            "CREATE FUNCTION now_ms() RETURNS TIMESTAMP LANGUAGE 'rust' AS 'body'"
        );
        match stmt {
            Statement::CreateFunction(f) => {
                assert_eq!(f.params.len(), 0);
                assert_eq!(f.return_type, DataTypeAst::Timestamp);
            }
            _ => panic!("expected CreateFunction"),
        }
    }

    // =====================================================================
    // SELECT — basic
    // =====================================================================

    #[test]
    fn select_star() {
        let stmt = parse_one("SELECT * FROM clicks");
        match stmt {
            Statement::Select(s) => {
                assert!(!s.distinct);
                assert!(matches!(s.items[0], SelectItem::Wildcard { .. }));
                assert_eq!(s.from.as_ref().unwrap().source, "clicks");
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn select_columns() {
        let stmt = parse_one("SELECT a, b FROM t");
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.items.len(), 2);
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn select_distinct() {
        let stmt = parse_one("SELECT DISTINCT x FROM t");
        match stmt {
            Statement::Select(s) => assert!(s.distinct),
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn select_alias() {
        let stmt = parse_one("SELECT a AS col1 FROM t");
        match stmt {
            Statement::Select(s) => {
                match &s.items[0] {
                    SelectItem::Expr { alias, .. } => assert_eq!(alias.as_deref(), Some("col1")),
                    _ => panic!("expected Expr item"),
                }
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn select_where() {
        let stmt = parse_one("SELECT * FROM t WHERE x > 5");
        match stmt {
            Statement::Select(s) => {
                assert!(s.where_clause.is_some());
                match s.where_clause.unwrap() {
                    Expr::BinaryOp { op: BinaryOperator::Gt, .. } => {}
                    _ => panic!("expected > operator"),
                }
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn select_group_by() {
        let stmt = parse_one("SELECT x, COUNT(*) FROM t GROUP BY x");
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.group_by.len(), 1);
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn select_having() {
        let stmt = parse_one(
            "SELECT x, COUNT(*) FROM t GROUP BY x HAVING COUNT(*) > 10"
        );
        match stmt {
            Statement::Select(s) => {
                assert!(s.having.is_some());
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn select_from_alias_explicit() {
        let stmt = parse_one("SELECT * FROM clicks AS c");
        match stmt {
            Statement::Select(s) => {
                let from = s.from.unwrap();
                assert_eq!(from.source, "clicks");
                assert_eq!(from.alias.as_deref(), Some("c"));
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn select_from_alias_implicit() {
        let stmt = parse_one("SELECT * FROM clicks c");
        match stmt {
            Statement::Select(s) => {
                let from = s.from.unwrap();
                assert_eq!(from.alias.as_deref(), Some("c"));
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn select_full_query() {
        let stmt = parse_one(
            "SELECT DISTINCT page_url, COUNT(*) AS cnt \
             FROM clicks \
             WHERE status = 200 \
             GROUP BY page_url \
             HAVING COUNT(*) > 10 \
             WINDOW TUMBLE(event_time, 5m) \
             EMIT CHANGES"
        );
        match stmt {
            Statement::Select(s) => {
                assert!(s.distinct);
                assert_eq!(s.items.len(), 2);
                assert!(s.where_clause.is_some());
                assert_eq!(s.group_by.len(), 1);
                assert!(s.having.is_some());
                assert!(s.window.is_some());
                assert!(matches!(s.emit, Some(EmitClause::Changes { .. })));
            }
            _ => panic!("expected Select"),
        }
    }

    // =====================================================================
    // JOINs
    // =====================================================================

    #[test]
    fn inner_join() {
        let stmt = parse_one("SELECT * FROM a INNER JOIN b ON a.id = b.id");
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.joins.len(), 1);
                assert_eq!(s.joins[0].join_type, JoinType::Inner);
                assert_eq!(s.joins[0].source, "b");
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn left_join() {
        let stmt = parse_one("SELECT * FROM a LEFT JOIN b ON a.id = b.id");
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.joins[0].join_type, JoinType::Left);
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn right_join() {
        let stmt = parse_one("SELECT * FROM a RIGHT JOIN b ON a.x = b.x");
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.joins[0].join_type, JoinType::Right);
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn full_outer_join() {
        let stmt = parse_one("SELECT * FROM a FULL OUTER JOIN b ON a.x = b.x");
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.joins[0].join_type, JoinType::Full);
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn bare_join_is_inner() {
        let stmt = parse_one("SELECT * FROM a JOIN b ON a.id = b.id");
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.joins[0].join_type, JoinType::Inner);
            }
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn join_with_alias() {
        let stmt = parse_one("SELECT * FROM a INNER JOIN b AS bb ON a.id = bb.id");
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.joins[0].alias.as_deref(), Some("bb"));
            }
            _ => panic!("expected Select"),
        }
    }

    // =====================================================================
    // WINDOW
    // =====================================================================

    #[test]
    fn window_tumble() {
        let stmt = parse_one("SELECT * FROM s WINDOW TUMBLE(event_time, 5m)");
        match stmt {
            Statement::Select(sel) => match sel.window.unwrap() {
                WindowClause::Tumble { column, duration, .. } => {
                    assert_eq!(column, "event_time");
                    assert_eq!(duration.value, 5);
                    assert_eq!(duration.unit, 'm');
                }
                _ => panic!("expected Tumble"),
            },
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn window_hop() {
        let stmt = parse_one("SELECT * FROM s WINDOW HOP(event_time, 5m, 1m)");
        match stmt {
            Statement::Select(sel) => match sel.window.unwrap() {
                WindowClause::Hop { column, size, advance, .. } => {
                    assert_eq!(column, "event_time");
                    assert_eq!(size.value, 5);
                    assert_eq!(advance.value, 1);
                }
                _ => panic!("expected Hop"),
            },
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn window_session() {
        let stmt = parse_one("SELECT * FROM s WINDOW SESSION(event_time, 30s)");
        match stmt {
            Statement::Select(sel) => match sel.window.unwrap() {
                WindowClause::Session { column, gap, .. } => {
                    assert_eq!(column, "event_time");
                    assert_eq!(gap.value, 30);
                    assert_eq!(gap.unit, 's');
                }
                _ => panic!("expected Session"),
            },
            _ => panic!("expected Select"),
        }
    }

    // =====================================================================
    // EMIT
    // =====================================================================

    #[test]
    fn emit_changes() {
        let stmt = parse_one("SELECT * FROM s EMIT CHANGES");
        match stmt {
            Statement::Select(s) => assert!(matches!(s.emit, Some(EmitClause::Changes { .. }))),
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn emit_final() {
        let stmt = parse_one("SELECT * FROM s EMIT FINAL");
        match stmt {
            Statement::Select(s) => assert!(matches!(s.emit, Some(EmitClause::Final { .. }))),
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn emit_early() {
        let stmt = parse_one("SELECT * FROM s EMIT EARLY 5s");
        match stmt {
            Statement::Select(sel) => match sel.emit.unwrap() {
                EmitClause::Early { interval, .. } => {
                    assert_eq!(interval.value, 5);
                    assert_eq!(interval.unit, 's');
                }
                _ => panic!("expected Early"),
            },
            _ => panic!("expected Select"),
        }
    }

    #[test]
    fn emit_late() {
        let stmt = parse_one("SELECT * FROM s EMIT LATE 10s");
        match stmt {
            Statement::Select(sel) => match sel.emit.unwrap() {
                EmitClause::Late { interval, .. } => {
                    assert_eq!(interval.value, 10);
                }
                _ => panic!("expected Late"),
            },
            _ => panic!("expected Select"),
        }
    }

    // =====================================================================
    // Expressions — literals
    // =====================================================================

    #[test]
    fn expr_int_literal() {
        match parse_expr_ok("42") {
            Expr::Literal { value: LiteralValue::Int(42), .. } => {}
            other => panic!("expected Int(42), got {:?}", other),
        }
    }

    #[test]
    fn expr_float_literal() {
        match parse_expr_ok("3.14") {
            Expr::Literal { value: LiteralValue::Float(v), .. } => {
                assert!((v - 3.14).abs() < 1e-9);
            }
            other => panic!("expected Float, got {:?}", other),
        }
    }

    #[test]
    fn expr_string_literal() {
        match parse_expr_ok("'hello'") {
            Expr::Literal { value: LiteralValue::String(s), .. } => assert_eq!(s, "hello"),
            other => panic!("expected String, got {:?}", other),
        }
    }

    #[test]
    fn expr_bool_true() {
        match parse_expr_ok("TRUE") {
            Expr::Literal { value: LiteralValue::Bool(true), .. } => {}
            other => panic!("expected Bool(true), got {:?}", other),
        }
    }

    #[test]
    fn expr_bool_false() {
        match parse_expr_ok("FALSE") {
            Expr::Literal { value: LiteralValue::Bool(false), .. } => {}
            other => panic!("expected Bool(false), got {:?}", other),
        }
    }

    #[test]
    fn expr_null() {
        match parse_expr_ok("NULL") {
            Expr::Literal { value: LiteralValue::Null, .. } => {}
            other => panic!("expected Null, got {:?}", other),
        }
    }

    #[test]
    fn expr_duration_literal() {
        match parse_expr_ok("5s") {
            Expr::Literal { value: LiteralValue::Duration(d), .. } => assert_eq!(d, "5s"),
            other => panic!("expected Duration, got {:?}", other),
        }
    }

    // =====================================================================
    // Expressions — column references
    // =====================================================================

    #[test]
    fn expr_column() {
        match parse_expr_ok("x") {
            Expr::Column { name, table, .. } => {
                assert_eq!(name, "x");
                assert!(table.is_none());
            }
            other => panic!("expected Column, got {:?}", other),
        }
    }

    #[test]
    fn expr_qualified_column() {
        match parse_expr_ok("t.x") {
            Expr::Column { name, table, .. } => {
                assert_eq!(name, "x");
                assert_eq!(table.as_deref(), Some("t"));
            }
            other => panic!("expected qualified Column, got {:?}", other),
        }
    }

    // =====================================================================
    // Expressions — function calls
    // =====================================================================

    #[test]
    fn expr_function_call() {
        match parse_expr_ok("MAX(x)") {
            Expr::FunctionCall { name, args, distinct, .. } => {
                assert_eq!(name, "MAX");
                assert_eq!(args.len(), 1);
                assert!(!distinct);
            }
            other => panic!("expected FunctionCall, got {:?}", other),
        }
    }

    #[test]
    fn expr_function_call_distinct() {
        match parse_expr_ok("COUNT(DISTINCT x)") {
            Expr::FunctionCall { name, distinct, args, .. } => {
                assert_eq!(name, "COUNT");
                assert!(distinct);
                assert_eq!(args.len(), 1);
            }
            other => panic!("expected FunctionCall with DISTINCT, got {:?}", other),
        }
    }

    #[test]
    fn expr_function_call_star() {
        match parse_expr_ok("COUNT(*)") {
            Expr::FunctionCall { name, args, .. } => {
                assert_eq!(name, "COUNT");
                assert_eq!(args.len(), 1);
                assert!(matches!(args[0], Expr::Star { .. }));
            }
            other => panic!("expected COUNT(*), got {:?}", other),
        }
    }

    #[test]
    fn expr_function_call_multi_args() {
        match parse_expr_ok("COALESCE(a, b, c)") {
            Expr::FunctionCall { args, .. } => assert_eq!(args.len(), 3),
            other => panic!("expected FunctionCall, got {:?}", other),
        }
    }

    #[test]
    fn expr_function_call_no_args() {
        match parse_expr_ok("NOW()") {
            Expr::FunctionCall { args, .. } => assert_eq!(args.len(), 0),
            other => panic!("expected FunctionCall, got {:?}", other),
        }
    }

    // =====================================================================
    // Expressions — CAST, CASE
    // =====================================================================

    #[test]
    fn expr_cast() {
        match parse_expr_ok("CAST(x AS INT)") {
            Expr::Cast { data_type, .. } => assert_eq!(data_type, DataTypeAst::Int),
            other => panic!("expected Cast, got {:?}", other),
        }
    }

    #[test]
    fn expr_case_searched() {
        match parse_expr_ok("CASE WHEN x > 0 THEN 'pos' ELSE 'neg' END") {
            Expr::Case { operand, when_clauses, else_clause, .. } => {
                assert!(operand.is_none());
                assert_eq!(when_clauses.len(), 1);
                assert!(else_clause.is_some());
            }
            other => panic!("expected Case, got {:?}", other),
        }
    }

    #[test]
    fn expr_case_simple() {
        match parse_expr_ok("CASE x WHEN 1 THEN 'one' WHEN 2 THEN 'two' END") {
            Expr::Case { operand, when_clauses, else_clause, .. } => {
                assert!(operand.is_some());
                assert_eq!(when_clauses.len(), 2);
                assert!(else_clause.is_none());
            }
            other => panic!("expected Case, got {:?}", other),
        }
    }

    // =====================================================================
    // Expressions — IS NULL, BETWEEN, LIKE, IN
    // =====================================================================

    #[test]
    fn expr_is_null() {
        match parse_expr_ok("x IS NULL") {
            Expr::IsNull { negated, .. } => assert!(!negated),
            other => panic!("expected IsNull, got {:?}", other),
        }
    }

    #[test]
    fn expr_is_not_null() {
        match parse_expr_ok("x IS NOT NULL") {
            Expr::IsNull { negated, .. } => assert!(negated),
            other => panic!("expected IsNull negated, got {:?}", other),
        }
    }

    #[test]
    fn expr_between() {
        match parse_expr_ok("x BETWEEN 1 AND 10") {
            Expr::Between { negated, .. } => assert!(!negated),
            other => panic!("expected Between, got {:?}", other),
        }
    }

    #[test]
    fn expr_not_between() {
        match parse_expr_ok("x NOT BETWEEN 1 AND 10") {
            Expr::Between { negated, .. } => assert!(negated),
            other => panic!("expected Between negated, got {:?}", other),
        }
    }

    #[test]
    fn expr_like() {
        match parse_expr_ok("x LIKE '%hello%'") {
            Expr::Like { negated, .. } => assert!(!negated),
            other => panic!("expected Like, got {:?}", other),
        }
    }

    #[test]
    fn expr_not_like() {
        match parse_expr_ok("x NOT LIKE '%hello%'") {
            Expr::Like { negated, .. } => assert!(negated),
            other => panic!("expected Like negated, got {:?}", other),
        }
    }

    #[test]
    fn expr_in_list() {
        match parse_expr_ok("x IN (1, 2, 3)") {
            Expr::InList { list, negated, .. } => {
                assert_eq!(list.len(), 3);
                assert!(!negated);
            }
            other => panic!("expected InList, got {:?}", other),
        }
    }

    #[test]
    fn expr_not_in() {
        match parse_expr_ok("x NOT IN (1, 2)") {
            Expr::InList { negated, list, .. } => {
                assert!(negated);
                assert_eq!(list.len(), 2);
            }
            other => panic!("expected InList negated, got {:?}", other),
        }
    }

    // =====================================================================
    // Expressions — nested, star
    // =====================================================================

    #[test]
    fn expr_nested() {
        match parse_expr_ok("(a + b)") {
            Expr::Nested { expr, .. } => {
                assert!(matches!(*expr, Expr::BinaryOp { op: BinaryOperator::Add, .. }));
            }
            other => panic!("expected Nested, got {:?}", other),
        }
    }

    #[test]
    fn expr_star() {
        assert!(matches!(parse_expr_ok("*"), Expr::Star { .. }));
    }

    // =====================================================================
    // Expression precedence
    // =====================================================================

    #[test]
    fn precedence_mul_before_add() {
        // a + b * c → a + (b * c)
        match parse_expr_ok("a + b * c") {
            Expr::BinaryOp { op: BinaryOperator::Add, right, .. } => {
                assert!(matches!(*right, Expr::BinaryOp { op: BinaryOperator::Mul, .. }));
            }
            other => panic!("expected Add at top, got {:?}", other),
        }
    }

    #[test]
    fn precedence_or_and() {
        // a OR b AND c → a OR (b AND c)
        match parse_expr_ok("a OR b AND c") {
            Expr::BinaryOp { op: BinaryOperator::Or, right, .. } => {
                assert!(matches!(*right, Expr::BinaryOp { op: BinaryOperator::And, .. }));
            }
            other => panic!("expected Or at top, got {:?}", other),
        }
    }

    #[test]
    fn precedence_not_comparison() {
        // NOT a > b → NOT (a > b)
        match parse_expr_ok("NOT a > b") {
            Expr::UnaryOp { op: UnaryOperator::Not, operand, .. } => {
                assert!(matches!(*operand, Expr::BinaryOp { op: BinaryOperator::Gt, .. }));
            }
            other => panic!("expected NOT at top, got {:?}", other),
        }
    }

    #[test]
    fn precedence_unary_minus() {
        // -a * b → (-a) * b
        match parse_expr_ok("-a * b") {
            Expr::BinaryOp { op: BinaryOperator::Mul, left, .. } => {
                assert!(matches!(*left, Expr::UnaryOp { op: UnaryOperator::Minus, .. }));
            }
            other => panic!("expected Mul at top, got {:?}", other),
        }
    }

    #[test]
    fn precedence_comparison_and() {
        // a > 1 AND b < 2 → (a > 1) AND (b < 2)
        match parse_expr_ok("a > 1 AND b < 2") {
            Expr::BinaryOp { op: BinaryOperator::And, left, right, .. } => {
                assert!(matches!(*left, Expr::BinaryOp { op: BinaryOperator::Gt, .. }));
                assert!(matches!(*right, Expr::BinaryOp { op: BinaryOperator::Lt, .. }));
            }
            other => panic!("expected And at top, got {:?}", other),
        }
    }

    #[test]
    fn precedence_add_comparison() {
        // a + 1 > b + 2 → (a + 1) > (b + 2)
        match parse_expr_ok("a + 1 > b + 2") {
            Expr::BinaryOp { op: BinaryOperator::Gt, left, right, .. } => {
                assert!(matches!(*left, Expr::BinaryOp { op: BinaryOperator::Add, .. }));
                assert!(matches!(*right, Expr::BinaryOp { op: BinaryOperator::Add, .. }));
            }
            other => panic!("expected Gt at top, got {:?}", other),
        }
    }

    #[test]
    fn precedence_nested_override() {
        // (a + b) * c → Mul(Nested(Add(a,b)), c)
        match parse_expr_ok("(a + b) * c") {
            Expr::BinaryOp { op: BinaryOperator::Mul, left, .. } => {
                assert!(matches!(*left, Expr::Nested { .. }));
            }
            other => panic!("expected Mul at top, got {:?}", other),
        }
    }

    #[test]
    fn precedence_concat_left_assoc() {
        // a || b || c → (a || b) || c
        match parse_expr_ok("a || b || c") {
            Expr::BinaryOp { op: BinaryOperator::Concat, left, .. } => {
                assert!(matches!(*left, Expr::BinaryOp { op: BinaryOperator::Concat, .. }));
            }
            other => panic!("expected Concat at top, got {:?}", other),
        }
    }

    #[test]
    fn precedence_add_left_assoc() {
        // a + b + c → (a + b) + c
        match parse_expr_ok("a + b + c") {
            Expr::BinaryOp { op: BinaryOperator::Add, left, .. } => {
                assert!(matches!(*left, Expr::BinaryOp { op: BinaryOperator::Add, .. }));
            }
            other => panic!("expected Add at top, got {:?}", other),
        }
    }

    #[test]
    fn precedence_between_with_addition() {
        // x BETWEEN 1 + 2 AND 10 - 3
        match parse_expr_ok("x BETWEEN 1 + 2 AND 10 - 3") {
            Expr::Between { low, high, .. } => {
                assert!(matches!(*low, Expr::BinaryOp { op: BinaryOperator::Add, .. }));
                assert!(matches!(*high, Expr::BinaryOp { op: BinaryOperator::Sub, .. }));
            }
            other => panic!("expected Between, got {:?}", other),
        }
    }

    // =====================================================================
    // Multiple statements
    // =====================================================================

    #[test]
    fn multiple_statements() {
        let stmts = parse_program("SELECT * FROM a; SELECT * FROM b").unwrap();
        assert_eq!(stmts.len(), 2);
        assert!(matches!(stmts[0], Statement::Select(_)));
        assert!(matches!(stmts[1], Statement::Select(_)));
    }

    #[test]
    fn trailing_semicolon() {
        let stmts = parse_program("SELECT * FROM a;").unwrap();
        assert_eq!(stmts.len(), 1);
    }

    #[test]
    fn empty_input() {
        let stmts = parse_program("").unwrap();
        assert_eq!(stmts.len(), 0);
    }

    #[test]
    fn semicolons_only() {
        let stmts = parse_program(";;;").unwrap();
        assert_eq!(stmts.len(), 0);
    }

    #[test]
    fn mixed_statements() {
        let stmts = parse_program(
            "CREATE STREAM s (x INT); SELECT * FROM s; CREATE VIEW v AS SELECT * FROM s"
        ).unwrap();
        assert_eq!(stmts.len(), 3);
        assert!(matches!(stmts[0], Statement::CreateStream(_)));
        assert!(matches!(stmts[1], Statement::Select(_)));
        assert!(matches!(stmts[2], Statement::CreateView(_)));
    }

    // =====================================================================
    // Error cases
    // =====================================================================

    #[test]
    fn error_unexpected_top_level() {
        let err = parse_err("FROM x");
        assert!(err.message.contains("expected CREATE or SELECT"));
    }

    #[test]
    fn error_missing_rparen() {
        let err = parse_expr_err("(a + b");
        assert!(err.message.contains("expected RParen"));
    }

    #[test]
    fn error_missing_when_in_case() {
        // CASE without any WHEN clause: parser tries to parse ELSE as simple-CASE
        // operand but ELSE is not a valid expression, so this triggers an error.
        let err = parse_expr_err("CASE ELSE 1 END");
        assert!(err.message.contains("expected expression"));
    }

    #[test]
    fn error_case_no_when_after_operand() {
        // Simple CASE with operand but no WHEN clauses
        let err = parse_expr_err("CASE x END");
        assert!(err.message.contains("WHEN"));
    }

    #[test]
    fn error_expected_expression() {
        let err = parse_err("SELECT , FROM t");
        assert!(err.message.contains("expected expression"));
    }

    #[test]
    fn error_missing_as_in_cast() {
        let err = parse_expr_err("CAST(x INT)");
        assert!(err.message.contains("expected As"));
    }

    #[test]
    fn error_bad_create() {
        let err = parse_err("CREATE TABLE x ()");
        assert!(err.message.contains("expected STREAM"));
    }

    #[test]
    fn error_has_line_col() {
        let err = parse_err("SELECT\n  ,");
        assert!(err.line > 0);
        assert!(err.col > 0);
    }

    // =====================================================================
    // Span tracking
    // =====================================================================

    #[test]
    fn span_covers_full_statement() {
        let stmt = parse_one("SELECT * FROM t");
        let span = stmt.span();
        assert_eq!(span.start, 0);
        assert!(span.end > 0);
        assert_eq!(span.line, 1);
        assert_eq!(span.col, 1);
    }

    #[test]
    fn span_expr_binary_op() {
        let expr = parse_expr_ok("a + b");
        let span = expr.span();
        // Should span from 'a' (offset 0) to end of 'b' (offset 5)
        assert_eq!(span.start, 0);
        assert_eq!(span.end, 5);
    }
}
