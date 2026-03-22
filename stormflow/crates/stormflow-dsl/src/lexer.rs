use crate::token::{Span, Token, TokenKind};

pub struct Lexer<'a> {
    input: &'a str,
    chars: Vec<char>,
    pos: usize,
    byte_offset: usize,
    line: usize,
    col: usize,
}

impl<'a> Lexer<'a> {
    pub fn new(input: &'a str) -> Self {
        Self {
            input,
            chars: input.chars().collect(),
            pos: 0,
            byte_offset: 0,
            line: 1,
            col: 1,
        }
    }

    /// Tokenize the entire input. Returns all tokens ending with Eof.
    /// Never panics — lexer errors produce Error tokens.
    pub fn tokenize(&mut self) -> Vec<Token> {
        let mut tokens = Vec::new();
        loop {
            let tok = self.next_token();
            let is_eof = tok.kind == TokenKind::Eof;
            tokens.push(tok);
            if is_eof {
                break;
            }
        }
        tokens
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn peek_next(&self) -> Option<char> {
        self.chars.get(self.pos + 1).copied()
    }

    fn advance(&mut self) -> Option<char> {
        let ch = self.chars.get(self.pos).copied()?;
        self.pos += 1;
        self.byte_offset += ch.len_utf8();
        if ch == '\n' {
            self.line += 1;
            self.col = 1;
        } else {
            self.col += 1;
        }
        Some(ch)
    }

    fn skip_whitespace(&mut self) {
        while let Some(ch) = self.peek() {
            if ch.is_ascii_whitespace() {
                self.advance();
            } else {
                break;
            }
        }
    }

    fn skip_line_comment(&mut self) {
        while let Some(ch) = self.advance() {
            if ch == '\n' {
                break;
            }
        }
    }

    fn make_token(&self, kind: TokenKind, start_byte: usize, start_line: usize, start_col: usize) -> Token {
        Token {
            kind,
            lexeme: self.input[start_byte..self.byte_offset].to_string(),
            span: Span {
                start: start_byte,
                end: self.byte_offset,
                line: start_line,
                col: start_col,
            },
        }
    }

    fn next_token(&mut self) -> Token {
        self.skip_whitespace();

        let start_byte = self.byte_offset;
        let start_line = self.line;
        let start_col = self.col;

        let ch = match self.peek() {
            Some(c) => c,
            None => {
                return Token {
                    kind: TokenKind::Eof,
                    lexeme: String::new(),
                    span: Span {
                        start: start_byte,
                        end: start_byte,
                        line: start_line,
                        col: start_col,
                    },
                };
            }
        };

        // Line comment
        if ch == '-' && self.peek_next() == Some('-') {
            self.skip_line_comment();
            return self.next_token();
        }

        // String literal
        if ch == '\'' {
            return self.lex_string(start_byte, start_line, start_col);
        }

        // Number or duration
        if ch.is_ascii_digit() {
            return self.lex_number(start_byte, start_line, start_col);
        }

        // Identifier or keyword
        if ch.is_ascii_alphabetic() || ch == '_' {
            return self.lex_identifier(start_byte, start_line, start_col);
        }

        // Operators and delimiters
        self.advance();
        match ch {
            '+' => self.make_token(TokenKind::Plus, start_byte, start_line, start_col),
            '*' => self.make_token(TokenKind::Star, start_byte, start_line, start_col),
            '/' => self.make_token(TokenKind::Slash, start_byte, start_line, start_col),
            '%' => self.make_token(TokenKind::Percent, start_byte, start_line, start_col),
            '(' => self.make_token(TokenKind::LParen, start_byte, start_line, start_col),
            ')' => self.make_token(TokenKind::RParen, start_byte, start_line, start_col),
            ',' => self.make_token(TokenKind::Comma, start_byte, start_line, start_col),
            ';' => self.make_token(TokenKind::Semicolon, start_byte, start_line, start_col),
            '.' => self.make_token(TokenKind::Dot, start_byte, start_line, start_col),
            '-' => self.make_token(TokenKind::Minus, start_byte, start_line, start_col),
            '=' => self.make_token(TokenKind::Eq, start_byte, start_line, start_col),
            '|' => {
                if self.peek() == Some('|') {
                    self.advance();
                    self.make_token(TokenKind::Concat, start_byte, start_line, start_col)
                } else {
                    self.make_token(TokenKind::Error, start_byte, start_line, start_col)
                }
            }
            '!' => {
                if self.peek() == Some('=') {
                    self.advance();
                    self.make_token(TokenKind::Neq, start_byte, start_line, start_col)
                } else {
                    self.make_token(TokenKind::Error, start_byte, start_line, start_col)
                }
            }
            '<' => {
                if self.peek() == Some('=') {
                    self.advance();
                    self.make_token(TokenKind::LtEq, start_byte, start_line, start_col)
                } else if self.peek() == Some('>') {
                    self.advance();
                    self.make_token(TokenKind::Neq, start_byte, start_line, start_col)
                } else {
                    self.make_token(TokenKind::Lt, start_byte, start_line, start_col)
                }
            }
            '>' => {
                if self.peek() == Some('=') {
                    self.advance();
                    self.make_token(TokenKind::GtEq, start_byte, start_line, start_col)
                } else {
                    self.make_token(TokenKind::Gt, start_byte, start_line, start_col)
                }
            }
            _ => self.make_token(TokenKind::Error, start_byte, start_line, start_col),
        }
    }

    fn lex_string(&mut self, start_byte: usize, start_line: usize, start_col: usize) -> Token {
        self.advance(); // consume opening quote
        loop {
            match self.peek() {
                None => {
                    // Unterminated string — produce error token
                    return self.make_token(TokenKind::Error, start_byte, start_line, start_col);
                }
                Some('\'') => {
                    self.advance();
                    // Check for escaped quote ('')
                    if self.peek() == Some('\'') {
                        self.advance();
                        // continue scanning the string
                    } else {
                        return self.make_token(TokenKind::StringLit, start_byte, start_line, start_col);
                    }
                }
                Some(_) => {
                    self.advance();
                }
            }
        }
    }

    fn lex_number(&mut self, start_byte: usize, start_line: usize, start_col: usize) -> Token {
        // Consume digits and underscores
        while let Some(ch) = self.peek() {
            if ch.is_ascii_digit() || ch == '_' {
                self.advance();
            } else {
                break;
            }
        }

        let mut is_float = false;

        // Check for decimal point (but not `..` or `.identifier`)
        if self.peek() == Some('.') && self.peek_next().map_or(false, |c| c.is_ascii_digit()) {
            is_float = true;
            self.advance(); // consume '.'
            while let Some(ch) = self.peek() {
                if ch.is_ascii_digit() || ch == '_' {
                    self.advance();
                } else {
                    break;
                }
            }
        }

        // Check for scientific notation
        if self.peek() == Some('e') || self.peek() == Some('E') {
            is_float = true;
            self.advance(); // consume 'e'/'E'
            if self.peek() == Some('+') || self.peek() == Some('-') {
                self.advance();
            }
            while let Some(ch) = self.peek() {
                if ch.is_ascii_digit() {
                    self.advance();
                } else {
                    break;
                }
            }
        }

        // Check for duration suffix (only for integer values)
        if !is_float {
            if let Some(ch) = self.peek() {
                if matches!(ch, 's' | 'm' | 'h' | 'd') {
                    // Make sure it's not the start of an identifier
                    let next_after = self.chars.get(self.pos + 1).copied();
                    if !next_after.map_or(false, |c| c.is_ascii_alphanumeric() || c == '_') {
                        self.advance(); // consume duration suffix
                        return self.make_token(TokenKind::DurationLit, start_byte, start_line, start_col);
                    }
                }
            }
        }

        let kind = if is_float { TokenKind::FloatLit } else { TokenKind::IntLit };
        self.make_token(kind, start_byte, start_line, start_col)
    }

    fn lex_identifier(&mut self, start_byte: usize, start_line: usize, start_col: usize) -> Token {
        while let Some(ch) = self.peek() {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                self.advance();
            } else {
                break;
            }
        }

        let lexeme = &self.input[start_byte..self.byte_offset];
        let kind = keyword_kind(lexeme);
        self.make_token(kind, start_byte, start_line, start_col)
    }
}

fn keyword_kind(word: &str) -> TokenKind {
    // Case-insensitive keyword lookup
    match word.to_ascii_uppercase().as_str() {
        "SELECT" => TokenKind::Select,
        "FROM" => TokenKind::From,
        "WHERE" => TokenKind::Where,
        "GROUP" => TokenKind::Group,
        "BY" => TokenKind::By,
        "HAVING" => TokenKind::Having,
        "AS" => TokenKind::As,
        "CREATE" => TokenKind::Create,
        "STREAM" => TokenKind::Stream,
        "VIEW" => TokenKind::View,
        "MATERIALIZED" => TokenKind::Materialized,
        "FUNCTION" => TokenKind::Function,
        "WINDOW" => TokenKind::Window,
        "TUMBLE" => TokenKind::Tumble,
        "HOP" => TokenKind::Hop,
        "SESSION" => TokenKind::Session,
        "EMIT" => TokenKind::Emit,
        "CHANGES" => TokenKind::Changes,
        "FINAL" => TokenKind::Final,
        "EARLY" => TokenKind::Early,
        "LATE" => TokenKind::Late,
        "INTO" => TokenKind::Into,
        "WITH" => TokenKind::With,
        "INNER" => TokenKind::Inner,
        "LEFT" => TokenKind::Left,
        "RIGHT" => TokenKind::Right,
        "FULL" => TokenKind::Full,
        "OUTER" => TokenKind::Outer,
        "JOIN" => TokenKind::Join,
        "ON" => TokenKind::On,
        "AND" => TokenKind::And,
        "OR" => TokenKind::Or,
        "NOT" => TokenKind::Not,
        "IN" => TokenKind::In,
        "BETWEEN" => TokenKind::Between,
        "LIKE" => TokenKind::Like,
        "IS" => TokenKind::Is,
        "NULL" => TokenKind::Null,
        "TRUE" => TokenKind::True,
        "FALSE" => TokenKind::False,
        "CASE" => TokenKind::Case,
        "WHEN" => TokenKind::When,
        "THEN" => TokenKind::Then,
        "ELSE" => TokenKind::Else,
        "END" => TokenKind::End,
        "CAST" => TokenKind::Cast,
        "DISTINCT" => TokenKind::Distinct,
        "INTERVAL" => TokenKind::Interval,
        "RETURNS" => TokenKind::Returns,
        "LANGUAGE" => TokenKind::Language,
        "INT" => TokenKind::Int,
        "FLOAT" => TokenKind::Float,
        "STRING" => TokenKind::StringType,
        "BOOL" => TokenKind::Bool,
        "TIMESTAMP" => TokenKind::Timestamp,
        _ => TokenKind::Ident,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lex(input: &str) -> Vec<Token> {
        Lexer::new(input).tokenize()
    }

    fn kinds(input: &str) -> Vec<TokenKind> {
        lex(input).into_iter().map(|t| t.kind).collect()
    }

    // ── Keyword recognition ──

    #[test]
    fn keyword_select() {
        assert_eq!(kinds("SELECT"), vec![TokenKind::Select, TokenKind::Eof]);
    }

    #[test]
    fn keyword_case_insensitive() {
        assert_eq!(kinds("select"), vec![TokenKind::Select, TokenKind::Eof]);
        assert_eq!(kinds("Select"), vec![TokenKind::Select, TokenKind::Eof]);
        assert_eq!(kinds("sElEcT"), vec![TokenKind::Select, TokenKind::Eof]);
    }

    #[test]
    fn keyword_preserves_case_in_lexeme() {
        let tokens = lex("Select");
        assert_eq!(tokens[0].kind, TokenKind::Select);
        assert_eq!(tokens[0].lexeme, "Select");
    }

    #[test]
    fn keyword_from() {
        assert_eq!(kinds("FROM"), vec![TokenKind::From, TokenKind::Eof]);
    }

    #[test]
    fn keyword_where() {
        assert_eq!(kinds("WHERE"), vec![TokenKind::Where, TokenKind::Eof]);
    }

    #[test]
    fn keyword_group_by() {
        assert_eq!(kinds("GROUP BY"), vec![TokenKind::Group, TokenKind::By, TokenKind::Eof]);
    }

    #[test]
    fn keyword_having() {
        assert_eq!(kinds("HAVING"), vec![TokenKind::Having, TokenKind::Eof]);
    }

    #[test]
    fn keyword_create_stream() {
        assert_eq!(
            kinds("CREATE STREAM"),
            vec![TokenKind::Create, TokenKind::Stream, TokenKind::Eof]
        );
    }

    #[test]
    fn keyword_create_view() {
        assert_eq!(
            kinds("CREATE VIEW"),
            vec![TokenKind::Create, TokenKind::View, TokenKind::Eof]
        );
    }

    #[test]
    fn keyword_window_tumble() {
        assert_eq!(
            kinds("WINDOW TUMBLE"),
            vec![TokenKind::Window, TokenKind::Tumble, TokenKind::Eof]
        );
    }

    #[test]
    fn keyword_hop_session() {
        assert_eq!(
            kinds("HOP SESSION"),
            vec![TokenKind::Hop, TokenKind::Session, TokenKind::Eof]
        );
    }

    #[test]
    fn keyword_emit_changes_final_early_late() {
        assert_eq!(
            kinds("EMIT CHANGES FINAL EARLY LATE"),
            vec![
                TokenKind::Emit, TokenKind::Changes, TokenKind::Final,
                TokenKind::Early, TokenKind::Late, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn keyword_join_variants() {
        assert_eq!(
            kinds("INNER LEFT RIGHT FULL OUTER JOIN ON"),
            vec![
                TokenKind::Inner, TokenKind::Left, TokenKind::Right,
                TokenKind::Full, TokenKind::Outer, TokenKind::Join,
                TokenKind::On, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn keyword_logical_operators() {
        assert_eq!(
            kinds("AND OR NOT"),
            vec![TokenKind::And, TokenKind::Or, TokenKind::Not, TokenKind::Eof]
        );
    }

    #[test]
    fn keyword_predicates() {
        assert_eq!(
            kinds("IN BETWEEN LIKE IS NULL"),
            vec![
                TokenKind::In, TokenKind::Between, TokenKind::Like,
                TokenKind::Is, TokenKind::Null, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn keyword_case_when_then_else_end() {
        assert_eq!(
            kinds("CASE WHEN THEN ELSE END"),
            vec![
                TokenKind::Case, TokenKind::When, TokenKind::Then,
                TokenKind::Else, TokenKind::End, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn keyword_cast_distinct() {
        assert_eq!(
            kinds("CAST DISTINCT"),
            vec![TokenKind::Cast, TokenKind::Distinct, TokenKind::Eof]
        );
    }

    #[test]
    fn keyword_type_keywords() {
        assert_eq!(
            kinds("INT FLOAT STRING BOOL TIMESTAMP"),
            vec![
                TokenKind::Int, TokenKind::Float, TokenKind::StringType,
                TokenKind::Bool, TokenKind::Timestamp, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn keyword_misc() {
        assert_eq!(
            kinds("AS INTO WITH MATERIALIZED FUNCTION INTERVAL RETURNS LANGUAGE TRUE FALSE"),
            vec![
                TokenKind::As, TokenKind::Into, TokenKind::With,
                TokenKind::Materialized, TokenKind::Function,
                TokenKind::Interval, TokenKind::Returns, TokenKind::Language,
                TokenKind::True, TokenKind::False, TokenKind::Eof,
            ]
        );
    }

    // ── Integer literals ──

    #[test]
    fn int_simple() {
        let tokens = lex("42");
        assert_eq!(tokens[0].kind, TokenKind::IntLit);
        assert_eq!(tokens[0].lexeme, "42");
    }

    #[test]
    fn int_with_underscores() {
        let tokens = lex("1_000");
        assert_eq!(tokens[0].kind, TokenKind::IntLit);
        assert_eq!(tokens[0].lexeme, "1_000");
    }

    #[test]
    fn int_zero() {
        let tokens = lex("0");
        assert_eq!(tokens[0].kind, TokenKind::IntLit);
        assert_eq!(tokens[0].lexeme, "0");
    }

    // ── Float literals ──

    #[test]
    fn float_simple() {
        let tokens = lex("3.14");
        assert_eq!(tokens[0].kind, TokenKind::FloatLit);
        assert_eq!(tokens[0].lexeme, "3.14");
    }

    #[test]
    fn float_scientific() {
        let tokens = lex("1e10");
        assert_eq!(tokens[0].kind, TokenKind::FloatLit);
        assert_eq!(tokens[0].lexeme, "1e10");
    }

    #[test]
    fn float_scientific_negative_exponent() {
        let tokens = lex("2.5e-3");
        assert_eq!(tokens[0].kind, TokenKind::FloatLit);
        assert_eq!(tokens[0].lexeme, "2.5e-3");
    }

    #[test]
    fn float_with_underscores() {
        let tokens = lex("1_000.5");
        assert_eq!(tokens[0].kind, TokenKind::FloatLit);
        assert_eq!(tokens[0].lexeme, "1_000.5");
    }

    // ── String literals ──

    #[test]
    fn string_simple() {
        let tokens = lex("'hello'");
        assert_eq!(tokens[0].kind, TokenKind::StringLit);
        assert_eq!(tokens[0].lexeme, "'hello'");
    }

    #[test]
    fn string_escaped_quote() {
        let tokens = lex("'it''s'");
        assert_eq!(tokens[0].kind, TokenKind::StringLit);
        assert_eq!(tokens[0].lexeme, "'it''s'");
    }

    #[test]
    fn string_empty() {
        let tokens = lex("''");
        assert_eq!(tokens[0].kind, TokenKind::StringLit);
        assert_eq!(tokens[0].lexeme, "''");
    }

    #[test]
    fn string_unterminated() {
        let tokens = lex("'hello");
        assert_eq!(tokens[0].kind, TokenKind::Error);
    }

    // ── Duration literals ──

    #[test]
    fn duration_seconds() {
        let tokens = lex("5s");
        assert_eq!(tokens[0].kind, TokenKind::DurationLit);
        assert_eq!(tokens[0].lexeme, "5s");
    }

    #[test]
    fn duration_minutes() {
        let tokens = lex("30m");
        assert_eq!(tokens[0].kind, TokenKind::DurationLit);
        assert_eq!(tokens[0].lexeme, "30m");
    }

    #[test]
    fn duration_hours() {
        let tokens = lex("2h");
        assert_eq!(tokens[0].kind, TokenKind::DurationLit);
        assert_eq!(tokens[0].lexeme, "2h");
    }

    #[test]
    fn duration_days() {
        let tokens = lex("1d");
        assert_eq!(tokens[0].kind, TokenKind::DurationLit);
        assert_eq!(tokens[0].lexeme, "1d");
    }

    // ── Operators ──

    #[test]
    fn operator_eq() {
        assert_eq!(kinds("="), vec![TokenKind::Eq, TokenKind::Eof]);
    }

    #[test]
    fn operator_neq_bang() {
        assert_eq!(kinds("!="), vec![TokenKind::Neq, TokenKind::Eof]);
    }

    #[test]
    fn operator_neq_diamond() {
        assert_eq!(kinds("<>"), vec![TokenKind::Neq, TokenKind::Eof]);
    }

    #[test]
    fn operator_lt_gt() {
        assert_eq!(kinds("< >"), vec![TokenKind::Lt, TokenKind::Gt, TokenKind::Eof]);
    }

    #[test]
    fn operator_lteq_gteq() {
        assert_eq!(kinds("<= >="), vec![TokenKind::LtEq, TokenKind::GtEq, TokenKind::Eof]);
    }

    #[test]
    fn operator_concat() {
        assert_eq!(kinds("||"), vec![TokenKind::Concat, TokenKind::Eof]);
    }

    #[test]
    fn operator_arithmetic() {
        assert_eq!(
            kinds("+ - * / %"),
            vec![
                TokenKind::Plus, TokenKind::Minus, TokenKind::Star,
                TokenKind::Slash, TokenKind::Percent, TokenKind::Eof,
            ]
        );
    }

    // ── Delimiters ──

    #[test]
    fn delimiters() {
        assert_eq!(
            kinds("( ) , ; ."),
            vec![
                TokenKind::LParen, TokenKind::RParen, TokenKind::Comma,
                TokenKind::Semicolon, TokenKind::Dot, TokenKind::Eof,
            ]
        );
    }

    // ── Identifiers ──

    #[test]
    fn ident_simple() {
        let tokens = lex("foo");
        assert_eq!(tokens[0].kind, TokenKind::Ident);
        assert_eq!(tokens[0].lexeme, "foo");
    }

    #[test]
    fn ident_underscore_prefix() {
        let tokens = lex("_bar");
        assert_eq!(tokens[0].kind, TokenKind::Ident);
        assert_eq!(tokens[0].lexeme, "_bar");
    }

    #[test]
    fn ident_camel_case() {
        let tokens = lex("camelCase");
        assert_eq!(tokens[0].kind, TokenKind::Ident);
        assert_eq!(tokens[0].lexeme, "camelCase");
    }

    #[test]
    fn ident_with_digits() {
        let tokens = lex("table_123");
        assert_eq!(tokens[0].kind, TokenKind::Ident);
        assert_eq!(tokens[0].lexeme, "table_123");
    }

    // ── Comments ──

    #[test]
    fn line_comment_skipped() {
        let tokens = lex("-- this is ignored\nSELECT");
        assert_eq!(tokens[0].kind, TokenKind::Select);
        assert_eq!(tokens[0].lexeme, "SELECT");
    }

    #[test]
    fn line_comment_at_end() {
        assert_eq!(kinds("SELECT -- trailing comment"), vec![TokenKind::Select, TokenKind::Eof]);
    }

    // ── Error tokens ──

    #[test]
    fn error_at_sign() {
        let tokens = lex("@");
        assert_eq!(tokens[0].kind, TokenKind::Error);
        assert_eq!(tokens[0].lexeme, "@");
    }

    #[test]
    fn error_hash() {
        let tokens = lex("#");
        assert_eq!(tokens[0].kind, TokenKind::Error);
        assert_eq!(tokens[0].lexeme, "#");
    }

    #[test]
    fn error_dollar() {
        let tokens = lex("$");
        assert_eq!(tokens[0].kind, TokenKind::Error);
        assert_eq!(tokens[0].lexeme, "$");
    }

    #[test]
    fn error_recovery_continues() {
        let tokens = lex("@ SELECT");
        assert_eq!(tokens[0].kind, TokenKind::Error);
        assert_eq!(tokens[1].kind, TokenKind::Select);
    }

    // ── Multi-token SQL statements ──

    #[test]
    fn select_star_from() {
        assert_eq!(
            kinds("SELECT * FROM clicks"),
            vec![
                TokenKind::Select, TokenKind::Star, TokenKind::From,
                TokenKind::Ident, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn create_stream_statement() {
        let input = "CREATE STREAM clicks (user_id STRING NOT NULL)";
        assert_eq!(
            kinds(input),
            vec![
                TokenKind::Create, TokenKind::Stream, TokenKind::Ident,
                TokenKind::LParen, TokenKind::Ident, TokenKind::StringType,
                TokenKind::Not, TokenKind::Null, TokenKind::RParen,
                TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn select_with_aggregates() {
        let input = "SELECT page_url, COUNT(*) AS view_count FROM clicks GROUP BY page_url";
        assert_eq!(
            kinds(input),
            vec![
                TokenKind::Select, TokenKind::Ident, TokenKind::Comma,
                TokenKind::Ident, TokenKind::LParen, TokenKind::Star,
                TokenKind::RParen, TokenKind::As, TokenKind::Ident,
                TokenKind::From, TokenKind::Ident, TokenKind::Group,
                TokenKind::By, TokenKind::Ident, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn window_tumble_with_duration() {
        let input = "WINDOW TUMBLE(event_time, 5m)";
        assert_eq!(
            kinds(input),
            vec![
                TokenKind::Window, TokenKind::Tumble, TokenKind::LParen,
                TokenKind::Ident, TokenKind::Comma, TokenKind::DurationLit,
                TokenKind::RParen, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn having_with_comparison() {
        let input = "HAVING COUNT(*) > 10";
        assert_eq!(
            kinds(input),
            vec![
                TokenKind::Having, TokenKind::Ident, TokenKind::LParen,
                TokenKind::Star, TokenKind::RParen, TokenKind::Gt,
                TokenKind::IntLit, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn with_clause() {
        let input = "WITH (connector = 'tcp', port = '9001')";
        assert_eq!(
            kinds(input),
            vec![
                TokenKind::With, TokenKind::LParen, TokenKind::Ident,
                TokenKind::Eq, TokenKind::StringLit, TokenKind::Comma,
                TokenKind::Ident, TokenKind::Eq, TokenKind::StringLit,
                TokenKind::RParen, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn join_clause() {
        let input = "INNER JOIN user_sessions ON clicks.session_id = user_sessions.session_id";
        assert_eq!(
            kinds(input),
            vec![
                TokenKind::Inner, TokenKind::Join, TokenKind::Ident,
                TokenKind::On, TokenKind::Ident, TokenKind::Dot,
                TokenKind::Ident, TokenKind::Eq, TokenKind::Ident,
                TokenKind::Dot, TokenKind::Ident, TokenKind::Eof,
            ]
        );
    }

    #[test]
    fn cast_expression() {
        let input = "CAST(duration_ms AS FLOAT)";
        assert_eq!(
            kinds(input),
            vec![
                TokenKind::Cast, TokenKind::LParen, TokenKind::Ident,
                TokenKind::As, TokenKind::Float, TokenKind::RParen,
                TokenKind::Eof,
            ]
        );
    }

    // ── Span accuracy ──

    #[test]
    fn span_single_token() {
        let tokens = lex("SELECT");
        assert_eq!(tokens[0].span, Span { start: 0, end: 6, line: 1, col: 1 });
    }

    #[test]
    fn span_second_token() {
        let tokens = lex("SELECT *");
        assert_eq!(tokens[1].span, Span { start: 7, end: 8, line: 1, col: 8 });
    }

    #[test]
    fn span_multiline() {
        let tokens = lex("SELECT\n  *");
        assert_eq!(tokens[0].span, Span { start: 0, end: 6, line: 1, col: 1 });
        assert_eq!(tokens[1].span, Span { start: 9, end: 10, line: 2, col: 3 });
    }

    #[test]
    fn span_multiline_complex() {
        let input = "SELECT\n  page_url,\n  COUNT(*)";
        let tokens = lex(input);
        // "SELECT" at line 1
        assert_eq!(tokens[0].span.line, 1);
        assert_eq!(tokens[0].span.col, 1);
        // "page_url" at line 2
        assert_eq!(tokens[1].span.line, 2);
        assert_eq!(tokens[1].span.col, 3);
        // "," at line 2
        assert_eq!(tokens[2].span.line, 2);
        // "COUNT" (Ident) at line 3
        assert_eq!(tokens[3].span.line, 3);
        assert_eq!(tokens[3].span.col, 3);
    }

    #[test]
    fn eof_span() {
        let tokens = lex("x");
        let eof = tokens.last().unwrap();
        assert_eq!(eof.kind, TokenKind::Eof);
        assert_eq!(eof.span.start, 1);
        assert_eq!(eof.span.end, 1);
    }

    // ── Edge cases ──

    #[test]
    fn empty_input() {
        let tokens = lex("");
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].kind, TokenKind::Eof);
    }

    #[test]
    fn whitespace_only() {
        let tokens = lex("   \t\n  ");
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].kind, TokenKind::Eof);
    }

    #[test]
    fn single_pipe_is_error() {
        assert_eq!(kinds("|"), vec![TokenKind::Error, TokenKind::Eof]);
    }

    #[test]
    fn bang_alone_is_error() {
        assert_eq!(kinds("!"), vec![TokenKind::Error, TokenKind::Eof]);
    }

    #[test]
    fn duration_not_confused_with_ident() {
        // "5seconds" — 's' is followed by more alpha chars, so not a duration
        let tokens = lex("5seconds");
        assert_eq!(tokens[0].kind, TokenKind::IntLit);
        assert_eq!(tokens[0].lexeme, "5");
        assert_eq!(tokens[1].kind, TokenKind::Ident);
        assert_eq!(tokens[1].lexeme, "seconds");
    }

    #[test]
    fn idempotent() {
        let input = "SELECT x, COUNT(*) FROM t WHERE y > 5s";
        let a = lex(input);
        let b = lex(input);
        assert_eq!(a, b);
    }

    #[test]
    fn minus_vs_comment() {
        // Single minus is Minus, double dash is comment
        assert_eq!(
            kinds("a - b -- comment"),
            vec![TokenKind::Ident, TokenKind::Minus, TokenKind::Ident, TokenKind::Eof]
        );
    }

    #[test]
    fn consecutive_strings() {
        let tokens = lex("'a' 'b'");
        assert_eq!(tokens[0].kind, TokenKind::StringLit);
        assert_eq!(tokens[0].lexeme, "'a'");
        assert_eq!(tokens[1].kind, TokenKind::StringLit);
        assert_eq!(tokens[1].lexeme, "'b'");
    }

    #[test]
    fn float_no_trailing_digits_after_dot_is_int_then_dot() {
        // "42.abc" -> IntLit(42), Dot, Ident(abc)
        let tokens = lex("42.abc");
        assert_eq!(tokens[0].kind, TokenKind::IntLit);
        assert_eq!(tokens[0].lexeme, "42");
        assert_eq!(tokens[1].kind, TokenKind::Dot);
        assert_eq!(tokens[2].kind, TokenKind::Ident);
    }
}
