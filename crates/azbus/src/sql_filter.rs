//! Bounded Azure Service Bus SQL-92 filter and rule action parser/evaluator (ADR-0008).

use crate::wire::{NewMessage, PropertyValue};
use std::fmt;

/// Hard maximum AST recursion depth (prevents stack overflow on adversarial expressions).
pub const MAX_PARSE_DEPTH: usize = 32;

/// Hard maximum expression evaluation steps per message.
pub const MAX_EVAL_STEPS: usize = 1024;

/// SQL-92 parse or evaluation error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqlError {
    Syntax(String),
    DepthLimitExceeded,
    StepLimitExceeded,
    TypeMismatch(String),
    DivisionByZero,
    UnsupportedProperty(String),
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Syntax(msg) => write!(f, "SQL syntax error: {msg}"),
            Self::DepthLimitExceeded => f.write_str("SQL expression nesting depth limit exceeded"),
            Self::StepLimitExceeded => f.write_str("SQL expression evaluation step limit exceeded"),
            Self::TypeMismatch(msg) => write!(f, "SQL type mismatch: {msg}"),
            Self::DivisionByZero => f.write_str("SQL division by zero"),
            Self::UnsupportedProperty(p) => write!(f, "unsupported writable property `{p}`"),
        }
    }
}

impl std::error::Error for SqlError {}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    LParen,
    RParen,
    Comma,
    Semi,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    And,
    Or,
    Not,
    Is,
    Null,
    True,
    False,
    In,
    Like,
    Escape,
    Exists,
    Set,
    Remove,
}

fn tokenize(input: &str) -> Result<Vec<Token>, SqlError> {
    let bytes = input.as_bytes();
    let mut i = 0;
    let mut tokens = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        match b {
            b'(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            b')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            b',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            b';' => {
                tokens.push(Token::Semi);
                i += 1;
            }
            b'+' => {
                tokens.push(Token::Plus);
                i += 1;
            }
            b'-' => {
                tokens.push(Token::Minus);
                i += 1;
            }
            b'*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            b'/' => {
                tokens.push(Token::Slash);
                i += 1;
            }
            b'%' => {
                tokens.push(Token::Percent);
                i += 1;
            }
            b'=' => {
                tokens.push(Token::Eq);
                i += 1;
            }
            b'!' if bytes.get(i + 1) == Some(&b'=') => {
                tokens.push(Token::Ne);
                i += 2;
            }
            b'<' => match bytes.get(i + 1) {
                Some(b'=') => {
                    tokens.push(Token::Le);
                    i += 2;
                }
                Some(b'>') => {
                    tokens.push(Token::Ne);
                    i += 2;
                }
                _ => {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            },
            b'>' => {
                if bytes.get(i + 1) == Some(&b'=') {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            b'\'' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            s.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = input[i..]
                            .chars()
                            .next()
                            .ok_or_else(|| SqlError::Syntax("invalid UTF-8".to_owned()))?;
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return Err(SqlError::Syntax("unterminated string literal".to_owned()));
                }
                tokens.push(Token::Str(s));
            }
            b'0'..=b'9' => {
                let start = i;
                let mut is_float = false;
                while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                    if bytes[i] == b'.' {
                        if is_float {
                            break;
                        }
                        is_float = true;
                    }
                    i += 1;
                }
                let slice = &input[start..i];
                if is_float {
                    let v = slice
                        .parse::<f64>()
                        .map_err(|_| SqlError::Syntax(format!("invalid float `{slice}`")))?;
                    tokens.push(Token::Float(v));
                } else {
                    let v = slice
                        .parse::<i64>()
                        .map_err(|_| SqlError::Syntax(format!("invalid integer `{slice}`")))?;
                    tokens.push(Token::Int(v));
                }
            }
            b'[' => {
                // Bracketed identifier e.g. [user].[my-prop] or [my.prop]
                let ident = read_dotted_ident(input, &mut i)?;
                tokens.push(Token::Ident(ident));
            }
            c if c.is_ascii_alphabetic() || c == b'_' || c == b'@' => {
                let ident = read_dotted_ident(input, &mut i)?;
                let tok = match ident.to_ascii_uppercase().as_str() {
                    "AND" => Token::And,
                    "OR" => Token::Or,
                    "NOT" => Token::Not,
                    "IS" => Token::Is,
                    "NULL" => Token::Null,
                    "TRUE" => Token::True,
                    "FALSE" => Token::False,
                    "IN" => Token::In,
                    "LIKE" => Token::Like,
                    "ESCAPE" => Token::Escape,
                    "EXISTS" => Token::Exists,
                    "SET" => Token::Set,
                    "REMOVE" => Token::Remove,
                    _ => Token::Ident(ident),
                };
                tokens.push(tok);
            }
            other => {
                return Err(SqlError::Syntax(format!(
                    "unexpected character `{}`",
                    other as char
                )));
            }
        }
    }
    Ok(tokens)
}

fn read_dotted_ident(input: &str, i: &mut usize) -> Result<String, SqlError> {
    let bytes = input.as_bytes();
    let mut parts = Vec::new();
    loop {
        if bytes.get(*i) == Some(&b'[') {
            *i += 1;
            let start = *i;
            while *i < bytes.len() && bytes[*i] != b']' {
                *i += 1;
            }
            if bytes.get(*i) != Some(&b']') {
                return Err(SqlError::Syntax(
                    "unterminated bracketed identifier".to_owned(),
                ));
            }
            parts.push(input[start..*i].to_owned());
            *i += 1;
        } else {
            let start = *i;
            while *i < bytes.len()
                && (bytes[*i].is_ascii_alphanumeric() || matches!(bytes[*i], b'_' | b'@' | b'-'))
            {
                *i += 1;
            }
            if *i == start {
                return Err(SqlError::Syntax("expected identifier segment".to_owned()));
            }
            parts.push(input[start..*i].to_owned());
        }
        if bytes.get(*i) == Some(&b'.') {
            *i += 1;
        } else {
            break;
        }
    }
    Ok(parts.join("."))
}

/// Parsed SQL-92 expression AST.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Ident(String),
    Not(Box<Expr>),
    Neg(Box<Expr>),
    Exists(String),
    IsNull {
        expr: Box<Expr>,
        negated: bool,
    },
    InList {
        expr: Box<Expr>,
        items: Vec<Expr>,
        negated: bool,
    },
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape: Option<char>,
        negated: bool,
    },
    Binary {
        op: BinOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

/// Parsed SQL-92 rule action statement.
#[derive(Debug, Clone, PartialEq)]
pub enum ActionStmt {
    Set { target: String, value: Expr },
    Remove { target: String },
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Self {
        Self { tokens, pos: 0 }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let tok = self.tokens.get(self.pos).cloned();
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn parse_or(&mut self, depth: usize) -> Result<Expr, SqlError> {
        check_depth(depth)?;
        let mut left = self.parse_and(depth + 1)?;
        while matches!(self.peek(), Some(Token::Or)) {
            self.next();
            let right = self.parse_and(depth + 1)?;
            left = Expr::Binary {
                op: BinOp::Or,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self, depth: usize) -> Result<Expr, SqlError> {
        check_depth(depth)?;
        let mut left = self.parse_not(depth + 1)?;
        while matches!(self.peek(), Some(Token::And)) {
            self.next();
            let right = self.parse_not(depth + 1)?;
            left = Expr::Binary {
                op: BinOp::And,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_not(&mut self, depth: usize) -> Result<Expr, SqlError> {
        check_depth(depth)?;
        if matches!(self.peek(), Some(Token::Not)) {
            self.next();
            return Ok(Expr::Not(Box::new(self.parse_not(depth + 1)?)));
        }
        self.parse_predicate(depth + 1)
    }

    fn parse_predicate(&mut self, depth: usize) -> Result<Expr, SqlError> {
        check_depth(depth)?;
        let left = self.parse_add(depth + 1)?;
        match self.peek() {
            Some(Token::Is) => {
                self.next();
                let negated = if matches!(self.peek(), Some(Token::Not)) {
                    self.next();
                    true
                } else {
                    false
                };
                if !matches!(self.next(), Some(Token::Null)) {
                    return Err(SqlError::Syntax("expected NULL after IS".to_owned()));
                }
                Ok(Expr::IsNull {
                    expr: Box::new(left),
                    negated,
                })
            }
            Some(Token::Not) => {
                self.next();
                match self.peek() {
                    Some(Token::In) => self.parse_in(left, true, depth + 1),
                    Some(Token::Like) => self.parse_like(left, true, depth + 1),
                    _ => Err(SqlError::Syntax("expected IN or LIKE after NOT".to_owned())),
                }
            }
            Some(Token::In) => self.parse_in(left, false, depth + 1),
            Some(Token::Like) => self.parse_like(left, false, depth + 1),
            Some(Token::Eq | Token::Ne | Token::Lt | Token::Le | Token::Gt | Token::Ge) => {
                let op = match self.next() {
                    Some(Token::Eq) => BinOp::Eq,
                    Some(Token::Ne) => BinOp::Ne,
                    Some(Token::Lt) => BinOp::Lt,
                    Some(Token::Le) => BinOp::Le,
                    Some(Token::Gt) => BinOp::Gt,
                    Some(Token::Ge) => BinOp::Ge,
                    _ => unreachable!(),
                };
                let right = self.parse_add(depth + 1)?;
                Ok(Expr::Binary {
                    op,
                    left: Box::new(left),
                    right: Box::new(right),
                })
            }
            _ => Ok(left),
        }
    }

    fn parse_in(&mut self, expr: Expr, negated: bool, depth: usize) -> Result<Expr, SqlError> {
        self.next(); // consume IN
        if !matches!(self.next(), Some(Token::LParen)) {
            return Err(SqlError::Syntax("expected `(` after IN".to_owned()));
        }
        let mut items = Vec::new();
        if !matches!(self.peek(), Some(Token::RParen)) {
            loop {
                items.push(self.parse_or(depth + 1)?);
                if matches!(self.peek(), Some(Token::Comma)) {
                    self.next();
                } else {
                    break;
                }
            }
        }
        if !matches!(self.next(), Some(Token::RParen)) {
            return Err(SqlError::Syntax("expected `)` closing IN list".to_owned()));
        }
        Ok(Expr::InList {
            expr: Box::new(expr),
            items,
            negated,
        })
    }

    fn parse_like(&mut self, expr: Expr, negated: bool, depth: usize) -> Result<Expr, SqlError> {
        self.next(); // consume LIKE
        let pattern = self.parse_add(depth + 1)?;
        let escape = if matches!(self.peek(), Some(Token::Escape)) {
            self.next();
            match self.next() {
                Some(Token::Str(s)) if s.chars().count() == 1 => s.chars().next(),
                _ => {
                    return Err(SqlError::Syntax(
                        "ESCAPE requires a single-character string literal".to_owned(),
                    ));
                }
            }
        } else {
            None
        };
        Ok(Expr::Like {
            expr: Box::new(expr),
            pattern: Box::new(pattern),
            escape,
            negated,
        })
    }

    fn parse_add(&mut self, depth: usize) -> Result<Expr, SqlError> {
        check_depth(depth)?;
        let mut left = self.parse_mul(depth + 1)?;
        while matches!(self.peek(), Some(Token::Plus | Token::Minus)) {
            let op = match self.next() {
                Some(Token::Plus) => BinOp::Add,
                Some(Token::Minus) => BinOp::Sub,
                _ => unreachable!(),
            };
            let right = self.parse_mul(depth + 1)?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_mul(&mut self, depth: usize) -> Result<Expr, SqlError> {
        check_depth(depth)?;
        let mut left = self.parse_unary(depth + 1)?;
        while matches!(
            self.peek(),
            Some(Token::Star | Token::Slash | Token::Percent)
        ) {
            let op = match self.next() {
                Some(Token::Star) => BinOp::Mul,
                Some(Token::Slash) => BinOp::Div,
                Some(Token::Percent) => BinOp::Mod,
                _ => unreachable!(),
            };
            let right = self.parse_unary(depth + 1)?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary(&mut self, depth: usize) -> Result<Expr, SqlError> {
        check_depth(depth)?;
        match self.peek() {
            Some(Token::Minus) => {
                self.next();
                Ok(Expr::Neg(Box::new(self.parse_unary(depth + 1)?)))
            }
            Some(Token::Plus) => {
                self.next();
                self.parse_unary(depth + 1)
            }
            _ => self.parse_primary(depth + 1),
        }
    }

    fn parse_primary(&mut self, depth: usize) -> Result<Expr, SqlError> {
        check_depth(depth)?;
        match self.next() {
            Some(Token::Null) => Ok(Expr::Null),
            Some(Token::True) => Ok(Expr::Bool(true)),
            Some(Token::False) => Ok(Expr::Bool(false)),
            Some(Token::Int(v)) => Ok(Expr::Int(v)),
            Some(Token::Float(v)) => Ok(Expr::Float(v)),
            Some(Token::Str(s)) => Ok(Expr::Str(s)),
            Some(Token::Ident(name)) => Ok(Expr::Ident(name)),
            Some(Token::Exists) => {
                if !matches!(self.next(), Some(Token::LParen)) {
                    return Err(SqlError::Syntax("expected `(` after EXISTS".to_owned()));
                }
                let Some(Token::Ident(name)) = self.next() else {
                    return Err(SqlError::Syntax(
                        "expected property name inside EXISTS".to_owned(),
                    ));
                };
                if !matches!(self.next(), Some(Token::RParen)) {
                    return Err(SqlError::Syntax("expected `)` after EXISTS".to_owned()));
                }
                Ok(Expr::Exists(name))
            }
            Some(Token::LParen) => {
                let inner = self.parse_or(depth + 1)?;
                if !matches!(self.next(), Some(Token::RParen)) {
                    return Err(SqlError::Syntax("missing closing `)`".to_owned()));
                }
                Ok(inner)
            }
            other => Err(SqlError::Syntax(format!(
                "unexpected token in expression: {other:?}"
            ))),
        }
    }
}

fn check_depth(depth: usize) -> Result<(), SqlError> {
    if depth >= MAX_PARSE_DEPTH {
        Err(SqlError::DepthLimitExceeded)
    } else {
        Ok(())
    }
}

/// Parses an Azure Service Bus SQL-92 filter expression.
///
/// # Errors
///
/// Returns [`SqlError`] on syntax errors or exceeded parse depth.
pub fn parse_sql_filter(input: &str) -> Result<Expr, SqlError> {
    let tokens = tokenize(input)?;
    if tokens.is_empty() {
        return Err(SqlError::Syntax("empty SQL filter expression".to_owned()));
    }
    let mut parser = Parser::new(tokens);
    let expr = parser.parse_or(0)?;
    if parser.peek().is_some() {
        return Err(SqlError::Syntax("unexpected trailing tokens".to_owned()));
    }
    Ok(expr)
}

/// Parses an Azure Service Bus SQL-92 rule action (`SET ...`, `REMOVE ...`).
///
/// # Errors
///
/// Returns [`SqlError`] on syntax errors or exceeded parse depth.
pub fn parse_sql_action(input: &str) -> Result<Vec<ActionStmt>, SqlError> {
    let tokens = tokenize(input)?;
    let mut parser = Parser::new(tokens);
    let mut stmts = Vec::new();
    while let Some(tok) = parser.peek() {
        match tok {
            Token::Semi | Token::Comma => {
                parser.next();
            }
            Token::Set => {
                parser.next();
                let Some(Token::Ident(target)) = parser.next() else {
                    return Err(SqlError::Syntax(
                        "expected property name after SET".to_owned(),
                    ));
                };
                if !matches!(parser.next(), Some(Token::Eq)) {
                    return Err(SqlError::Syntax("expected `=` in SET statement".to_owned()));
                }
                let value = parser.parse_or(0)?;
                stmts.push(ActionStmt::Set { target, value });
            }
            Token::Remove => {
                parser.next();
                let Some(Token::Ident(target)) = parser.next() else {
                    return Err(SqlError::Syntax(
                        "expected property name after REMOVE".to_owned(),
                    ));
                };
                stmts.push(ActionStmt::Remove { target });
            }
            other => {
                return Err(SqlError::Syntax(format!(
                    "expected SET or REMOVE in rule action, got {other:?}"
                )));
            }
        }
    }
    Ok(stmts)
}

#[derive(Debug, Clone, PartialEq)]
enum EvalVal {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

/// Evaluates a parsed SQL-92 filter expression against `msg`.
///
/// # Errors
///
/// Returns [`SqlError`] on step-limit overflow, division by zero, or invalid types.
pub fn eval_sql_filter(expr: &Expr, msg: &NewMessage) -> Result<bool, SqlError> {
    let mut steps = 0usize;
    match eval_expr(expr, msg, &mut steps)? {
        EvalVal::Bool(b) => Ok(b),
        EvalVal::Null => Ok(false),
        other => Err(SqlError::TypeMismatch(format!(
            "filter expression must evaluate to boolean, got {other:?}"
        ))),
    }
}

/// Applies parsed SQL-92 rule action statements to `msg` in place.
///
/// # Errors
///
/// Returns [`SqlError`] if an expression fails or targets an unsupported system property.
pub fn apply_sql_action(stmts: &[ActionStmt], msg: &mut NewMessage) -> Result<(), SqlError> {
    let mut steps = 0usize;
    for stmt in stmts {
        match stmt {
            ActionStmt::Set { target, value } => {
                let val = eval_expr(value, msg, &mut steps)?;
                set_property(msg, target, val)?;
            }
            ActionStmt::Remove { target } => {
                let key = strip_user_prefix(target);
                msg.application_properties.remove(key);
            }
        }
    }
    Ok(())
}

fn eval_expr(expr: &Expr, msg: &NewMessage, steps: &mut usize) -> Result<EvalVal, SqlError> {
    *steps += 1;
    if *steps > MAX_EVAL_STEPS {
        return Err(SqlError::StepLimitExceeded);
    }
    match expr {
        Expr::Null => Ok(EvalVal::Null),
        Expr::Bool(b) => Ok(EvalVal::Bool(*b)),
        Expr::Int(v) => Ok(EvalVal::Int(*v)),
        Expr::Float(v) => Ok(EvalVal::Float(*v)),
        Expr::Str(s) => Ok(EvalVal::Str(s.clone())),
        Expr::Ident(name) => Ok(lookup_property(msg, name)),
        Expr::Exists(name) => Ok(EvalVal::Bool(!matches!(
            lookup_property(msg, name),
            EvalVal::Null
        ))),
        Expr::IsNull { expr, negated } => {
            let is_null = matches!(eval_expr(expr, msg, steps)?, EvalVal::Null);
            Ok(EvalVal::Bool(if *negated { !is_null } else { is_null }))
        }
        Expr::Not(inner) => match eval_expr(inner, msg, steps)? {
            EvalVal::Bool(b) => Ok(EvalVal::Bool(!b)),
            EvalVal::Null => Ok(EvalVal::Null),
            other => Err(SqlError::TypeMismatch(format!(
                "NOT requires boolean, got {other:?}"
            ))),
        },
        Expr::Neg(inner) => match eval_expr(inner, msg, steps)? {
            EvalVal::Int(v) => Ok(EvalVal::Int(v.saturating_neg())),
            EvalVal::Float(v) => Ok(EvalVal::Float(-v)),
            EvalVal::Null => Ok(EvalVal::Null),
            other => Err(SqlError::TypeMismatch(format!(
                "unary `-` requires number, got {other:?}"
            ))),
        },
        Expr::InList {
            expr,
            items,
            negated,
        } => {
            let lhs = eval_expr(expr, msg, steps)?;
            if matches!(lhs, EvalVal::Null) {
                return Ok(EvalVal::Null);
            }
            let mut saw_null = false;
            for item in items {
                let rhs = eval_expr(item, msg, steps)?;
                if matches!(rhs, EvalVal::Null) {
                    saw_null = true;
                } else if compare_eq(&lhs, &rhs)? {
                    return Ok(EvalVal::Bool(!negated));
                }
            }
            if saw_null {
                Ok(EvalVal::Null)
            } else {
                Ok(EvalVal::Bool(*negated))
            }
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            negated,
        } => {
            let lhs = eval_expr(expr, msg, steps)?;
            let rhs = eval_expr(pattern, msg, steps)?;
            match (lhs, rhs) {
                (EvalVal::Null, _) | (_, EvalVal::Null) => Ok(EvalVal::Null),
                (EvalVal::Str(text), EvalVal::Str(pat)) => {
                    let matched = sql_like(&text, &pat, *escape);
                    Ok(EvalVal::Bool(if *negated { !matched } else { matched }))
                }
                _ => Err(SqlError::TypeMismatch("LIKE requires strings".to_owned())),
            }
        }
        Expr::Binary { op, left, right } => eval_binary(*op, left, right, msg, steps),
    }
}

fn eval_binary(
    op: BinOp,
    left: &Expr,
    right: &Expr,
    msg: &NewMessage,
    steps: &mut usize,
) -> Result<EvalVal, SqlError> {
    match op {
        BinOp::And => {
            let l = eval_expr(left, msg, steps)?;
            let r = eval_expr(right, msg, steps)?;
            match (l, r) {
                (EvalVal::Bool(false), _) | (_, EvalVal::Bool(false)) => Ok(EvalVal::Bool(false)),
                (EvalVal::Bool(true), EvalVal::Bool(true)) => Ok(EvalVal::Bool(true)),
                (EvalVal::Null | EvalVal::Bool(true), EvalVal::Null | EvalVal::Bool(true)) => {
                    Ok(EvalVal::Null)
                }
                _ => Err(SqlError::TypeMismatch("AND requires booleans".to_owned())),
            }
        }
        BinOp::Or => {
            let l = eval_expr(left, msg, steps)?;
            let r = eval_expr(right, msg, steps)?;
            match (l, r) {
                (EvalVal::Bool(true), _) | (_, EvalVal::Bool(true)) => Ok(EvalVal::Bool(true)),
                (EvalVal::Bool(false), EvalVal::Bool(false)) => Ok(EvalVal::Bool(false)),
                (EvalVal::Null | EvalVal::Bool(false), EvalVal::Null | EvalVal::Bool(false)) => {
                    Ok(EvalVal::Null)
                }
                _ => Err(SqlError::TypeMismatch("OR requires booleans".to_owned())),
            }
        }
        BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
            let l = eval_expr(left, msg, steps)?;
            let r = eval_expr(right, msg, steps)?;
            if matches!(l, EvalVal::Null) || matches!(r, EvalVal::Null) {
                return Ok(EvalVal::Null);
            }
            let result = match op {
                BinOp::Eq => compare_eq(&l, &r)?,
                BinOp::Ne => !compare_eq(&l, &r)?,
                BinOp::Lt => compare_ord(&l, &r)? == std::cmp::Ordering::Less,
                BinOp::Le => compare_ord(&l, &r)? != std::cmp::Ordering::Greater,
                BinOp::Gt => compare_ord(&l, &r)? == std::cmp::Ordering::Greater,
                BinOp::Ge => compare_ord(&l, &r)? != std::cmp::Ordering::Less,
                _ => unreachable!(),
            };
            Ok(EvalVal::Bool(result))
        }
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            let l = eval_expr(left, msg, steps)?;
            let r = eval_expr(right, msg, steps)?;
            if matches!(l, EvalVal::Null) || matches!(r, EvalVal::Null) {
                return Ok(EvalVal::Null);
            }
            eval_arith(op, l, r)
        }
    }
}

fn compare_eq(l: &EvalVal, r: &EvalVal) -> Result<bool, SqlError> {
    match (l, r) {
        (EvalVal::Bool(a), EvalVal::Bool(b)) => Ok(a == b),
        (EvalVal::Str(a), EvalVal::Str(b)) => Ok(a == b),
        (EvalVal::Int(a), EvalVal::Int(b)) => Ok(a == b),
        (EvalVal::Int(a), EvalVal::Float(b)) => Ok((*a as f64) == *b),
        (EvalVal::Float(a), EvalVal::Int(b)) => Ok(*a == (*b as f64)),
        (EvalVal::Float(a), EvalVal::Float(b)) => Ok(a == b),
        _ => Ok(false),
    }
}

fn compare_ord(l: &EvalVal, r: &EvalVal) -> Result<std::cmp::Ordering, SqlError> {
    match (l, r) {
        (EvalVal::Int(a), EvalVal::Int(b)) => Ok(a.cmp(b)),
        (EvalVal::Int(a), EvalVal::Float(b)) => (*a as f64)
            .partial_cmp(b)
            .ok_or_else(|| SqlError::TypeMismatch("NaN comparison".to_owned())),
        (EvalVal::Float(a), EvalVal::Int(b)) => a
            .partial_cmp(&(*b as f64))
            .ok_or_else(|| SqlError::TypeMismatch("NaN comparison".to_owned())),
        (EvalVal::Float(a), EvalVal::Float(b)) => a
            .partial_cmp(b)
            .ok_or_else(|| SqlError::TypeMismatch("NaN comparison".to_owned())),
        (EvalVal::Str(a), EvalVal::Str(b)) => Ok(a.cmp(b)),
        _ => Err(SqlError::TypeMismatch(format!(
            "cannot order {l:?} and {r:?}"
        ))),
    }
}

fn eval_arith(op: BinOp, l: EvalVal, r: EvalVal) -> Result<EvalVal, SqlError> {
    match (l, r) {
        (EvalVal::Str(a), EvalVal::Str(b)) if op == BinOp::Add => Ok(EvalVal::Str(a + &b)),
        (EvalVal::Int(a), EvalVal::Int(b)) => match op {
            BinOp::Add => Ok(EvalVal::Int(a.saturating_add(b))),
            BinOp::Sub => Ok(EvalVal::Int(a.saturating_sub(b))),
            BinOp::Mul => Ok(EvalVal::Int(a.saturating_mul(b))),
            BinOp::Div => {
                if b == 0 {
                    Err(SqlError::DivisionByZero)
                } else {
                    Ok(EvalVal::Int(a / b))
                }
            }
            BinOp::Mod => {
                if b == 0 {
                    Err(SqlError::DivisionByZero)
                } else {
                    Ok(EvalVal::Int(a % b))
                }
            }
            _ => unreachable!(),
        },
        (a, b) => {
            let fa = match a {
                EvalVal::Float(v) => v,
                EvalVal::Int(v) => v as f64,
                other => {
                    return Err(SqlError::TypeMismatch(format!(
                        "arithmetic requires numbers, got {other:?}"
                    )));
                }
            };
            let fb = match b {
                EvalVal::Float(v) => v,
                EvalVal::Int(v) => v as f64,
                other => {
                    return Err(SqlError::TypeMismatch(format!(
                        "arithmetic requires numbers, got {other:?}"
                    )));
                }
            };
            match op {
                BinOp::Add => Ok(EvalVal::Float(fa + fb)),
                BinOp::Sub => Ok(EvalVal::Float(fa - fb)),
                BinOp::Mul => Ok(EvalVal::Float(fa * fb)),
                BinOp::Div => {
                    if fb == 0.0 {
                        Err(SqlError::DivisionByZero)
                    } else {
                        Ok(EvalVal::Float(fa / fb))
                    }
                }
                BinOp::Mod => {
                    if fb == 0.0 {
                        Err(SqlError::DivisionByZero)
                    } else {
                        Ok(EvalVal::Float(fa % fb))
                    }
                }
                _ => unreachable!(),
            }
        }
    }
}

fn lookup_property(msg: &NewMessage, raw_name: &str) -> EvalVal {
    if let Some((prefix, rest)) = raw_name.split_once('.') {
        if prefix.eq_ignore_ascii_case("sys") {
            return lookup_sys(msg, rest);
        }
        if prefix.eq_ignore_ascii_case("user") {
            return lookup_user(msg, rest);
        }
    }
    let user = lookup_user(msg, raw_name);
    if !matches!(user, EvalVal::Null) {
        return user;
    }
    lookup_sys(msg, raw_name)
}

fn lookup_sys(msg: &NewMessage, name: &str) -> EvalVal {
    let opt = match name.to_ascii_lowercase().as_str() {
        "messageid" => msg.message_id.as_deref(),
        "correlationid" => msg.correlation_id.as_deref(),
        "contenttype" => msg.content_type.as_deref(),
        "label" | "subject" => msg.subject.as_deref(),
        "to" => msg.to.as_deref(),
        "replyto" => msg.reply_to.as_deref(),
        "replytosessionid" => msg.reply_to_session_id.as_deref(),
        "sessionid" => msg.session_id.as_deref(),
        "partitionkey" => msg.partition_key.as_deref(),
        _ => None,
    };
    opt.map_or(EvalVal::Null, |s| EvalVal::Str(s.to_owned()))
}

fn lookup_user(msg: &NewMessage, name: &str) -> EvalVal {
    let Some(val) = msg.application_properties.get(name) else {
        return EvalVal::Null;
    };
    match val {
        PropertyValue::Null => EvalVal::Null,
        PropertyValue::Bool(b) => EvalVal::Bool(*b),
        PropertyValue::Int(v) => EvalVal::Int(*v),
        PropertyValue::Float(v) => EvalVal::Float(*v),
        PropertyValue::String(s) => EvalVal::Str(s.clone()),
        PropertyValue::TimestampMs(ms) => EvalVal::Int(*ms),
        PropertyValue::Uuid(u) => EvalVal::Str(crate::wire::LockToken(*u).to_uuid_string()),
        PropertyValue::Binary(_) => EvalVal::Null,
    }
}

fn strip_user_prefix(raw: &str) -> &str {
    if let Some((prefix, rest)) = raw.split_once('.')
        && prefix.eq_ignore_ascii_case("user")
    {
        return rest;
    }
    raw
}

fn set_property(msg: &mut NewMessage, raw_target: &str, val: EvalVal) -> Result<(), SqlError> {
    if let Some((prefix, rest)) = raw_target.split_once('.')
        && prefix.eq_ignore_ascii_case("sys")
    {
        let as_opt_str = match val {
            EvalVal::Null => None,
            EvalVal::Str(s) => Some(s),
            other => {
                return Err(SqlError::TypeMismatch(format!(
                    "sys.{rest} requires string or NULL, got {other:?}"
                )));
            }
        };
        match rest.to_ascii_lowercase().as_str() {
            "label" | "subject" => msg.subject = as_opt_str,
            "correlationid" => msg.correlation_id = as_opt_str,
            "contenttype" => msg.content_type = as_opt_str,
            "to" => msg.to = as_opt_str,
            "replyto" => msg.reply_to = as_opt_str,
            "replytosessionid" => msg.reply_to_session_id = as_opt_str,
            "sessionid" => msg.session_id = as_opt_str,
            "partitionkey" => msg.partition_key = as_opt_str,
            _ => return Err(SqlError::UnsupportedProperty(raw_target.to_owned())),
        }
        return Ok(());
    }
    let key = strip_user_prefix(raw_target).to_owned();
    let prop = match val {
        EvalVal::Null => PropertyValue::Null,
        EvalVal::Bool(b) => PropertyValue::Bool(b),
        EvalVal::Int(v) => PropertyValue::Int(v),
        EvalVal::Float(v) => PropertyValue::Float(v),
        EvalVal::Str(s) => PropertyValue::String(s),
    };
    msg.application_properties.insert(key, prop);
    Ok(())
}

/// Bounded SQL `LIKE` matching (`%` matches 0+, `_` matches 1 char, optional `ESCAPE`).
fn sql_like(text: &str, pattern: &str, escape: Option<char>) -> bool {
    let t: Vec<char> = text.chars().collect();
    let mut pat_elems: Vec<(bool, char)> = Vec::new(); // (is_wildcard, char)
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        if escape == Some(ch) {
            if let Some(lit) = chars.next() {
                pat_elems.push((false, lit));
            }
        } else if ch == '%' || ch == '_' {
            pat_elems.push((true, ch));
        } else {
            pat_elems.push((false, ch));
        }
    }
    let m = pat_elems.len();
    let mut dp = vec![false; m + 1];
    dp[0] = true;
    for j in 1..=m {
        if pat_elems[j - 1] == (true, '%') {
            dp[j] = dp[j - 1];
        }
    }
    for &tc in &t {
        let mut next = vec![false; m + 1];
        for j in 1..=m {
            let (is_wild, pc) = pat_elems[j - 1];
            next[j] = if is_wild && pc == '%' {
                next[j - 1] || dp[j]
            } else if (is_wild && pc == '_') || pc == tc {
                dp[j - 1]
            } else {
                false
            };
        }
        dp = next;
    }
    dp[m]
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn sample_msg() -> NewMessage {
        let mut msg = NewMessage {
            message_id: Some("m-42".to_owned()),
            subject: Some("order.created".to_owned()),
            content_type: Some("application/json".to_owned()),
            ..NewMessage::default()
        };
        msg.application_properties.insert(
            "region".to_owned(),
            PropertyValue::String("apac".to_owned()),
        );
        msg.application_properties
            .insert("priority".to_owned(), PropertyValue::Int(3));
        msg.application_properties
            .insert("vip".to_owned(), PropertyValue::Bool(true));
        msg
    }

    #[test]
    fn evaluates_sql92_predicates_like_in_exists_and_three_valued_nulls() {
        let msg = sample_msg();
        let cases = [
            ("1 = 1", true),
            ("1 = 0", false),
            ("priority >= 3 AND user.region = 'apac'", true),
            ("priority + 2 = 5 AND vip = TRUE", true),
            ("sys.Label LIKE 'order.%'", true),
            ("sys.Label NOT LIKE 'invoice.%'", true),
            ("region IN ('apac', 'emea')", true),
            ("region NOT IN ('us', 'eu')", true),
            ("EXISTS(region) AND NOT EXISTS(missing_prop)", true),
            ("missing_prop IS NULL AND region IS NOT NULL", true),
            // Three-valued logic: NULL = 1 is Unknown (false at top level), OR TRUE is true.
            ("missing_prop = 1", false),
            ("missing_prop = 1 OR priority = 3", true),
            ("NOT (missing_prop = 1)", false),
        ];
        for (sql, expected) in cases {
            let ast = parse_sql_filter(sql).expect("parse filter");
            let got = eval_sql_filter(&ast, &msg).expect("eval filter");
            assert_eq!(got, expected, "SQL `{sql}`");
        }
    }

    #[test]
    fn applies_set_and_remove_sql_rule_actions() {
        let mut msg = sample_msg();
        let stmts = parse_sql_action(
            "SET processed_by = 'urgent-sub'; SET priority = priority + 10; SET sys.Label = 'order.urgent'; REMOVE vip",
        )
        .expect("parse action");
        apply_sql_action(&stmts, &mut msg).expect("apply action");
        assert_eq!(
            msg.application_properties.get("processed_by"),
            Some(&PropertyValue::String("urgent-sub".to_owned()))
        );
        assert_eq!(
            msg.application_properties.get("priority"),
            Some(&PropertyValue::Int(13))
        );
        assert_eq!(msg.subject.as_deref(), Some("order.urgent"));
        assert!(!msg.application_properties.contains_key("vip"));
    }

    #[test]
    fn rejects_adversarially_deep_expressions() {
        let deep = format!("{}1=1{}", "(".repeat(40), ")".repeat(40));
        assert_eq!(parse_sql_filter(&deep), Err(SqlError::DepthLimitExceeded));
    }
}
