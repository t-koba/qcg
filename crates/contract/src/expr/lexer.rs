use super::bag::ValueBag;
use super::error::{ExprError, MAX_EXPRESSION_BYTES, MAX_EXPRESSION_TOKENS};
use super::eval::{EvaluationBudget, truthy};
use super::parser::{ExpressionNode, Parser};

pub(crate) fn eval_expression(
    src: &str,
    bag: &ValueBag,
    expansion_limit_bytes: usize,
) -> Result<bool, ExprError> {
    ensure_expression_bytes(src)?;
    if src.trim().is_empty() {
        return Ok(false);
    }
    let mut parser = Parser::new(tokenize(src)?);
    let expression: ExpressionNode = parser.parse_expression(0)?;
    parser.expect_end()?;
    let mut budget = EvaluationBudget::new(expansion_limit_bytes);
    Ok(truthy(
        &expression
            .evaluate(bag, &mut budget)
            .map_err(ExprError::Evaluation)?,
    ))
}

pub(crate) fn ensure_expression_bytes(source: &str) -> Result<(), ExprError> {
    if source.len() > MAX_EXPRESSION_BYTES {
        return Err(ExprError::InputTooLarge {
            bytes: source.len(),
            limit: MAX_EXPRESSION_BYTES,
        });
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Token {
    Identifier(String),
    String(String),
    Number(serde_json::Number),
    Bool(bool),
    Null,
    Operator(&'static str),
    LeftParen,
    RightParen,
    LeftBracket,
    RightBracket,
    Comma,
    End,
}

/// Parses a numeric literal into the exact JSON number it denotes.
///
/// An integer literal keeps its exact value, so a literal above 2^53 is not
/// rounded into its neighbouring float before any comparison sees it; a
/// literal with a fraction or an exponent stays a float, as it always was.
/// An integer literal the JSON number type cannot hold exactly is refused
/// rather than stated approximately.
fn parse_number_literal(literal: &str) -> Result<serde_json::Number, ExprError> {
    if !literal.contains(['.', 'e', 'E']) {
        // Parse digit-only literals directly as an exact unsigned integer.
        // Strict JSON parsing would reject a leading zero (`007`) and fall
        // through to the lossy f64 path below, rounding an integer above 2^53
        // into its neighbour before any comparison sees it. Rust's u64 parse
        // keeps leading zeros while staying exact, and a sign is never part of
        // this token (the lexer emits `-` as a separate operator). A magnitude
        // beyond u64 is refused rather than stated approximately.
        return literal
            .parse::<u64>()
            .map(serde_json::Number::from)
            .map_err(|_| {
                ExprError::Syntax(format!("integer literal `{literal}` is out of range"))
            });
    }
    let value = literal
        .parse::<f64>()
        .map_err(|_| ExprError::Syntax(format!("invalid number literal `{literal}`")))?;
    if !value.is_finite() {
        return Err(ExprError::Syntax("number literal is not finite".into()));
    }
    serde_json::Number::from_f64(value)
        .ok_or_else(|| ExprError::Syntax("number literal is not finite".into()))
}

pub(crate) fn tokenize(source: &str) -> Result<Vec<Token>, ExprError> {
    ensure_expression_bytes(source)?;
    let chars = source.chars().collect::<Vec<_>>();
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < chars.len() {
        let ch = chars[index];
        if ch.is_whitespace() {
            index += 1;
            continue;
        }
        if matches!(ch, '\'' | '"') {
            let quote = ch;
            index += 1;
            let mut value = String::new();
            let mut closed = false;
            while index < chars.len() {
                match chars[index] {
                    current if current == quote => {
                        index += 1;
                        closed = true;
                        break;
                    }
                    '\\' => {
                        index += 1;
                        let escaped = chars.get(index).copied().ok_or_else(|| {
                            ExprError::Syntax("unterminated string escape".into())
                        })?;
                        value.push(match escaped {
                            'n' => '\n',
                            'r' => '\r',
                            't' => '\t',
                            '\\' => '\\',
                            '\'' => '\'',
                            '"' => '"',
                            other => {
                                return Err(ExprError::Syntax(format!(
                                    "unsupported string escape `\\{other}`"
                                )));
                            }
                        });
                        index += 1;
                    }
                    current => {
                        value.push(current);
                        index += 1;
                    }
                }
            }
            if !closed {
                return Err(ExprError::Syntax("unterminated string literal".into()));
            }
            push_token(&mut tokens, Token::String(value))?;
            continue;
        }
        if ch.is_ascii_digit()
            || (ch == '.' && chars.get(index + 1).is_some_and(char::is_ascii_digit))
        {
            let start = index;
            index += 1;
            while index < chars.len()
                && (chars[index].is_ascii_digit()
                    || matches!(chars[index], '.' | 'e' | 'E' | '+' | '-'))
            {
                if matches!(chars[index], '+' | '-')
                    && !chars
                        .get(index.wrapping_sub(1))
                        .is_some_and(|previous| matches!(*previous, 'e' | 'E'))
                {
                    break;
                }
                index += 1;
            }
            let literal = chars[start..index].iter().collect::<String>();
            let number = parse_number_literal(&literal)?;
            push_token(&mut tokens, Token::Number(number))?;
            continue;
        }
        if ch.is_ascii_alphabetic() || ch == '_' {
            let start = index;
            index += 1;
            let mut step_path = false;
            let mut outcome_field = false;
            let mut bracket_depth = 0;
            while index < chars.len() {
                let current = chars[index];
                let plain_identifier =
                    current.is_ascii_alphanumeric() || matches!(current, '_' | '.' | '-');
                if plain_identifier {
                    if current == '.' {
                        if !step_path && chars[start..=index].iter().collect::<String>() == "steps."
                        {
                            step_path = true;
                        } else if step_path && is_outcome_field(&chars[index + 1..]) {
                            outcome_field = true;
                        }
                    }
                    index += 1;
                    continue;
                }
                if step_path && current == '@' {
                    index += 1;
                    continue;
                }
                if step_path && current == '[' {
                    bracket_depth += 1;
                    index += 1;
                    continue;
                }
                if step_path && current == ']' && bracket_depth > 0 {
                    bracket_depth -= 1;
                    index += 1;
                    continue;
                }
                if step_path && current == '/' && !outcome_field {
                    index += 1;
                    continue;
                }
                break;
            }
            let identifier = chars[start..index].iter().collect::<String>();
            push_token(
                &mut tokens,
                match identifier.as_str() {
                    "true" => Token::Bool(true),
                    "false" => Token::Bool(false),
                    "null" => Token::Null,
                    _ => Token::Identifier(identifier),
                },
            )?;
            continue;
        }
        let pair = chars
            .get(index + 1)
            .map(|next| [ch, *next].iter().collect::<String>());
        if let Some(operator) = pair.as_deref().and_then(|pair| match pair {
            "||" => Some("||"),
            "&&" => Some("&&"),
            "==" => Some("=="),
            "!=" => Some("!="),
            ">=" => Some(">="),
            "<=" => Some("<="),
            _ => None,
        }) {
            push_token(&mut tokens, Token::Operator(operator))?;
            index += 2;
            continue;
        }
        push_token(
            &mut tokens,
            match ch {
                '!' => Token::Operator("!"),
                '>' => Token::Operator(">"),
                '<' => Token::Operator("<"),
                '+' => Token::Operator("+"),
                '-' => Token::Operator("-"),
                '*' => Token::Operator("*"),
                '/' => Token::Operator("/"),
                '%' => Token::Operator("%"),
                '(' => Token::LeftParen,
                ')' => Token::RightParen,
                '[' => Token::LeftBracket,
                ']' => Token::RightBracket,
                ',' => Token::Comma,
                _ => {
                    return Err(ExprError::Syntax(format!(
                        "unexpected character `{ch}` at position {index}"
                    )));
                }
            },
        )?;
        index += 1;
    }
    push_token(&mut tokens, Token::End)?;
    Ok(tokens)
}

fn is_outcome_field(rest: &[char]) -> bool {
    ["output", "status", "reason"].iter().any(|field| {
        rest.len() >= field.len()
            && rest[..field.len()].iter().copied().eq(field.chars())
            && rest
                .get(field.len())
                .is_none_or(|next| !next.is_ascii_alphanumeric() && *next != '_')
    })
}

fn push_token(tokens: &mut Vec<Token>, token: Token) -> Result<(), ExprError> {
    if tokens.len() >= MAX_EXPRESSION_TOKENS {
        return Err(ExprError::TooManyTokens {
            limit: MAX_EXPRESSION_TOKENS,
        });
    }
    tokens.push(token);
    Ok(())
}
