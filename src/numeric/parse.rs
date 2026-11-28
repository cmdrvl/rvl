//! Numeric parsing for allowed formats (bd-43p).
//!
//! Supported (per PLAN_RVL.md):
//! - Plain numbers with optional sign and exponent.
//! - US thousands separators (commas in 3-digit groups).
//! - Currency prefix `$` (with sign before or after `$`).
//! - Accounting parentheses to force negative (e.g., `(123.45)` or `($1,234.56)`).

use crate::normalize::trim::ascii_trim;
use cmdrvl_core::exact_decimal::{DecimalError, ExactDecimal};

/// Parse a numeric token according to v0 rules.
///
/// Returns an exact decimal for a valid token, `Ok(None)` for a non-numeric token, and a typed
/// error when the token is numeric but outside the shared exact-decimal bounds.
pub fn parse_numeric(input: &[u8]) -> Result<Option<ExactDecimal>, DecimalError> {
    let trimmed = ascii_trim(input);
    if trimmed.is_empty() {
        return Ok(None);
    }

    let mut token = trimmed;
    let mut force_negative = false;
    if token.len() >= 2 && token[0] == b'(' && token[token.len() - 1] == b')' {
        force_negative = true;
        token = &token[1..token.len() - 1];
    }

    if token.is_empty() {
        return Ok(None);
    }

    let (negative, rest) = match parse_prefix(token) {
        Some(prefix) => prefix,
        None => return Ok(None),
    };
    let value = parse_number_core(rest, negative || force_negative)?;
    Ok(value)
}

fn parse_prefix(token: &[u8]) -> Option<(bool, &[u8])> {
    let mut negative = false;
    let mut seen_sign = false;
    let mut seen_dollar = false;
    let mut idx = 0;

    while idx < token.len() {
        match token[idx] {
            b'+' | b'-' if !seen_sign => {
                negative = token[idx] == b'-';
                seen_sign = true;
                idx += 1;
            }
            b'$' if !seen_dollar => {
                seen_dollar = true;
                idx += 1;
            }
            _ => break,
        }
    }

    let rest = &token[idx..];
    if rest.is_empty() {
        return None;
    }
    if matches!(rest[0], b'+' | b'-') {
        return None;
    }
    if rest.contains(&b'$') {
        return None;
    }
    Some((negative, rest))
}

fn parse_number_core(token: &[u8], negative: bool) -> Result<Option<ExactDecimal>, DecimalError> {
    if token.is_empty() {
        return Ok(None);
    }

    let mut exp_index = None;
    for (idx, b) in token.iter().enumerate() {
        if *b == b'e' || *b == b'E' {
            exp_index = Some(idx);
            break;
        }
    }

    let (mantissa, exponent) = match exp_index {
        Some(idx) => (&token[..idx], Some(&token[idx..])),
        None => (token, None),
    };

    if mantissa.is_empty() {
        return Ok(None);
    }

    if let Some(exp) = exponent {
        if exp.len() < 2 {
            return Ok(None);
        }
        if exp.contains(&b',') {
            return Ok(None);
        }
    }

    if !validate_commas(mantissa) {
        return Ok(None);
    }

    let mut normalized = Vec::with_capacity(token.len());
    for b in mantissa {
        if *b != b',' {
            normalized.push(*b);
        }
    }
    if let Some(exp) = exponent {
        normalized.extend_from_slice(exp);
    }

    if negative {
        normalized.insert(0, b'-');
    }
    let token = match std::str::from_utf8(&normalized) {
        Ok(token) => token,
        Err(_) => return Ok(None),
    };
    match ExactDecimal::parse(token) {
        Ok(value) => Ok(Some(value)),
        Err(DecimalError::InvalidToken) => Ok(None),
        Err(error) => Err(error),
    }
}

fn validate_commas(mantissa: &[u8]) -> bool {
    let mut dot_index = None;
    for (idx, b) in mantissa.iter().enumerate() {
        if *b == b'.' {
            if dot_index.is_some() {
                return false;
            }
            dot_index = Some(idx);
        }
    }

    let (int_part, frac_part) = match dot_index {
        Some(idx) => (&mantissa[..idx], &mantissa[idx + 1..]),
        None => (mantissa, &mantissa[0..0]),
    };

    if frac_part.contains(&b',') {
        return false;
    }

    if !int_part.contains(&b',') {
        return has_digit(int_part) || has_digit(frac_part);
    }

    let mut groups = int_part.split(|b| *b == b',');
    let first = match groups.next() {
        Some(group) => group,
        None => return false,
    };
    if first.is_empty() || first.len() > 3 || !all_digits(first) {
        return false;
    }

    for group in groups {
        if group.len() != 3 || !all_digits(group) {
            return false;
        }
    }

    true
}

#[inline]
fn all_digits(slice: &[u8]) -> bool {
    slice.iter().all(|b| b.is_ascii_digit())
}

#[inline]
fn has_digit(slice: &[u8]) -> bool {
    slice.iter().any(|b| b.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(input: &[u8]) -> ExactDecimal {
        parse_numeric(input)
            .expect("well-formed numeric")
            .expect("numeric value")
    }

    #[test]
    fn parses_plain_numbers() {
        assert_eq!(parsed(b"123").to_key_string(), "123");
        assert_eq!(parsed(b"-123").to_key_string(), "-123");
        assert_eq!(parsed(b"+123").to_key_string(), "123");
        assert_eq!(parsed(b"123.45").to_key_string(), "123.45");
        assert_eq!(parsed(b"-123.45").to_key_string(), "-123.45");
        assert_eq!(parsed(b"1e6").to_key_string(), "1000000");
        assert_eq!(parsed(b"-1.2E-3").to_key_string(), "-0.0012");
    }

    #[test]
    fn parses_thousands_separators() {
        assert_eq!(parsed(b"1,234").to_key_string(), "1234");
        assert_eq!(parsed(b"-1,234").to_key_string(), "-1234");
        assert_eq!(parsed(b"+1,234").to_key_string(), "1234");
        assert_eq!(parsed(b"1,234,567.89").to_key_string(), "1234567.89");
        assert_eq!(parsed(b"-1,234,567.89").to_key_string(), "-1234567.89");
    }

    #[test]
    fn parses_currency_prefix() {
        assert_eq!(parsed(b"$123.45").to_key_string(), "123.45");
        assert_eq!(parsed(b"$1,234.56").to_key_string(), "1234.56");
        assert_eq!(parsed(b"-$1,234.56").to_key_string(), "-1234.56");
        assert_eq!(parsed(b"$-1,234.56").to_key_string(), "-1234.56");
        assert_eq!(parsed(b"+$1,234.56").to_key_string(), "1234.56");
        assert_eq!(parsed(b"$+1,234.56").to_key_string(), "1234.56");
    }

    #[test]
    fn parses_accounting_parentheses() {
        assert_eq!(parsed(b"(123.45)").to_key_string(), "-123.45");
        assert_eq!(parsed(b"(1,234.56)").to_key_string(), "-1234.56");
        assert_eq!(parsed(b"($1,234.56)").to_key_string(), "-1234.56");
        assert_eq!(parsed(b"($-1,234.56)").to_key_string(), "-1234.56");
    }

    #[test]
    fn rejects_invalid_commas() {
        for input in [
            b"12,34".as_slice(),
            b"1,23,456",
            b"1,234,56.78",
            b",123",
            b"123,",
        ] {
            assert_eq!(parse_numeric(input).expect("invalid format"), None);
        }
    }

    #[test]
    fn rejects_invalid_tokens() {
        for input in [
            b"".as_slice(),
            b"$",
            b"sep=,",
            b"1,234.5.6",
            b"+$-1",
            b"--1",
            b"NaN",
            b"inf",
            b"+inf",
            b"-inf",
        ] {
            assert_eq!(parse_numeric(input).expect("invalid token"), None);
        }
    }

    #[test]
    fn trims_ascii_whitespace() {
        assert_eq!(parsed(b"  123  ").to_key_string(), "123");
        assert_eq!(parsed(b"\t$1,234.00\t").to_key_string(), "1234");
    }
}
