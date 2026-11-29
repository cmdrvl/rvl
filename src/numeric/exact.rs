//! Exact numeric operations used by the verdict path.
//!
//! `cmdrvl_core::exact_decimal` owns parsing, equality, ordering, hashing and checked add/subtract.
//! This adapter only supplies the ratio product needed for coverage and the final, output-only
//! conversion to the legacy JSON/human numeric fields.

use cmdrvl_core::exact_decimal::{DecimalError, ExactDecimal};

#[derive(Debug)]
pub enum CoverageDecision {
    NoChange,
    Diffuse {
        top_k: ExactDecimal,
    },
    Explainable {
        cutoff: usize,
        coverage: ExactDecimal,
    },
}

pub fn checked_add(
    left: &ExactDecimal,
    right: &ExactDecimal,
) -> Result<ExactDecimal, DecimalError> {
    left.checked_add(right)
}

pub fn abs_diff(left: &ExactDecimal, right: &ExactDecimal) -> Result<ExactDecimal, DecimalError> {
    left.abs_diff(right)
}

pub fn evaluate_coverage(
    contributions_desc: &[ExactDecimal],
    total_change: &ExactDecimal,
    threshold: &ExactDecimal,
) -> Result<CoverageDecision, DecimalError> {
    if total_change.is_zero() {
        return Ok(CoverageDecision::NoChange);
    }
    let top_k = contributions_desc
        .iter()
        .try_fold(ExactDecimal::parse("0")?, |sum, contribution| {
            checked_add(&sum, contribution)
        })?;
    let target = checked_mul(total_change, threshold)?;
    if top_k < target {
        return Ok(CoverageDecision::Diffuse { top_k });
    }
    let mut cumulative = ExactDecimal::parse("0")?;
    for (index, contribution) in contributions_desc.iter().enumerate() {
        cumulative = checked_add(&cumulative, contribution)?;
        if cumulative >= target {
            return Ok(CoverageDecision::Explainable {
                cutoff: index + 1,
                coverage: cumulative,
            });
        }
    }
    Ok(CoverageDecision::Explainable {
        cutoff: contributions_desc.len(),
        coverage: top_k,
    })
}

pub fn checked_mul(
    left: &ExactDecimal,
    right: &ExactDecimal,
) -> Result<ExactDecimal, DecimalError> {
    let left = Parts::from_key_string(&left.to_key_string())?;
    let right = Parts::from_key_string(&right.to_key_string())?;
    if left.zero || right.zero {
        return ExactDecimal::parse("0");
    }

    let mut products = vec![0u32; left.digits.len() + right.digits.len()];
    for (left_index, left_digit) in left.digits.iter().enumerate() {
        for (right_index, right_digit) in right.digits.iter().enumerate() {
            products[left_index + right_index + 1] +=
                u32::from(*left_digit - b'0') * u32::from(*right_digit - b'0');
        }
    }
    for index in (1..products.len()).rev() {
        let carry = products[index] / 10;
        products[index] %= 10;
        products[index - 1] = products[index - 1]
            .checked_add(carry)
            .ok_or(DecimalError::ArithmeticOverflow)?;
    }
    let digits = products
        .into_iter()
        .map(|digit| {
            u8::try_from(digit)
                .map(|digit| b'0' + digit)
                .map_err(|_| DecimalError::ArithmeticOverflow)
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut token = render_parts(
        left.negative ^ right.negative,
        digits,
        left.scale + right.scale,
    )?;
    ExactDecimal::parse(&token).inspect_err(|_| {
        token.clear();
    })
}

/// Convert an exact value only for a legacy output field. This never participates in a verdict.
pub fn to_output_f64(value: &ExactDecimal) -> Result<f64, DecimalError> {
    let parsed = value
        .to_normalized_string()
        .parse::<f64>()
        .map_err(|_| DecimalError::ArithmeticOverflow)?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        Err(DecimalError::ArithmeticOverflow)
    }
}

/// Render an exact value using rvl's released JSON-number presentation.
///
/// Released rvl printed an ordinary integer-valued f64 with a `.0` marker. Keep
/// that spelling only when converting the exact value to f64 and parsing its
/// shortest text round-trips to the same exact value. Values that would round
/// or overflow stay in the core normalized form.
pub fn to_rvl_output_string(value: &ExactDecimal) -> String {
    let normalized = value.to_normalized_string();
    if normalized.contains('.') || normalized.contains('e') {
        return normalized;
    }
    if let Ok(legacy) = to_output_f64(value)
        && ExactDecimal::parse(&legacy.to_string()).is_ok_and(|roundtrip| roundtrip == *value)
    {
        return format!("{normalized}.0");
    }
    normalized
}

/// Compute a displayable ratio after an exact comparison has already selected the verdict.
pub fn ratio_f64(
    numerator: &ExactDecimal,
    denominator: &ExactDecimal,
) -> Result<f64, DecimalError> {
    if denominator.is_zero() {
        return Ok(0.0);
    }
    let (numerator_mantissa, numerator_exponent) = scientific_parts(numerator)?;
    let (denominator_mantissa, denominator_exponent) = scientific_parts(denominator)?;
    let ratio = numerator_mantissa / denominator_mantissa
        * 10f64.powi(numerator_exponent - denominator_exponent);
    if ratio.is_finite() {
        Ok(ratio)
    } else {
        Err(DecimalError::ArithmeticOverflow)
    }
}

fn scientific_parts(value: &ExactDecimal) -> Result<(f64, i32), DecimalError> {
    let text = value.to_normalized_string();
    if let Some((mantissa, exponent)) = text.split_once('e') {
        let exponent = exponent
            .parse::<i32>()
            .map_err(|_| DecimalError::ArithmeticOverflow)?;
        let mantissa = mantissa
            .parse::<f64>()
            .map_err(|_| DecimalError::ArithmeticOverflow)?;
        return Ok((mantissa, exponent));
    }
    let value = text
        .parse::<f64>()
        .map_err(|_| DecimalError::ArithmeticOverflow)?;
    if !value.is_finite() {
        return Err(DecimalError::ArithmeticOverflow);
    }
    Ok((value, 0))
}

#[derive(Debug)]
struct Parts {
    negative: bool,
    digits: Vec<u8>,
    scale: i32,
    zero: bool,
}

impl Parts {
    fn from_key_string(value: &str) -> Result<Self, DecimalError> {
        let (negative, unsigned) = match value.strip_prefix('-') {
            Some(unsigned) => (true, unsigned),
            None => (false, value),
        };
        let (integer, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        let mut digits = integer.as_bytes().to_vec();
        digits.extend_from_slice(fraction.as_bytes());
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            return Err(DecimalError::InvalidToken);
        }
        let first = digits
            .iter()
            .position(|digit| *digit != b'0')
            .unwrap_or(digits.len());
        if first == digits.len() {
            return Ok(Self {
                negative,
                digits: Vec::new(),
                scale: 0,
                zero: true,
            });
        }
        digits.drain(..first);
        let mut scale = i32::try_from(fraction.len()).map_err(|_| DecimalError::ScaleOutOfRange)?;
        while digits.last() == Some(&b'0') {
            digits.pop();
            scale = scale.checked_sub(1).ok_or(DecimalError::ScaleOutOfRange)?;
        }
        Ok(Self {
            negative,
            digits,
            scale,
            zero: false,
        })
    }
}

fn render_parts(negative: bool, mut digits: Vec<u8>, scale: i32) -> Result<String, DecimalError> {
    while digits.first() == Some(&b'0') {
        digits.remove(0);
    }
    if digits.is_empty() {
        return Ok("0".to_owned());
    }
    let mut output = String::new();
    if negative {
        output.push('-');
    }
    if scale <= 0 {
        output.extend(digits.iter().map(|digit| *digit as char));
        let zeroes = usize::try_from(-scale).map_err(|_| DecimalError::ScaleOutOfRange)?;
        output.push_str(&"0".repeat(zeroes));
    } else {
        let scale = usize::try_from(scale).map_err(|_| DecimalError::ScaleOutOfRange)?;
        if scale < digits.len() {
            let split = digits.len() - scale;
            output.extend(digits[..split].iter().map(|digit| *digit as char));
            output.push('.');
            output.extend(digits[split..].iter().map(|digit| *digit as char));
        } else {
            output.push_str("0.");
            output.push_str(&"0".repeat(scale - digits.len()));
            output.extend(digits.iter().map(|digit| *digit as char));
        }
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multiplication_and_ratio_are_exact_before_output_conversion() {
        let left = ExactDecimal::parse("3").expect("left");
        let right = ExactDecimal::parse("0.95").expect("right");
        let product = checked_mul(&left, &right).expect("product");
        assert_eq!(product.to_key_string(), "2.85");
        assert!((ratio_f64(&product, &left).expect("ratio") - 0.95).abs() < 1e-15);
    }
}
