// Human REAL CHANGE body formatting (bd-3kb)

use crate::format::numbers::{
    format_delta, format_float_shortest, format_int_with_commas, format_percent_one_decimal,
};
use crate::numeric::exact::to_output_f64;
use cmdrvl_core::exact_decimal::ExactDecimal;

#[derive(Debug, Clone)]
pub struct RealChangeContributor {
    pub label: String,
    pub old: f64,
    pub new: f64,
    pub delta: f64,
    pub share: f64,
}

#[derive(Debug, Clone)]
pub struct RealChangeFieldChange {
    pub label: String,
    pub old: String,
    pub new: String,
}

#[derive(Debug, Clone)]
pub struct RealChangeColumnChange {
    pub label: String,
    pub changed_cells: u64,
    pub max_abs_delta: Option<f64>,
}

#[derive(Debug, Clone)]
pub(crate) struct ExactRealChangeContributor {
    pub(crate) label: String,
    pub(crate) old: String,
    pub(crate) new: String,
    pub(crate) delta: String,
    pub(crate) share: f64,
}

#[derive(Debug, Clone)]
pub(crate) struct ExactRealChangeColumnChange {
    pub(crate) label: String,
    pub(crate) changed_cells: u64,
    pub(crate) max_abs_delta: Option<String>,
}

pub(crate) struct ExactRealChangeBody<'a> {
    pub(crate) contributors: &'a [ExactRealChangeContributor],
    pub(crate) column_changes: &'a [ExactRealChangeColumnChange],
    pub(crate) field_changes: &'a [RealChangeFieldChange],
    pub(crate) coverage: f64,
    pub(crate) threshold: f64,
    pub(crate) explicit: bool,
    pub(crate) audit_mode: bool,
    pub(crate) audit_fields: bool,
}

#[derive(Debug)]
pub struct RealChangeBody<'a> {
    pub contributors: &'a [RealChangeContributor],
    pub column_changes: &'a [RealChangeColumnChange],
    pub field_changes: &'a [RealChangeFieldChange],
    pub coverage: f64,
    pub threshold: f64,
    pub explicit: bool,
    pub audit_mode: bool,
    pub audit_fields: bool,
}

pub fn render_real_change_body(ctx: &RealChangeBody<'_>) -> Vec<String> {
    let count = ctx.contributors.len();
    let cells_word = if count == 1 { "cell" } else { "cells" };
    let mut lines = Vec::with_capacity(count + 3);
    if ctx.audit_mode {
        lines.push(format!(
            "{} numeric {} changed above tolerance:",
            count, cells_word
        ));
    } else {
        lines.push(format!(
            "{} {} explain {} of total numeric change (threshold {}):",
            count,
            cells_word,
            format_percent_one_decimal(ctx.coverage),
            format_percent_one_decimal(ctx.threshold)
        ));
    }
    lines.push(String::new());
    for (idx, contributor) in ctx.contributors.iter().enumerate() {
        if ctx.explicit {
            let delta = format_delta(contributor.delta);
            let old = format_value(contributor.old);
            let new = format_value(contributor.new);
            lines.push(format!(
                "{}. {}  {}  ({} -> {})",
                idx + 1,
                contributor.label,
                delta,
                old,
                new
            ));
        } else {
            let direction = if contributor.delta > 0.0 {
                "+"
            } else if contributor.delta < 0.0 {
                "-"
            } else {
                "~"
            };
            lines.push(format!(
                "{}. {}  {}{} of total change",
                idx + 1,
                contributor.label,
                direction,
                format_percent_one_decimal(contributor.share)
            ));
        }
    }
    if !ctx.column_changes.is_empty() {
        lines.push(String::new());
        lines.push("Changed numeric columns (columns may use different units):".to_string());
        for (idx, column) in ctx.column_changes.iter().enumerate() {
            let cells_word = if column.changed_cells == 1 {
                "cell"
            } else {
                "cells"
            };
            if ctx.explicit {
                let largest = column
                    .max_abs_delta
                    .map(format_value)
                    .unwrap_or_else(|| "0".to_string());
                lines.push(format!(
                    "{}. {}: {} changed {} (largest abs delta {})",
                    idx + 1,
                    column.label,
                    column.changed_cells,
                    cells_word,
                    largest
                ));
            } else {
                lines.push(format!(
                    "{}. {}: {} changed {}",
                    idx + 1,
                    column.label,
                    column.changed_cells,
                    cells_word
                ));
            }
        }
    }
    lines.push(String::new());
    if ctx.audit_fields {
        let count = ctx.field_changes.len();
        let fields_word = if count == 1 { "field" } else { "fields" };
        lines.push(format!("{count} non-numeric {fields_word} changed:"));
        lines.push(String::new());
        for (idx, change) in ctx.field_changes.iter().enumerate() {
            if ctx.explicit {
                lines.push(format!(
                    "{}. {}  ({} -> {})",
                    idx + 1,
                    change.label,
                    change.old,
                    change.new
                ));
            } else {
                lines.push(format!("{}. {} changed", idx + 1, change.label));
            }
        }
        lines.push(String::new());
    }
    if ctx.audit_mode {
        if ctx.audit_fields {
            lines.push(
                "Every changed numeric cell above tolerance and exact field change is listed."
                    .to_string(),
            );
        } else {
            lines.push("Every changed numeric cell above tolerance is listed.".to_string());
        }
    } else {
        lines.push(
            "Everything else in common numeric columns is <= tolerance or in the tail (not required to reach threshold)."
                .to_string(),
        );
    }
    lines
}

pub(crate) fn render_real_change_body_exact(ctx: &ExactRealChangeBody<'_>) -> Vec<String> {
    let count = ctx.contributors.len();
    let cells_word = if count == 1 { "cell" } else { "cells" };
    let mut lines = Vec::with_capacity(count + 3);
    if ctx.audit_mode {
        lines.push(format!(
            "{} numeric {} changed above tolerance:",
            count, cells_word
        ));
    } else {
        lines.push(format!(
            "{} {} explain {} of total numeric change (threshold {}):",
            count,
            cells_word,
            format_percent_one_decimal(ctx.coverage),
            format_percent_one_decimal(ctx.threshold)
        ));
    }
    lines.push(String::new());
    for (idx, contributor) in ctx.contributors.iter().enumerate() {
        if ctx.explicit {
            lines.push(format!(
                "{}. {}  {}  ({} -> {})",
                idx + 1,
                contributor.label,
                format_exact_delta(&contributor.delta),
                format_exact_value(&contributor.old),
                format_exact_value(&contributor.new)
            ));
        } else {
            let direction = if contributor.share > 0.0 { "+" } else { "~" };
            lines.push(format!(
                "{}. {}  {}{} of total change",
                idx + 1,
                contributor.label,
                direction,
                format_percent_one_decimal(contributor.share)
            ));
        }
    }
    if !ctx.column_changes.is_empty() {
        lines.push(String::new());
        lines.push("Changed numeric columns (columns may use different units):".to_string());
        for (idx, column) in ctx.column_changes.iter().enumerate() {
            let cells_word = if column.changed_cells == 1 {
                "cell"
            } else {
                "cells"
            };
            if ctx.explicit {
                let largest = column
                    .max_abs_delta
                    .as_deref()
                    .map(format_exact_value)
                    .unwrap_or_else(|| "0".to_string());
                lines.push(format!(
                    "{}. {}: {} changed {} (largest abs delta {})",
                    idx + 1,
                    column.label,
                    column.changed_cells,
                    cells_word,
                    largest
                ));
            } else {
                lines.push(format!(
                    "{}. {}: {} changed {}",
                    idx + 1,
                    column.label,
                    column.changed_cells,
                    cells_word
                ));
            }
        }
    }
    lines.push(String::new());
    if ctx.audit_fields {
        let count = ctx.field_changes.len();
        let fields_word = if count == 1 { "field" } else { "fields" };
        lines.push(format!("{count} non-numeric {fields_word} changed:"));
        lines.push(String::new());
        for (idx, change) in ctx.field_changes.iter().enumerate() {
            if ctx.explicit {
                lines.push(format!(
                    "{}. {}  ({} -> {})",
                    idx + 1,
                    change.label,
                    change.old,
                    change.new
                ));
            } else {
                lines.push(format!("{}. {} changed", idx + 1, change.label));
            }
        }
        lines.push(String::new());
    }
    if ctx.audit_mode {
        if ctx.audit_fields {
            lines.push(
                "Every changed numeric cell above tolerance and exact field change is listed."
                    .to_string(),
            );
        } else {
            lines.push("Every changed numeric cell above tolerance is listed.".to_string());
        }
    } else {
        lines.push(
            "Everything else in common numeric columns is <= tolerance or in the tail (not required to reach threshold)."
                .to_string(),
        );
    }
    lines
}

fn format_value(value: f64) -> String {
    if value == 0.0 {
        return "0".to_string();
    }
    if value.fract() == 0.0 && value >= i64::MIN as f64 && value <= i64::MAX as f64 {
        return format_int_with_commas(value as i64);
    }
    format_float_shortest(value)
}

fn format_exact_value(value: &str) -> String {
    let parsed = ExactDecimal::parse(value);
    let normalized = parsed
        .as_ref()
        .map(ExactDecimal::to_normalized_string)
        .unwrap_or_else(|_| value.to_owned());
    if normalized.starts_with("-0") {
        return normalized;
    }
    if let Ok(parsed) = parsed
        && let Ok(legacy) = to_output_f64(&parsed)
        && ExactDecimal::parse(&legacy.to_string()).is_ok_and(|roundtrip| roundtrip == parsed)
    {
        return format_value(legacy);
    }
    let (sign, unsigned) = match normalized.strip_prefix('-') {
        Some(unsigned) => ("-", unsigned),
        None => ("", normalized.as_str()),
    };
    if unsigned.contains('.') || unsigned.contains('e') {
        return format!("{sign}{unsigned}");
    }
    let mut grouped = String::with_capacity(unsigned.len() + unsigned.len() / 3);
    for (index, byte) in unsigned.bytes().rev().enumerate() {
        if index != 0 && index % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(byte as char);
    }
    format!("{sign}{}", grouped.chars().rev().collect::<String>())
}

fn format_exact_delta(value: &str) -> String {
    let normalized = ExactDecimal::parse(value)
        .map(|value| value.to_normalized_string())
        .unwrap_or_else(|_| value.to_owned());
    if normalized.starts_with('-') {
        format_exact_value(&normalized)
    } else {
        format!("+{}", format_exact_value(&normalized))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_real_change_body_lines_explicit() {
        let contributors = [RealChangeContributor {
            label: "NVDA.market_value".to_string(),
            old: 123.0,
            new: 1842223.0,
            delta: 1842100.0,
            share: 0.952,
        }];
        let ctx = RealChangeBody {
            contributors: &contributors,
            column_changes: &[],
            field_changes: &[],
            coverage: 0.952,
            threshold: 0.95,
            explicit: true,
            audit_mode: false,
            audit_fields: false,
        };
        let lines = render_real_change_body(&ctx);
        assert_eq!(
            lines[0],
            "1 cell explain 95.2% of total numeric change (threshold 95.0%):"
        );
        assert_eq!(lines[1], "");
        assert_eq!(
            lines[2],
            "1. NVDA.market_value  +1842100  (123 -> 1,842,223)"
        );
    }

    #[test]
    fn renders_real_change_body_lines_redacted() {
        let contributors = [RealChangeContributor {
            label: "NVDA.market_value".to_string(),
            old: 123.0,
            new: 1842223.0,
            delta: 1842100.0,
            share: 0.952,
        }];
        let ctx = RealChangeBody {
            contributors: &contributors,
            column_changes: &[],
            field_changes: &[],
            coverage: 0.952,
            threshold: 0.95,
            explicit: false,
            audit_mode: false,
            audit_fields: false,
        };
        let lines = render_real_change_body(&ctx);
        assert_eq!(lines[2], "1. NVDA.market_value  +95.2% of total change");
    }

    #[test]
    fn renders_audit_body_without_explanation_claim() {
        let contributors = [RealChangeContributor {
            label: "A.balance".to_string(),
            old: 100.0,
            new: 101.0,
            delta: 1.0,
            share: 1.0,
        }];
        let ctx = RealChangeBody {
            contributors: &contributors,
            column_changes: &[],
            field_changes: &[],
            coverage: 1.0,
            threshold: 0.95,
            explicit: false,
            audit_mode: true,
            audit_fields: false,
        };
        let lines = render_real_change_body(&ctx);
        assert_eq!(lines[0], "1 numeric cell changed above tolerance:");
        assert_eq!(
            lines[4],
            "Every changed numeric cell above tolerance is listed."
        );
    }

    #[test]
    fn formats_values_with_commas_when_integer() {
        assert_eq!(format_value(0.0), "0");
        assert_eq!(format_value(12.0), "12");
        assert_eq!(format_value(1234.0), "1,234");
        assert_eq!(format_value(-1234.0), "-1,234");
        assert_eq!(format_value(12.5), "12.5");
    }
}
