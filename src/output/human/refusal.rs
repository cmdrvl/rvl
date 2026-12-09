// Human REFUSAL output formatting (bd-bk0)

use crate::alignment::key_join::KeyValue;
use crate::diff::heap::OverflowQuantity;
use crate::format::ident_human::render_identifier_human;
use crate::format::numbers::{format_int_with_commas, format_percent_one_decimal};
use crate::refusal::codes::RefusalCode;
use crate::refusal::details::{EncodingIssue, FileSide, HeadersIssue, RefusalDetail, RefusalKind};

#[derive(Debug)]
pub struct RefusalBody<'a> {
    pub code: RefusalCode,
    pub detail: &'a RefusalDetail,
    pub old_name: &'a str,
    pub new_name: &'a str,
}

pub fn render_refusal_body(ctx: &RefusalBody<'_>) -> Vec<String> {
    let mut lines = Vec::with_capacity(4);
    lines.push("Cannot produce a verdict.".to_string());
    lines.push(format!("Reason ({}): {}.", ctx.code, ctx.code.reason()));
    lines.push(render_example_line(ctx.detail, ctx.old_name, ctx.new_name));
    lines.push(format!("Next: {}", ctx.detail.next));
    lines
}

fn render_example_line(detail: &RefusalDetail, old_name: &str, new_name: &str) -> String {
    match &detail.kind {
        RefusalKind::Io { file, error } => format!(
            "Example: {} file error: {}.",
            file_label(*file, old_name, new_name),
            error
        ),
        RefusalKind::Encoding { file, issue } => format!(
            "Example: {} contains {}.",
            file_label(*file, old_name, new_name),
            encoding_issue_label(*issue)
        ),
        RefusalKind::CsvParse { file, line, column } => {
            let file = file_label(*file, old_name, new_name);
            match (line, column) {
                (Some(line), Some(column)) => {
                    format!("Example: {file} parse error at line {line}, column {column}.")
                }
                (Some(line), None) => {
                    format!("Example: {file} parse error at line {line}.")
                }
                _ => format!("Example: {file} parse error (line unknown)."),
            }
        }
        RefusalKind::Headers { file, issue } => {
            let file = file_label(*file, old_name, new_name);
            match issue {
                HeadersIssue::MissingHeader => {
                    format!("Example: {file} has no header row.")
                }
                HeadersIssue::Duplicate { name } => {
                    let name = detail.data_ident_human(name);
                    format!("Example: {file} has duplicate header \"{name}\".")
                }
                HeadersIssue::ExtraFields { record } => {
                    format!(
                        "Example: {file} data record {} has non-empty extra fields.",
                        format_count_u64(*record)
                    )
                }
            }
        }
        RefusalKind::NoKey { key_column } => {
            let key = render_identifier_human(key_column);
            format!("Example: key column \"{key}\" not found in one or both files.")
        }
        RefusalKind::KeyEmpty {
            file,
            record,
            key_column,
        } => {
            let file = file_label(*file, old_name, new_name);
            let key = render_identifier_human(key_column);
            format!(
                "Example: {file} data record {} has empty key in column \"{key}\".",
                format_count_u64(*record)
            )
        }
        RefusalKind::KeyDup {
            file,
            record,
            key_value,
        } => {
            let file = file_label(*file, old_name, new_name);
            let value = detail.data_key_human(key_value);
            format!(
                "Example: {file} data record {} duplicates key \"{value}\".",
                format_count_u64(*record)
            )
        }
        RefusalKind::KeyMismatch {
            missing_in_new,
            extra_in_new,
            missing_samples,
            extra_samples,
        } => {
            let missing = format_count_u64(*missing_in_new as u64);
            let extra = format_count_u64(*extra_in_new as u64);
            let missing_samples = render_key_samples(detail, missing_samples);
            let extra_samples = render_key_samples(detail, extra_samples);
            let mut line = format!("Example: missing_in_new={missing} extra_in_new={extra}.");
            if !missing_samples.is_empty() {
                line.push_str(&format!(" missing samples: [{missing_samples}]."));
            }
            if !extra_samples.is_empty() {
                line.push_str(&format!(" extra samples: [{extra_samples}]."));
            }
            line
        }
        RefusalKind::InputNotLocked { file, path } => {
            let file = file_label(*file, old_name, new_name);
            format!("Example: {file} ({path}) matches no member of the --lock lockfile(s).")
        }
        RefusalKind::InputDrift {
            file,
            lockfile,
            expected_hash,
            actual_hash,
            ..
        } => {
            let file = file_label(*file, old_name, new_name);
            format!(
                "Example: {file} bytes hash to {actual_hash} but {lockfile} pins {expected_hash}."
            )
        }
        RefusalKind::InputFormat {
            file,
            tabular_code,
            detail,
            ..
        } => {
            let file = file_label(*file, old_name, new_name);
            format!("Example: {file} was refused by the format reader ({tabular_code}): {detail}.")
        }
        RefusalKind::LockIo { lockfile, error } => {
            format!("Example: cannot use lockfile {lockfile}: {error}.")
        }
        RefusalKind::NoOverlap { rows_old, rows_new } => format!(
            "Example: old={rows_old} new={rows_new} overlap=0; no continuing rows to compare."
        ),
        RefusalKind::RowCount {
            rows_old,
            rows_new,
            suggested_keys,
        } => {
            let mut line = format!(
                "Example: row count mismatch (old={}, new={}).",
                format_count_u64(*rows_old),
                format_count_u64(*rows_new)
            );
            let keys = render_samples(detail, suggested_keys);
            if !keys.is_empty() {
                line.push_str(&format!(" suggested keys: [{keys}]."));
            }
            line
        }
        RefusalKind::NeedKey { suggested_keys } => {
            let keys = render_samples(detail, suggested_keys);
            if keys.is_empty() {
                "Example: no key was selected for deterministic alignment.".to_string()
            } else {
                format!("Example: suggested key candidates: [{keys}].")
            }
        }
        RefusalKind::Dialect {
            file,
            tied_delimiters,
            suggestion: _,
        } => {
            let file = file_label(*file, old_name, new_name);
            let list = render_delimiters(tied_delimiters);
            format!("Example: {file} delimiter ambiguous among [{list}].")
        }
        RefusalKind::AmbiguousProfile {
            profile_path,
            profile_id,
        } => format!(
            "Example: both --profile \"{profile_path}\" and --profile-id \"{profile_id}\" were provided."
        ),
        RefusalKind::ProfileNotFound { profile_id } => {
            format!("Example: profile \"{profile_id}\" was not found.")
        }
        RefusalKind::ProfileRegistry {
            profile,
            column_registry,
            reason,
            file,
        } => {
            let file = file
                .as_ref()
                .map(|file| format!(" file \"{file}\""))
                .unwrap_or_default();
            format!(
                "Example: profile \"{profile}\" column_registry \"{column_registry}\"{file} failed: {reason}."
            )
        }
        RefusalKind::KeyConflict {
            key_flag,
            profile_key,
        } => {
            let keys = if profile_key.is_empty() {
                "[]".to_string()
            } else {
                format!("[{}]", profile_key.join(", "))
            };
            format!("Example: --key \"{key_flag}\" conflicts with profile key {keys}.")
        }
        RefusalKind::MixedTypes {
            file,
            record,
            column,
            value,
            key_value,
        } => {
            let column = detail.data_ident_human(column);
            let value = detail.data_ident_human(value);
            if let Some(key) = key_value {
                let key = detail.data_key_human(key);
                format!(
                    "Example: key \"{key}\" column \"{column}\" has non-numeric value \"{value}\"."
                )
            } else {
                let file = file_label(*file, old_name, new_name);
                if let Some(record) = record {
                    format!(
                        "Example: {file} data record {} column \"{column}\" has non-numeric value \"{value}\".",
                        format_count_u64(*record)
                    )
                } else {
                    format!(
                        "Example: {file} column \"{column}\" has non-numeric value \"{value}\"."
                    )
                }
            }
        }
        RefusalKind::NoNumeric => "Example: no numeric columns in common.".to_string(),
        RefusalKind::MissingPolicyRequiresOverlap => {
            "skip-partial requires keyed overlap alignment.".to_owned()
        }
        RefusalKind::NoNumericComparisons => {
            "The aligned inputs share no comparable numeric pairs.".to_owned()
        }
        RefusalKind::Missingness {
            file,
            record,
            column,
            value,
            key_value,
        } => {
            let column = detail.data_ident_human(column);
            let value = detail.data_ident_human(value);
            if let Some(key) = key_value {
                let key = detail.data_key_human(key);
                format!(
                    "Example: key \"{key}\" column \"{column}\" has numeric value \"{value}\" while the other side is missing."
                )
            } else {
                let file = file_label(*file, old_name, new_name);
                if let Some(record) = record {
                    format!(
                        "Example: {file} data record {} column \"{column}\" has numeric value \"{value}\" while the other side is missing.",
                        format_count_u64(*record)
                    )
                } else {
                    format!(
                        "Example: {file} column \"{column}\" has numeric value \"{value}\" while the other side is missing."
                    )
                }
            }
        }
        RefusalKind::Diffuse {
            top_k_coverage,
            threshold,
        } => format!(
            "Example: top_k_coverage={} threshold={}.",
            format_percent_one_decimal(*top_k_coverage),
            format_percent_one_decimal(*threshold)
        ),
        RefusalKind::NumericOverflow {
            quantity,
            column,
            key_value,
            record,
        } => {
            let what = match quantity {
                OverflowQuantity::Input => "a numeric input",
                OverflowQuantity::Delta => "the difference between the two values",
                OverflowQuantity::TotalChange => "the total change",
            };
            let mut place = String::new();
            if let Some(key) = key_value {
                place.push_str(&format!(" at key \"{}\"", detail.data_key_human(key)));
            } else if let Some(record) = record {
                place.push_str(&format!(" at data row {}", format_count_u64(*record)));
            }
            if let Some(column) = column {
                place.push_str(&format!(" column \"{}\"", detail.data_ident_human(column)));
            }
            format!("Example: {what} exceeds the bounded exact-decimal range{place}.")
        }
        RefusalKind::AuditLimit {
            changed_cells,
            max_audit_changes,
        } => format!(
            "Example: changed_cells={} max_audit_changes={}.",
            format_count_u64(*changed_cells),
            format_count_u64(*max_audit_changes)
        ),
        RefusalKind::AuditFieldsRequiresExhaustive => {
            "Example: --audit-fields was provided without --exhaustive.".to_string()
        }
        RefusalKind::AuditFieldsRequiresProfile => {
            "Example: --audit-fields requires profile-scoped columns.".to_string()
        }
        RefusalKind::RedactionKeyInvalid { reason } => format!(
            "Example: {} is set but {}; it must be at least {} bytes.",
            crate::redaction::ENV_KEY,
            if *reason == "empty" {
                "empty"
            } else {
                "too short"
            },
            crate::redaction::MIN_KEY_BYTES
        ),
    }
}

fn file_label<'a>(side: FileSide, old_name: &'a str, new_name: &'a str) -> &'a str {
    match side {
        FileSide::Old => old_name,
        FileSide::New => new_name,
    }
}

fn encoding_issue_label(issue: EncodingIssue) -> &'static str {
    match issue {
        EncodingIssue::Utf16 => "a UTF-16 BOM",
        EncodingIssue::Utf32 => "a UTF-32 BOM",
        EncodingIssue::NulByte => "a NUL byte in the first 8KB",
    }
}

fn render_samples(detail: &RefusalDetail, samples: &[Vec<u8>]) -> String {
    samples
        .iter()
        .map(|bytes| detail.data_ident_human(bytes))
        .collect::<Vec<_>>()
        .join(", ")
}

fn render_key_samples(detail: &RefusalDetail, samples: &[KeyValue]) -> String {
    samples
        .iter()
        .map(|key| detail.data_key_human(key))
        .collect::<Vec<_>>()
        .join(", ")
}

fn render_delimiters(delimiters: &[u8]) -> String {
    delimiters
        .iter()
        .map(|&byte| match byte {
            b',' => "comma".to_string(),
            b'\t' => "tab".to_string(),
            b';' => "semicolon".to_string(),
            b'|' => "pipe".to_string(),
            b'^' => "caret".to_string(),
            other => format!("0x{:02X}", other),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn format_count_u64(value: u64) -> String {
    match i64::try_from(value) {
        Ok(v) => format_int_with_commas(v),
        Err(_) => value.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::refusal::details::{DialectSuggestion, RefusalDetail, RefusalKind, RerunPaths};

    #[test]
    fn renders_key_dup_example() {
        let detail = RefusalDetail::with_default_next(
            RefusalKind::KeyDup {
                file: FileSide::Old,
                record: 184,
                key_value: vec![b"A123".to_vec()].into(),
            },
            RerunPaths {
                old: "old.csv",
                new: "new.csv",
            },
        );
        let ctx = RefusalBody {
            code: RefusalCode::KeyDup,
            detail: &detail,
            old_name: "old.csv",
            new_name: "new.csv",
        };
        let lines = render_refusal_body(&ctx);
        assert_eq!(lines[0], "Cannot produce a verdict.");
        assert_eq!(lines[1], "Reason (E_KEY_DUP): duplicate key values.");
        assert_eq!(
            lines[2],
            "Example: old.csv data record 184 duplicates key \"A123\"."
        );
        assert!(lines[3].starts_with("Next:"));
    }

    #[test]
    fn renders_diffuse_example() {
        let detail = RefusalDetail::new(
            RefusalKind::Diffuse {
                top_k_coverage: 0.8,
                threshold: 0.95,
            },
            "rvl old.csv new.csv --threshold 0.80".to_string(),
        );
        let ctx = RefusalBody {
            code: RefusalCode::Diffuse,
            detail: &detail,
            old_name: "old.csv",
            new_name: "new.csv",
        };
        let lines = render_refusal_body(&ctx);
        assert_eq!(lines[0], "Cannot produce a verdict.");
        assert_eq!(
            lines[1],
            "Reason (E_DIFFUSE): diffuse change below coverage threshold."
        );
        assert_eq!(lines[2], "Example: top_k_coverage=80.0% threshold=95.0%.");
    }

    #[test]
    fn renders_dialect_example_with_ties() {
        let detail = RefusalDetail::new(
            RefusalKind::Dialect {
                file: FileSide::Old,
                tied_delimiters: vec![b',', b'\t'],
                suggestion: DialectSuggestion::ForceDelimiter(
                    crate::refusal::details::DelimiterHint::Named(
                        crate::refusal::details::NamedDelimiter::Comma,
                    ),
                ),
            },
            "rvl old.csv new.csv --delimiter comma".to_string(),
        );
        let ctx = RefusalBody {
            code: RefusalCode::Dialect,
            detail: &detail,
            old_name: "old.csv",
            new_name: "new.csv",
        };
        let lines = render_refusal_body(&ctx);
        assert_eq!(
            lines[2],
            "Example: old.csv delimiter ambiguous among [comma, tab]."
        );
    }
}
