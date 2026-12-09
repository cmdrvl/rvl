//! Refusal detail payloads & Next steps (bd-2kk).
//!
//! Detail payloads carry concrete examples for each refusal code, plus a
//! deterministic "next" remediation or rerun command. Identifiers are stored as
//! raw bytes and should be rendered using the identifier formatters at output
//! time.

use crate::alignment::key_join::KeyValue;
use crate::diff::heap::OverflowQuantity;
use crate::format::ident_human::render_identifier_human;
use crate::format::ident_json::encode_identifier_json;
use crate::format::key::display_key_component;
use crate::redaction::{Marker, Namespace, frame_components};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileSide {
    Old,
    New,
}

impl FileSide {
    pub fn as_str(self) -> &'static str {
        match self {
            FileSide::Old => "old",
            FileSide::New => "new",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RerunPaths<'a> {
    pub old: &'a str,
    pub new: &'a str,
}

#[derive(Debug, Clone)]
pub struct RefusalDetail {
    pub kind: RefusalKind,
    /// Next-step remediation or rerun guidance (without "Next:" prefix).
    pub next: String,
    /// True once [`RefusalDetail::redact`] replaced data-derived fields (cell values, key
    /// values, data column names) with markers. Marked fields are then rendered verbatim.
    pub redacted: bool,
}

impl RefusalDetail {
    pub fn new(kind: RefusalKind, next: String) -> Self {
        Self {
            kind,
            next,
            redacted: false,
        }
    }

    pub fn with_default_next(kind: RefusalKind, paths: RerunPaths<'_>) -> Self {
        let next = kind.default_next(paths);
        Self::new(kind, next)
    }

    /// True when the payload carries cell values, key values or data-derived column names.
    pub fn carries_data(&self) -> bool {
        matches!(
            &self.kind,
            RefusalKind::Headers {
                issue: HeadersIssue::Duplicate { .. },
                ..
            } | RefusalKind::KeyDup { .. }
                | RefusalKind::KeyMismatch { .. }
                | RefusalKind::MixedTypes { .. }
                | RefusalKind::Missingness { .. }
                | RefusalKind::RowCount { .. }
                | RefusalKind::NeedKey { .. }
                | RefusalKind::NumericOverflow { .. }
        )
    }

    /// Replaces every data-derived field with a marker (ordinal ref, or keyed HMAC when the
    /// marker has a key). Fields are marked in a fixed order (column, value, key) and lists in
    /// their emitted order, so ordinals follow the data, never the byte order of the names or
    /// values. Operator-typed `--key` names are not data and stay as typed.
    ///
    /// Without a key, `KeyMismatch` samples are dropped (counts remain): the sample list is the
    /// byte-sorted head of each key set, so numbering it would expose sort rank. `--explicit`
    /// keeps the exact samples.
    pub fn redact(mut self, marker: &mut Marker<'_>) -> Self {
        match &mut self.kind {
            RefusalKind::Headers {
                issue: HeadersIssue::Duplicate { name },
                ..
            } => *name = marker.mark(Namespace::Column, name).into_bytes(),
            RefusalKind::KeyDup { key_value, .. } => *key_value = mark_key(marker, key_value),
            RefusalKind::KeyMismatch {
                missing_samples,
                extra_samples,
                ..
            } => {
                if marker.is_keyed() {
                    for key in missing_samples.iter_mut().chain(extra_samples.iter_mut()) {
                        *key = mark_key(marker, key);
                    }
                } else {
                    missing_samples.clear();
                    extra_samples.clear();
                }
            }
            RefusalKind::MixedTypes {
                column,
                value,
                key_value,
                ..
            }
            | RefusalKind::Missingness {
                column,
                value,
                key_value,
                ..
            } => {
                *column = marker.mark(Namespace::Column, column).into_bytes();
                *value = marker.mark(Namespace::Value, value).into_bytes();
                if let Some(key) = key_value {
                    *key = mark_key(marker, key);
                }
            }
            RefusalKind::RowCount { suggested_keys, .. }
            | RefusalKind::NeedKey { suggested_keys } => {
                for name in suggested_keys.iter_mut() {
                    *name = marker.mark(Namespace::Column, name).into_bytes();
                }
                self.next = "rerun with --key <column>; candidate names are redacted, use --explicit to show them".to_string();
            }
            RefusalKind::NumericOverflow {
                column, key_value, ..
            } => {
                if let Some(column) = column {
                    *column = marker.mark(Namespace::Column, column).into_bytes();
                }
                if let Some(key) = key_value {
                    *key = mark_key(marker, key);
                }
            }
            _ => {}
        }
        self.redacted = true;
        self
    }

    /// A data-derived identifier: verbatim when redacted (it is already a marker), else encoded.
    pub fn data_ident_json(&self, bytes: &[u8]) -> String {
        if self.redacted {
            String::from_utf8_lossy(bytes).into_owned()
        } else {
            encode_identifier_json(bytes)
        }
    }

    pub fn data_ident_human(&self, bytes: &[u8]) -> String {
        if self.redacted {
            String::from_utf8_lossy(bytes).into_owned()
        } else {
            render_identifier_human(bytes)
        }
    }

    pub fn data_key_label_json(&self, key: &[Vec<u8>]) -> String {
        self.data_key_components_json(key).join(" + ")
    }

    pub fn data_key_components_json(&self, key: &[Vec<u8>]) -> Vec<String> {
        key.iter()
            .map(|part| self.data_ident_json(display_key_component(part)))
            .collect()
    }

    pub fn data_key_human(&self, key: &[Vec<u8>]) -> String {
        key.iter()
            .map(|part| self.data_ident_human(display_key_component(part)))
            .collect::<Vec<_>>()
            .join(" + ")
    }
}

/// One marker for the whole key tuple, so the tuple's arity is not revealed either.
fn mark_key(marker: &mut Marker<'_>, key: &KeyValue) -> KeyValue {
    let display_key: Vec<Vec<u8>> = key
        .iter()
        .map(|component| display_key_component(component).to_vec())
        .collect();
    let text = marker.mark(Namespace::Row, &frame_components(&display_key));
    KeyValue::from(vec![text.into_bytes()])
}

#[derive(Debug, Clone)]
pub enum RefusalKind {
    Io {
        file: FileSide,
        error: String,
    },
    Encoding {
        file: FileSide,
        issue: EncodingIssue,
    },
    CsvParse {
        file: FileSide,
        line: Option<u64>,
        column: Option<u64>,
    },
    Headers {
        file: FileSide,
        issue: HeadersIssue,
    },
    NoKey {
        key_column: Vec<u8>,
    },
    KeyEmpty {
        file: FileSide,
        record: u64,
        key_column: Vec<u8>,
    },
    KeyDup {
        file: FileSide,
        record: u64,
        key_value: KeyValue,
    },
    KeyMismatch {
        missing_in_new: usize,
        extra_in_new: usize,
        missing_samples: Vec<KeyValue>,
        extra_samples: Vec<KeyValue>,
    },
    NoOverlap {
        rows_old: u64,
        rows_new: u64,
    },
    /// `--lock` was passed but this input matches no lockfile member.
    InputNotLocked {
        file: FileSide,
        path: String,
    },
    /// `--lock` member matches this input but its pinned hash differs from the bytes.
    InputDrift {
        file: FileSide,
        path: String,
        lockfile: String,
        expected_hash: String,
        actual_hash: String,
    },
    /// A JSONL / Parquet / XLSX input was refused by the shared tabular reader. `tabular_code`
    /// is its typed `E_*` code; `context` holds only coordinates, sheet names and type names.
    InputFormat {
        file: FileSide,
        tabular_code: String,
        detail: String,
        context: serde_json::Value,
    },
    /// A `--lock` lockfile could not be read, parsed, or used (reported as E_IO).
    LockIo {
        lockfile: String,
        error: String,
    },
    RowCount {
        rows_old: u64,
        rows_new: u64,
        suggested_keys: Vec<Vec<u8>>,
    },
    NeedKey {
        suggested_keys: Vec<Vec<u8>>,
    },
    Dialect {
        file: FileSide,
        tied_delimiters: Vec<u8>,
        suggestion: DialectSuggestion,
    },
    AmbiguousProfile {
        profile_path: String,
        profile_id: String,
    },
    ProfileNotFound {
        profile_id: String,
    },
    ProfileRegistry {
        profile: String,
        column_registry: String,
        reason: String,
        file: Option<String>,
    },
    KeyConflict {
        key_flag: String,
        profile_key: Vec<String>,
    },
    MixedTypes {
        file: FileSide,
        record: Option<u64>,
        column: Vec<u8>,
        value: Vec<u8>,
        key_value: Option<KeyValue>,
    },
    NoNumeric,
    MissingPolicyRequiresOverlap,
    NoNumericComparisons,
    Missingness {
        file: FileSide,
        record: Option<u64>,
        column: Vec<u8>,
        value: Vec<u8>,
        key_value: Option<KeyValue>,
    },
    Diffuse {
        top_k_coverage: f64,
        threshold: f64,
    },
    /// A numeric input or exact arithmetic operation exceeded the bounded contract, so there is
    /// no verdict. Carries no numbers: the refused value is data.
    NumericOverflow {
        quantity: OverflowQuantity,
        /// Raw column bytes of the first cell at which the overflow appeared.
        column: Option<Vec<u8>>,
        key_value: Option<KeyValue>,
        /// 1-based aligned data row, in row-order mode.
        record: Option<u64>,
    },
    AuditLimit {
        changed_cells: u64,
        max_audit_changes: u64,
    },
    AuditFieldsRequiresExhaustive,
    AuditFieldsRequiresProfile,
    /// `RVL_REDACTION_KEY` is set but empty or shorter than 16 bytes. Carries the reason only,
    /// never the key or its length.
    RedactionKeyInvalid {
        reason: &'static str,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncodingIssue {
    Utf16,
    Utf32,
    NulByte,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadersIssue {
    MissingHeader,
    Duplicate { name: Vec<u8> },
    ExtraFields { record: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DialectSuggestion {
    ForceDelimiter(DelimiterHint),
    SepDirective(u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelimiterHint {
    Named(NamedDelimiter),
    Byte(u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamedDelimiter {
    Comma,
    Tab,
    Semicolon,
    Pipe,
    Caret,
}

impl RefusalKind {
    pub fn default_next(&self, paths: RerunPaths<'_>) -> String {
        match self {
            RefusalKind::Io { .. } => "check file paths/permissions and rerun".to_string(),
            RefusalKind::Encoding { .. } => {
                "convert/re-export both files as UTF-8 CSV and rerun".to_string()
            }
            RefusalKind::CsvParse { .. } => {
                "re-export as standard CSV (RFC4180 quoting) and rerun".to_string()
            }
            RefusalKind::Headers { issue, .. } => match issue {
                HeadersIssue::MissingHeader => {
                    "ensure the file has a header row and rerun".to_string()
                }
                HeadersIssue::Duplicate { .. } => "make header names unique and rerun".to_string(),
                HeadersIssue::ExtraFields { .. } => {
                    "remove extra columns or re-export with consistent headers, then rerun"
                        .to_string()
                }
            },
            RefusalKind::NoKey { key_column } => {
                let key = encode_identifier_json(key_column);
                format!("rvl {} {} --key {}", paths.old, paths.new, key)
            }
            RefusalKind::KeyEmpty { .. } => {
                "choose a key column with no empty values (or fill missing keys), then rerun"
                    .to_string()
            }
            RefusalKind::KeyDup { .. } => {
                "choose a unique key column or dedupe the data, then rerun".to_string()
            }
            RefusalKind::KeyMismatch { .. } => {
                "export comparable scopes or fix the join key, then rerun".to_string()
            }
            RefusalKind::InputNotLocked { path, .. } => format!(
                "add {path} to the lock (vacuum --json <dir> | hashbytes | lock --dataset-id <dataset> --output <lockfile>) or pass the lockfile that pins it, then rerun"
            ),
            RefusalKind::InputDrift { path, lockfile, .. } => {
                let root = std::path::Path::new(path)
                    .parent()
                    .map(|parent| parent.to_string_lossy().into_owned())
                    .filter(|parent| !parent.is_empty())
                    .unwrap_or_else(|| ".".to_string());
                format!("lock verify {lockfile} --root {root} --json")
            }
            RefusalKind::InputFormat {
                file,
                tabular_code,
                ..
            } => match tabular_code.as_str() {
                "E_AMBIGUOUS_SHEET" | "E_SHEET_NOT_FOUND" => format!(
                    "rvl {} {} --{}-sheet <name|index> (or --sheet for both) to pick the worksheet, then rerun",
                    paths.old,
                    paths.new,
                    file.as_str()
                ),
                _ => "fix or re-export the input (CSV always works), then rerun".to_string(),
            },
            RefusalKind::LockIo { .. } => {
                "pass a readable lock.v0 file to --lock (create one with: vacuum --json <dir> | hashbytes | lock --dataset-id <dataset> --output <lockfile>) and rerun".to_string()
            }
            RefusalKind::NoOverlap { .. } => {
                "export scopes with at least one continuing key or fix the join key, then rerun".to_string()
            }
            RefusalKind::RowCount { suggested_keys, .. } => {
                if let Some(key) = suggested_keys.first() {
                    let key = encode_identifier_json(key);
                    format!(
                        "rvl {} {} --key {} to get a missing/extra-keys report (or export comparable scopes)",
                        paths.old, paths.new, key
                    )
                } else {
                    "export comparable scopes or rerun with --key <column>".to_string()
                }
            }
            RefusalKind::NeedKey { suggested_keys } => {
                if let Some(key) = suggested_keys.first() {
                    let key = encode_identifier_json(key);
                    format!("rvl {} {} --key {}", paths.old, paths.new, key)
                } else {
                    "rerun with --key <column>".to_string()
                }
            }
            RefusalKind::Dialect {
                file, suggestion, ..
            } => match suggestion {
                DialectSuggestion::ForceDelimiter(hint) => format!(
                    "rvl {} {} --delimiter {}",
                    paths.old,
                    paths.new,
                    render_delimiter_hint(*hint)
                ),
                DialectSuggestion::SepDirective(delim) => {
                    if let Some(sep) = render_sep_directive(*delim) {
                        format!(
                            "add `{}` as the first non-blank line of the {} file (no whitespace), then rerun",
                            sep,
                            file.as_str()
                        )
                    } else {
                        format!(
                            "rvl {} {} --delimiter {}",
                            paths.old,
                            paths.new,
                            render_delimiter_hint(DelimiterHint::Byte(*delim))
                        )
                    }
                }
            },
            RefusalKind::AmbiguousProfile { .. } => {
                "provide exactly one profile selector (--profile OR --profile-id) and rerun"
                    .to_string()
            }
            RefusalKind::ProfileNotFound { profile_id } => {
                format!(
                    "check ~/.cmdrvl/config/profile/profiles/ for profile_id=\"{profile_id}\" or rerun with --profile <path>"
                )
            }
            RefusalKind::ProfileRegistry { .. } => {
                "fix the profile's column_registry path or registry files, then rerun".to_string()
            }
            RefusalKind::KeyConflict { .. } => {
                "remove --key (profile already defines key) or use a profile without a key"
                    .to_string()
            }
            RefusalKind::MixedTypes { .. } => {
                "normalize column values to numeric (or exclude the column) and rerun. Hint: if this is a cross-tab where row labels determine value types, reshape to long-form or split into typed sections before comparison".to_string()
            }
            RefusalKind::NoNumeric => {
                "ensure common numeric columns exist (or adjust inputs) and rerun".to_string()
            }
            RefusalKind::MissingPolicyRequiresOverlap => "use --key-mode overlap with --key or a profile key, or use --missing-policy refuse".to_owned(),
            RefusalKind::NoNumericComparisons => "supply overlapping rows with numbers on both sides of at least one common column".to_owned(),
            RefusalKind::Missingness { .. } => {
                "fill missing values or remove the column, then rerun".to_string()
            }
            RefusalKind::Diffuse { .. } => {
                format!("rvl {} {} --threshold 0.80", paths.old, paths.new)
            }
            RefusalKind::NumericOverflow { .. } => {
                "express the values in a larger unit (divide both files by the same factor), or scope columns with --profile, then rerun".to_string()
            }
            RefusalKind::AuditLimit { changed_cells, .. } => {
                format!(
                    "rvl {} {} --exhaustive --max-audit-changes {}",
                    paths.old, paths.new, changed_cells
                )
            }
            RefusalKind::AuditFieldsRequiresExhaustive => {
                format!("rvl {} {} --exhaustive --audit-fields", paths.old, paths.new)
            }
            RefusalKind::AuditFieldsRequiresProfile => {
                "rerun with --exhaustive --audit-fields and an explicit --profile <path> or --profile-id <id>".to_string()
            }
            RefusalKind::RedactionKeyInvalid { .. } => {
                "set RVL_REDACTION_KEY to at least 16 bytes, or unset it to use ordinal refs"
                    .to_string()
            }
        }
    }
}

fn render_delimiter_hint(hint: DelimiterHint) -> String {
    match hint {
        DelimiterHint::Named(name) => match name {
            NamedDelimiter::Comma => "comma".to_string(),
            NamedDelimiter::Tab => "tab".to_string(),
            NamedDelimiter::Semicolon => "semicolon".to_string(),
            NamedDelimiter::Pipe => "pipe".to_string(),
            NamedDelimiter::Caret => "caret".to_string(),
        },
        DelimiterHint::Byte(byte) => format!("0x{:02X}", byte),
    }
}

fn render_sep_directive(delimiter: u8) -> Option<String> {
    if delimiter == b'"' || delimiter == b'\r' || delimiter == b'\n' {
        return None;
    }
    if (0x01..=0x7F).contains(&delimiter) && is_visible_ascii(delimiter) {
        Some(format!("sep={}", delimiter as char))
    } else {
        None
    }
}

fn is_visible_ascii(byte: u8) -> bool {
    (0x21..=0x7e).contains(&byte)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_step_for_key_uses_encoded_identifier() {
        let kind = RefusalKind::NoKey {
            key_column: b"id".to_vec(),
        };
        let detail = RefusalDetail::with_default_next(
            kind,
            RerunPaths {
                old: "old.csv",
                new: "new.csv",
            },
        );
        assert_eq!(detail.next, "rvl old.csv new.csv --key u8:id");
    }

    #[test]
    fn rowcount_next_step_prefers_suggested_key() {
        let kind = RefusalKind::RowCount {
            rows_old: 10,
            rows_new: 11,
            suggested_keys: vec![b"user_id".to_vec()],
        };
        let detail = RefusalDetail::with_default_next(
            kind,
            RerunPaths {
                old: "old.csv",
                new: "new.csv",
            },
        );
        assert!(detail.next.contains("--key u8:user_id"));
    }

    #[test]
    fn dialect_next_step_forces_delimiter() {
        let kind = RefusalKind::Dialect {
            file: FileSide::Old,
            tied_delimiters: vec![b',', b'\t'],
            suggestion: DialectSuggestion::ForceDelimiter(DelimiterHint::Named(
                NamedDelimiter::Tab,
            )),
        };
        let detail = RefusalDetail::with_default_next(
            kind,
            RerunPaths {
                old: "a.csv",
                new: "b.csv",
            },
        );
        assert_eq!(detail.next, "rvl a.csv b.csv --delimiter tab");
    }
}
