// JSON output schema assembly (bd-1lt)

use crate::diff::heap::MAX_CONTRIBUTORS;
use crate::format::ident_json::encode_identifier_json;
use crate::format::key::{encode_key_components_json, encode_key_label_json};
use crate::profile::{ColumnRegistryRunInfo, ResolvedProfile};
use crate::refusal::codes::RefusalCode;
use serde::Serialize;
use serde_json::Value;
use serde_json::value::RawValue;

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Outcome {
    RealChange,
    NoRealChange,
    Refusal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputMode {
    ExhaustiveNumeric,
    NonNumeric,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AlignmentMode {
    Key,
    RowOrder,
}

#[derive(Debug, Clone, Serialize)]
pub struct Files {
    pub old: String,
    pub new: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Alignment {
    pub mode: AlignmentMode,
    pub key_column: Option<String>,
    pub key_columns: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_membership: Option<KeyMembership>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub missing: Option<MissingReport>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MissingReport {
    pub missing_policy: crate::api::MissingPolicy,
    pub skipped_partial_count: u64,
    pub skipped_by_column: Vec<SkippedColumn>,
    pub skipped_keys_sample: Vec<Vec<String>>,
    pub skipped_keys_truncated: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct SkippedColumn {
    pub column: String,
    pub old_blank_new_num: u64,
    pub old_num_new_blank: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct KeyMembership {
    pub verdict_scope: &'static str,
    pub overlap_count: usize,
    pub old_only_count: usize,
    pub new_only_count: usize,
    /// Encoded tuples, omitted entirely unless --explicit is active.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub old_only_samples: Option<Vec<Vec<String>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_only_samples: Option<Vec<Vec<String>>>,
}

impl Alignment {
    pub fn key(key_columns: &[Vec<u8>]) -> Self {
        debug_assert!(!key_columns.is_empty());
        Self {
            mode: AlignmentMode::Key,
            key_column: Some(encode_key_label_json(key_columns)),
            key_columns: encode_key_components_json(key_columns),
            key_membership: None,
            missing: None,
        }
    }

    pub fn row_order() -> Self {
        Self {
            mode: AlignmentMode::RowOrder,
            key_column: None,
            key_columns: Vec::new(),
            key_membership: None,
            missing: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DialectSide {
    pub delimiter: String,
    pub quote: String,
    pub escape: Option<String>,
}

impl DialectSide {
    pub fn new(delimiter: u8, quote: u8, escape: Option<u8>) -> Self {
        Self {
            delimiter: byte_to_string(delimiter),
            quote: byte_to_string(quote),
            escape: escape.map(byte_to_string),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Dialect {
    pub old: Option<DialectSide>,
    pub new: Option<DialectSide>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Counts {
    pub rows_old: Option<u64>,
    pub rows_new: Option<u64>,
    pub rows_aligned: Option<u64>,
    pub columns_old: Option<u64>,
    pub columns_new: Option<u64>,
    pub columns_common: Option<u64>,
    pub columns_old_only: Option<u64>,
    pub columns_new_only: Option<u64>,
    pub numeric_columns: Option<u64>,
    pub numeric_cells_checked: Option<u64>,
    pub numeric_cells_changed: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Metrics {
    pub total_change: Option<f64>,
    pub max_abs_delta: Option<f64>,
    pub top_k_coverage: Option<f64>,
}

/// Exact numeric spellings used by the CLI renderer. The public report structs retain their
/// historical `f64` fields for library compatibility; the command output is rendered through
/// this parallel representation so those fields cannot round a valid exact decimal.
#[derive(Debug, Clone, Default)]
pub(crate) struct ExactOutputValues {
    pub(crate) threshold: String,
    pub(crate) tolerance: String,
    pub(crate) total_change: Option<String>,
    pub(crate) max_abs_delta: Option<String>,
    pub(crate) contributors: Vec<ExactContributorValues>,
    pub(crate) column_max_abs_delta: Vec<Option<String>>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ExactContributorValues {
    pub(crate) old: Option<String>,
    pub(crate) new: Option<String>,
    pub(crate) delta: Option<String>,
    pub(crate) contribution: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ColumnChange {
    pub column: String,
    pub changed_cells: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_abs_delta: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Audit {
    pub numeric_changes_emitted: u64,
    pub field_changes_emitted: u64,
    pub truncated: bool,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct Limits {
    pub max_contributors: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_contributors: MAX_CONTRIBUTORS as u64,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Contributor {
    pub row_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_key: Option<Vec<String>>,
    pub column: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub old: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contribution: Option<f64>,
    pub share: f64,
    pub cumulative_share: f64,
}

impl Contributor {
    /// A contributor whose identity is a redaction marker: `row_id` is the ordinal ref or keyed
    /// marker of the whole key tuple (or row position) and `column` that of the column name.
    /// No raw key component, no raw column name and no value is carried (bd-u7n).
    pub fn redacted(
        row_ref: String,
        column_ref: String,
        share: f64,
        cumulative_share: f64,
    ) -> Self {
        Self {
            row_id: row_ref,
            row_key: None,
            column: column_ref,
            old: None,
            new: None,
            delta: None,
            contribution: None,
            share,
            cumulative_share,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        row_id: String,
        row_key: Option<Vec<String>>,
        column: &[u8],
        old: f64,
        new: f64,
        delta: f64,
        contribution: f64,
        share: f64,
        cumulative_share: f64,
        explicit: bool,
    ) -> Self {
        if explicit {
            Self {
                row_id,
                row_key,
                column: encode_identifier_json(column),
                old: Some(old),
                new: Some(new),
                delta: Some(delta),
                contribution: Some(contribution),
                share,
                cumulative_share,
            }
        } else {
            Self {
                row_id,
                row_key,
                column: encode_identifier_json(column),
                old: None,
                new: None,
                delta: None,
                contribution: None,
                share,
                cumulative_share,
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct FieldChange {
    pub row_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_key: Option<Vec<String>>,
    pub column: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub old: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NonNumericReport {
    pub date_shifts: Vec<DateShift>,
    pub categorical_transitions: Vec<CategoricalTransition>,
    pub text_churn: Vec<TextChurn>,
    pub nullity_flips: Vec<NullityFlip>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_churn: Option<RowChurn>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DateShift {
    pub column: String,
    pub delta_days: i64,
    pub changed_rows: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct CategoricalTransition {
    pub column: String,
    pub old: String,
    pub new: String,
    pub count: u64,
    pub affected_rows: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TextChurn {
    pub column: String,
    pub changed_rows: u64,
    pub byte_length_delta: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct NullityFlip {
    pub column: String,
    pub became_null: u64,
    pub became_non_null: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RowChurn {
    pub removed: u64,
    pub added: u64,
}

impl FieldChange {
    pub fn new(
        row_id: String,
        row_key: Option<Vec<String>>,
        column: &[u8],
        old: &[u8],
        new: &[u8],
        explicit: bool,
    ) -> Self {
        if explicit {
            Self {
                row_id,
                row_key,
                column: encode_identifier_json(column),
                old: Some(encode_identifier_json(old)),
                new: Some(encode_identifier_json(new)),
            }
        } else {
            Self {
                row_id,
                row_key,
                column: encode_identifier_json(column),
                old: None,
                new: None,
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Refusal {
    pub code: String,
    pub message: String,
    pub detail: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_command: Option<String>,
}

impl Refusal {
    pub fn new(code: RefusalCode, message: impl Into<String>, detail: Value) -> Self {
        Self {
            code: code.as_str().to_string(),
            message: message.into(),
            detail,
            next_command: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct JsonContext {
    pub files: Files,
    pub alignment: Alignment,
    pub dialect: Dialect,
    pub profile_used: bool,
    pub profile_id: Option<String>,
    pub profile_sha256: Option<String>,
    pub profile_column_registry: Option<ColumnRegistryRunInfo>,
    pub capsule_profile: Option<ResolvedProfile>,
    /// Lockfiles that verified the inputs (`--lock`); empty when `--lock` was not used.
    pub lock: Vec<crate::lock::LockReceipt>,
    pub mode: Option<OutputMode>,
    pub audit: Option<Audit>,
    pub threshold: f64,
    pub tolerance: f64,
    pub counts: Counts,
    pub metrics: Metrics,
    pub column_changes: Vec<ColumnChange>,
    pub field_changes: Option<Vec<FieldChange>>,
    pub non_numeric: Option<NonNumericReport>,
}

#[derive(Debug, Clone, Serialize)]
pub struct JsonOutput {
    pub version: &'static str,
    pub outcome: Outcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<OutputMode>,
    pub profile_id: Option<String>,
    pub profile_sha256: Option<String>,
    /// Verified lockfile identities; omitted unless `--lock` verified the inputs.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub lock: Vec<crate::lock::LockReceipt>,
    pub files: Files,
    pub alignment: Alignment,
    pub dialect: Dialect,
    pub threshold: f64,
    pub tolerance: f64,
    pub counts: Counts,
    pub metrics: Metrics,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audit: Option<Audit>,
    pub limits: Limits,
    pub contributors: Vec<Contributor>,
    pub column_changes: Vec<ColumnChange>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column_changes_note: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field_changes: Option<Vec<FieldChange>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub non_numeric: Option<NonNumericReport>,
    pub refusal: Option<Refusal>,
}

impl JsonOutput {
    pub fn real_change(ctx: JsonContext, contributors: Vec<Contributor>) -> Self {
        Self {
            version: "rvl.v0",
            outcome: Outcome::RealChange,
            lock: ctx.lock.clone(),
            mode: ctx.mode,
            profile_id: if ctx.profile_used {
                ctx.profile_id.clone()
            } else {
                None
            },
            profile_sha256: if ctx.profile_used {
                ctx.profile_sha256.clone()
            } else {
                None
            },
            files: ctx.files,
            alignment: ctx.alignment,
            dialect: ctx.dialect,
            threshold: ctx.threshold,
            tolerance: ctx.tolerance,
            counts: ctx.counts,
            metrics: ctx.metrics,
            audit: ctx.audit,
            limits: Limits::default(),
            contributors,
            column_changes: ctx.column_changes,
            column_changes_note: Some("Columns may use different units."),
            field_changes: ctx.field_changes,
            non_numeric: ctx.non_numeric,
            refusal: None,
        }
    }

    pub fn no_real_change(ctx: JsonContext) -> Self {
        Self {
            version: "rvl.v0",
            outcome: Outcome::NoRealChange,
            lock: ctx.lock.clone(),
            mode: ctx.mode,
            profile_id: if ctx.profile_used {
                ctx.profile_id.clone()
            } else {
                None
            },
            profile_sha256: if ctx.profile_used {
                ctx.profile_sha256.clone()
            } else {
                None
            },
            files: ctx.files,
            alignment: ctx.alignment,
            dialect: ctx.dialect,
            threshold: ctx.threshold,
            tolerance: ctx.tolerance,
            counts: ctx.counts,
            metrics: ctx.metrics,
            audit: ctx.audit,
            limits: Limits::default(),
            contributors: Vec::new(),
            column_changes: ctx.column_changes,
            column_changes_note: None,
            field_changes: ctx.field_changes,
            non_numeric: ctx.non_numeric,
            refusal: None,
        }
    }

    pub fn refusal(ctx: JsonContext, refusal: Refusal) -> Self {
        Self {
            version: "rvl.v0",
            outcome: Outcome::Refusal,
            lock: ctx.lock.clone(),
            mode: ctx.mode,
            profile_id: if ctx.profile_used {
                ctx.profile_id.clone()
            } else {
                None
            },
            profile_sha256: if ctx.profile_used {
                ctx.profile_sha256.clone()
            } else {
                None
            },
            files: ctx.files,
            alignment: ctx.alignment,
            dialect: ctx.dialect,
            threshold: ctx.threshold,
            tolerance: ctx.tolerance,
            counts: ctx.counts,
            metrics: ctx.metrics,
            audit: ctx.audit,
            limits: Limits::default(),
            contributors: Vec::new(),
            column_changes: ctx.column_changes,
            column_changes_note: None,
            field_changes: ctx.field_changes,
            non_numeric: ctx.non_numeric,
            refusal: Some(refusal),
        }
    }

    pub fn to_string(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}

pub fn render_json(output: &JsonOutput) -> Result<String, serde_json::Error> {
    serde_json::to_string(output)
}

pub(crate) fn render_json_exact(
    output: &JsonOutput,
    exact: &ExactOutputValues,
) -> Result<String, serde_json::Error> {
    let threshold = raw_number_or_f64(&exact.threshold, output.threshold)?;
    let tolerance = raw_number_or_f64(&exact.tolerance, output.tolerance)?;
    let total_change =
        raw_optional_number(output.metrics.total_change, exact.total_change.as_deref())?;
    let max_abs_delta =
        raw_optional_number(output.metrics.max_abs_delta, exact.max_abs_delta.as_deref())?;
    let metrics = ExactMetrics {
        total_change,
        max_abs_delta,
        top_k_coverage: output.metrics.top_k_coverage,
    };

    let contributors = output
        .contributors
        .iter()
        .enumerate()
        .map(|(index, contributor)| {
            let exact_values = exact.contributors.get(index);
            Ok(ExactContributor {
                row_id: contributor.row_id.clone(),
                row_key: contributor.row_key.clone(),
                column: contributor.column.clone(),
                old: raw_optional_number(
                    contributor.old,
                    exact_values.and_then(|values| values.old.as_deref()),
                )?,
                new: raw_optional_number(
                    contributor.new,
                    exact_values.and_then(|values| values.new.as_deref()),
                )?,
                delta: raw_optional_number(
                    contributor.delta,
                    exact_values.and_then(|values| values.delta.as_deref()),
                )?,
                contribution: raw_optional_number(
                    contributor.contribution,
                    exact_values.and_then(|values| values.contribution.as_deref()),
                )?,
                share: contributor.share,
                cumulative_share: contributor.cumulative_share,
            })
        })
        .collect::<Result<Vec<_>, serde_json::Error>>()?;

    let column_changes = output
        .column_changes
        .iter()
        .enumerate()
        .map(|(index, change)| {
            Ok(ExactColumnChange {
                column: change.column.clone(),
                changed_cells: change.changed_cells,
                max_abs_delta: raw_optional_number(
                    change.max_abs_delta,
                    exact
                        .column_max_abs_delta
                        .get(index)
                        .and_then(Option::as_deref),
                )?,
            })
        })
        .collect::<Result<Vec<_>, serde_json::Error>>()?;

    serde_json::to_string(&ExactJsonOutput {
        version: output.version,
        outcome: output.outcome,
        mode: output.mode,
        profile_id: output.profile_id.clone(),
        profile_sha256: output.profile_sha256.clone(),
        lock: output.lock.clone(),
        files: output.files.clone(),
        alignment: output.alignment.clone(),
        dialect: output.dialect.clone(),
        threshold,
        tolerance,
        counts: output.counts.clone(),
        metrics,
        audit: output.audit.clone(),
        limits: output.limits,
        contributors,
        column_changes,
        column_changes_note: output.column_changes_note,
        field_changes: output.field_changes.clone(),
        non_numeric: output.non_numeric.clone(),
        refusal: output.refusal.clone(),
    })
}

#[derive(Debug, Serialize)]
struct ExactJsonOutput {
    version: &'static str,
    outcome: Outcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<OutputMode>,
    profile_id: Option<String>,
    profile_sha256: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    lock: Vec<crate::lock::LockReceipt>,
    files: Files,
    alignment: Alignment,
    dialect: Dialect,
    threshold: Box<RawValue>,
    tolerance: Box<RawValue>,
    counts: Counts,
    metrics: ExactMetrics,
    #[serde(skip_serializing_if = "Option::is_none")]
    audit: Option<Audit>,
    limits: Limits,
    contributors: Vec<ExactContributor>,
    column_changes: Vec<ExactColumnChange>,
    #[serde(skip_serializing_if = "Option::is_none")]
    column_changes_note: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    field_changes: Option<Vec<FieldChange>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    non_numeric: Option<NonNumericReport>,
    refusal: Option<Refusal>,
}

#[derive(Debug, Serialize)]
struct ExactMetrics {
    total_change: Option<Box<RawValue>>,
    max_abs_delta: Option<Box<RawValue>>,
    top_k_coverage: Option<f64>,
}

#[derive(Debug, Serialize)]
struct ExactContributor {
    row_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    row_key: Option<Vec<String>>,
    column: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    old: Option<Box<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    new: Option<Box<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delta: Option<Box<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    contribution: Option<Box<RawValue>>,
    share: f64,
    cumulative_share: f64,
}

#[derive(Debug, Serialize)]
struct ExactColumnChange {
    column: String,
    changed_cells: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_abs_delta: Option<Box<RawValue>>,
}

fn raw_number_or_f64(text: &str, fallback: f64) -> Result<Box<RawValue>, serde_json::Error> {
    if text.is_empty() {
        RawValue::from_string(fallback.to_string())
    } else {
        RawValue::from_string(text.to_owned())
    }
}

fn raw_optional_number(
    fallback: Option<f64>,
    exact: Option<&str>,
) -> Result<Option<Box<RawValue>>, serde_json::Error> {
    match (fallback, exact) {
        (_, Some(exact)) => raw_number_or_f64(exact, fallback.unwrap_or(0.0)).map(Some),
        (None, None) => Ok(None),
        (Some(value), None) => RawValue::from_string(value.to_string()).map(Some),
    }
}

pub fn encode_identifier_for_json(bytes: &[u8]) -> String {
    encode_identifier_json(bytes)
}

fn byte_to_string(byte: u8) -> String {
    (byte as char).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_context() -> JsonContext {
        JsonContext {
            files: Files {
                old: "old.csv".to_string(),
                new: "new.csv".to_string(),
            },
            alignment: Alignment {
                mode: AlignmentMode::Key,
                key_column: Some("u8:id".to_string()),
                key_columns: vec!["u8:id".to_string()],
                key_membership: None,
                missing: None,
            },
            dialect: Dialect {
                old: Some(DialectSide::new(b',', b'"', None)),
                new: Some(DialectSide::new(b',', b'"', None)),
            },
            profile_used: false,
            profile_id: None,
            profile_sha256: None,
            profile_column_registry: None,
            capsule_profile: None,
            lock: Vec::new(),
            mode: None,
            audit: None,
            threshold: 0.95,
            tolerance: 1e-9,
            counts: Counts {
                rows_old: Some(10),
                rows_new: Some(10),
                rows_aligned: Some(10),
                columns_old: Some(3),
                columns_new: Some(3),
                columns_common: Some(3),
                columns_old_only: Some(0),
                columns_new_only: Some(0),
                numeric_columns: Some(2),
                numeric_cells_checked: Some(20),
                numeric_cells_changed: Some(3),
            },
            metrics: Metrics {
                total_change: Some(10.0),
                max_abs_delta: Some(5.0),
                top_k_coverage: Some(0.95),
            },
            column_changes: Vec::new(),
            field_changes: None,
            non_numeric: None,
        }
    }

    #[test]
    fn renders_real_change_json_shape() {
        let ctx = sample_context();
        let contributor = Contributor::new(
            "u8:row1".to_string(),
            Some(vec!["u8:row1".to_string()]),
            b"value",
            1.0,
            2.0,
            1.0,
            1.0,
            0.1,
            0.1,
            true,
        );
        let output = JsonOutput::real_change(ctx, vec![contributor]);
        let value = serde_json::to_value(output).expect("json");
        assert_eq!(value["version"], "rvl.v0");
        assert_eq!(value["outcome"], "REAL_CHANGE");
        assert!(value["profile_id"].is_null());
        assert!(value["profile_sha256"].is_null());
        assert_eq!(value["files"]["old"], "old.csv");
        assert_eq!(value["alignment"]["mode"], "key");
        assert_eq!(value["dialect"]["old"]["delimiter"], ",");
        assert_eq!(value["limits"]["max_contributors"], MAX_CONTRIBUTORS);
        assert!(value["contributors"].is_array());
    }

    #[test]
    fn renders_refusal_json_with_detail() {
        let mut ctx = sample_context();
        ctx.counts = Counts::default();
        ctx.metrics = Metrics::default();
        let refusal = Refusal::new(
            RefusalCode::RowCount,
            "row count mismatch",
            json!({"file":"old"}),
        );
        let output = JsonOutput::refusal(ctx, refusal);
        let value = serde_json::to_value(output).expect("json");
        assert_eq!(value["outcome"], "REFUSAL");
        assert!(value["profile_id"].is_null());
        assert!(value["profile_sha256"].is_null());
        assert_eq!(value["refusal"]["code"], "E_ROWCOUNT");
        assert_eq!(value["refusal"]["detail"]["file"], "old");
    }

    #[test]
    fn renders_no_real_change_with_empty_contributors() {
        let ctx = sample_context();
        let output = JsonOutput::no_real_change(ctx);
        let value = serde_json::to_value(output).expect("json");
        assert_eq!(value["outcome"], "NO_REAL_CHANGE");
        assert!(value["contributors"].as_array().expect("array").is_empty());
    }

    #[test]
    fn encodes_identifiers() {
        assert_eq!(encode_identifier_for_json(b"alpha"), "u8:alpha".to_string());
        assert_eq!(encode_identifier_for_json(b"\xff"), "hex:ff".to_string());
    }
}
