//! Pipeline orchestration: parse → align → diff → output (bd-22s)

#[cfg(feature = "cli")]
mod capsule;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::error::Error;
#[cfg(feature = "cli")]
use std::fs;
use std::io::Cursor;
use std::path::Path;

use cmdrvl_core::exact_decimal::ExactDecimal;
use csv::ByteRecord;
use serde_json::{Value, json};

use crate::alignment::key_discovery::{KeyRow, discover_key_candidates};
use crate::alignment::key_join::{
    KeyAlignedRow, KeyJoinError, KeyMembership, KeyValue, OwnedRecord, build_key_map_with_text,
    join_key_maps, join_overlapping_key_maps,
};
use crate::alignment::key_parse::parse_key_identifier;
use crate::alignment::shuffle::detect_shuffle;
use crate::api::{CompareOptions, KeyMode, MissingPolicy, Outcome};
#[cfg(feature = "cli")]
use crate::cli::args::Args;
use crate::csv::blank::is_blank_record;
use crate::csv::dialect::{DialectError, auto_detect};
use crate::csv::input::{
    EncodingIssue as InputEncodingIssue, UTF32_BE_BOM, UTF32_LE_BOM, guard_input_bytes,
};
use crate::csv::parser::{EscapeMode, build_reader, detect_escape_mode};
use crate::csv::records::normalize_record;
use crate::csv::sep::{SepScan, scan_first_non_blank_line};
use crate::diff::heap::OverflowQuantity;
use crate::diff::order::{CellId, RowId, TieBreaker};
use crate::format::ident_human::render_identifier_human;
use crate::format::ident_json::encode_identifier_json;
use crate::format::key::{
    display_key_component, encode_key_components_json, encode_key_label_json, render_key_human,
};
use crate::lock::LockReceipt;
#[cfg(feature = "cli")]
use crate::lock::{LockFailure, LockSet, LockfileError, merge_receipts};
use crate::normalize::headers::normalize_headers_with_aliases;
use crate::numeric::columns::{
    ColumnIntersection, ColumnTypingError, Side as ColumnSide, TypedRecord,
    detect_numeric_columns_with, intersect_headers,
};
use crate::numeric::exact::{
    CoverageDecision, abs_diff, checked_add, evaluate_coverage, to_output_f64,
};
use crate::numeric::missing::is_missing_token;
use crate::numeric::parse::parse_numeric;
use crate::output::human::header::{
    Alignment as HumanAlignment, CheckedCounts, ColumnCounts, DialectReceipt, HumanHeader,
    Profile as HumanProfile, RefusalHeader, Settings as HumanSettings,
    render_real_no_real_header_exact, render_refusal_header_exact,
};
use crate::output::human::no_real::render_no_real_body_exact;
use crate::output::human::real_change::{
    ExactRealChangeBody, ExactRealChangeColumnChange, ExactRealChangeContributor,
    RealChangeColumnChange, RealChangeFieldChange, render_real_change_body_exact,
};
use crate::output::human::refusal::{RefusalBody, render_refusal_body};
use crate::output::json::{
    Alignment as JsonAlignment, Audit as JsonAudit, CategoricalTransition, ColumnChange, Counts,
    DateShift, Dialect, DialectSide, ExactContributorValues, ExactOutputValues,
    FieldChange as JsonFieldChange, Files, JsonContext, JsonOutput, Metrics, MissingReport,
    NonNumericReport, NullityFlip, OutputMode as JsonOutputMode, Refusal as JsonRefusal, RowChurn,
    SkippedColumn, TextChurn,
};
use crate::profile::{ColumnRegistryRunInfo, ResolvedProfile};
#[cfg(feature = "cli")]
use crate::profile::{ResolveError, load_profile_from_path, resolve_profile_id};
use crate::redaction::{Marker, Namespace, RedactionKey, frame_components};
use crate::refusal::codes::RefusalCode;
use crate::refusal::details::{
    DelimiterHint, DialectSuggestion, EncodingIssue, FileSide, HeadersIssue, NamedDelimiter,
    RefusalDetail, RefusalKind, RerunPaths,
};
#[cfg(feature = "cli")]
use capsule::{
    CapsuleColumnChange, CapsuleContributor, CapsuleContributorSummary, CapsuleRunSummary,
};

pub struct PipelineResult {
    pub outcome: Outcome,
    pub output: String,
    pub profile: ProfileRunInfo,
    pub column_changes: Vec<ColumnChange>,
}

#[derive(Clone, Debug, Default)]
pub struct ProfileRunInfo {
    pub used: bool,
    pub profile_id: Option<String>,
    pub profile_sha256: Option<String>,
    pub column_registry: Option<ColumnRegistryRunInfo>,
    pub capsule_profile: Option<ResolvedProfile>,
    /// Lockfiles that verified the inputs (`--lock`). Carried here because this struct is
    /// already threaded to every JSON/witness render site.
    pub lock: Vec<LockReceipt>,
}

#[derive(Clone, Debug, Default)]
struct ActiveProfile {
    include_scope: Option<HashSet<Vec<u8>>>,
    key: Option<Vec<Vec<u8>>>,
    key_labels: Vec<String>,
    column_types: HashMap<Vec<u8>, String>,
    frozen_artifact: bool,
    header_aliases: Option<HashMap<Vec<u8>, Vec<u8>>>,
    info: ProfileRunInfo,
}

struct ParsedCsv {
    delimiter: u8,
    escape: EscapeMode,
    headers: Vec<Vec<u8>>,
    records: Vec<OwnedRecord>,
    text_cells: Vec<Vec<bool>>,
}

struct InputBytes {
    bytes: Vec<u8>,
    text_cells: Vec<Vec<bool>>,
}

struct RefusalPayload {
    code: RefusalCode,
    detail: RefusalDetail,
}

struct RefusalContext<'a> {
    key: Option<&'a [Vec<u8>]>,
    dialect_old: Option<DialectReceipt>,
    dialect_new: Option<DialectReceipt>,
    alignment: JsonAlignment,
    profile: ProfileRunInfo,
    counts: Counts,
    metrics: Metrics,
}

#[derive(Clone, Copy)]
struct RunContext<'a> {
    args: &'a CompareOptions,
    dialect_old: Option<DialectReceipt>,
    dialect_new: Option<DialectReceipt>,
    rerun_paths: RerunPaths<'a>,
    active_profile: &'a ActiveProfile,
    /// Operator key for keyed redaction markers (`RVL_REDACTION_KEY`); `None` means ordinal refs.
    redaction_key: Option<&'a RedactionKey>,
}

struct RealChangeRenderContext<'a> {
    details: &'a [ContributionDetail],
    column_change_stats: &'a BTreeMap<Vec<u8>, ColumnChangeStats>,
    total_change: &'a ExactDecimal,
    max_abs_delta: &'a ExactDecimal,
    coverage: f64,
    alignment_label: Option<&'a str>,
    field_details: &'a [FieldChangeDetail],
    redaction_key: Option<&'a RedactionKey>,
}

#[derive(Clone, Debug)]
struct RowRef {
    old_record: u64,
    new_record: u64,
    key: Option<KeyValue>,
}

impl RowRef {
    fn record_for(&self, side: ColumnSide) -> u64 {
        match side {
            ColumnSide::Old => self.old_record,
            ColumnSide::New => self.new_record,
        }
    }
}

impl KeyRow for OwnedRecord {
    fn field(&self, index: usize) -> &[u8] {
        self.get(index).map(|v| v.as_slice()).unwrap_or(b"")
    }
}

#[cfg(feature = "cli")]
pub fn run(args: &Args) -> Result<PipelineResult, Box<dyn Error>> {
    let options = CompareOptions::from_cli(args);
    run_with_sources(
        &options,
        InputSource::Path(&options.old_path),
        InputSource::Path(&options.new_path),
    )
}

/// Run the comparison engine over two already-loaded byte slices.
pub fn run_bytes(
    old: &[u8],
    new: &[u8],
    options: &CompareOptions,
) -> Result<PipelineResult, Box<dyn Error>> {
    run_with_sources(
        options,
        InputSource::Bytes {
            bytes: old,
            name: &options.old_name,
        },
        InputSource::Bytes {
            bytes: new,
            name: &options.new_name,
        },
    )
}

#[derive(Clone, Copy)]
enum InputSource<'a> {
    #[cfg(feature = "cli")]
    Path(&'a Path),
    Bytes {
        bytes: &'a [u8],
        name: &'a str,
    },
}

fn run_with_sources(
    options: &CompareOptions,
    old_source: InputSource<'_>,
    new_source: InputSource<'_>,
) -> Result<PipelineResult, Box<dyn Error>> {
    let old_path = options.old_name.clone();
    let new_path = options.new_name.clone();
    let rerun_paths = RerunPaths {
        old: &old_path,
        new: &new_path,
    };

    if options.missing_policy == MissingPolicy::SkipPartial && options.key_mode != KeyMode::Overlap
    {
        let refusal = RefusalPayload::with_default_next(
            RefusalCode::MissingPolicyRequiresOverlap,
            RefusalKind::MissingPolicyRequiresOverlap,
            rerun_paths,
        );
        return Ok(render_refusal(
            refusal,
            options,
            None,
            None,
            None,
            &ProfileRunInfo::default(),
        ));
    }

    if options.audit_fields && !options.exhaustive && !options.non_numeric {
        let refusal = RefusalPayload::with_default_next(
            RefusalCode::AuditFieldsRequiresExhaustive,
            RefusalKind::AuditFieldsRequiresExhaustive,
            rerun_paths,
        );
        return Ok(render_refusal(
            refusal,
            options,
            None,
            None,
            None,
            &ProfileRunInfo::default(),
        ));
    }

    // A set-but-unusable key is refused before any input is read, even with --explicit, and never
    // falls back to ordinal refs. `--non-numeric` output and, without `--explicit`, numeric
    // contributors (bd-u7n) carry redaction markers.
    let redaction_key = if options.non_numeric || !options.explicit {
        if let Some(reason) = options.redaction_key_error {
            let refusal = RefusalPayload::with_default_next(
                RefusalCode::RedactionKeyInvalid,
                RefusalKind::RedactionKeyInvalid { reason },
                rerun_paths,
            );
            return Ok(render_refusal(
                refusal,
                options,
                None,
                None,
                None,
                &ProfileRunInfo::default(),
            ));
        } else {
            options.redaction_key.clone()
        }
    } else {
        None
    };

    #[cfg(feature = "cli")]
    let mut active_profile = match resolve_active_profile(options, rerun_paths) {
        Ok(profile) => profile,
        Err(refusal) => {
            return Ok(render_refusal(
                *refusal,
                options,
                None,
                None,
                None,
                &ProfileRunInfo::default(),
            ));
        }
    };
    #[cfg(not(feature = "cli"))]
    let active_profile = ActiveProfile::default();

    if options.audit_fields && !options.non_numeric && !active_profile.info.used {
        let refusal = RefusalPayload::with_default_next(
            RefusalCode::AuditFieldsRequiresProfile,
            RefusalKind::AuditFieldsRequiresProfile,
            rerun_paths,
        );
        return Ok(render_refusal(
            refusal,
            options,
            None,
            None,
            None,
            &active_profile.info,
        ));
    }

    #[cfg(feature = "cli")]
    if !options.lock.is_empty() {
        match verify_locks(options, rerun_paths) {
            Ok(receipts) => active_profile.info.lock = receipts,
            Err(refusal) => {
                return Ok(render_refusal(
                    *refusal,
                    options,
                    None,
                    None,
                    None,
                    &active_profile.info,
                ));
            }
        }
    }

    let cli_key = match options.key.as_deref() {
        Some(key) => Some(vec![parse_key_identifier(key)?]),
        None => None,
    };
    if cli_key.is_some() && active_profile.key.is_some() {
        let refusal = RefusalPayload::with_default_next(
            RefusalCode::KeyConflict,
            RefusalKind::KeyConflict {
                key_flag: options.key.clone().unwrap_or_default(),
                profile_key: active_profile.key_labels.clone(),
            },
            rerun_paths,
        );
        return Ok(render_refusal(
            refusal,
            options,
            None,
            None,
            None,
            &active_profile.info,
        ));
    }
    let key_columns = cli_key.or_else(|| active_profile.key.clone());

    let old = match parse_csv(
        old_source,
        FileSide::Old,
        options.sheet_for(FileSide::Old),
        options.delimiter,
        rerun_paths,
        active_profile.header_aliases.as_ref(),
    ) {
        Ok(parsed) => parsed,
        Err(refusal) => {
            return Ok(render_refusal(
                *refusal,
                options,
                key_columns.as_deref(),
                None,
                None,
                &active_profile.info,
            ));
        }
    };

    let new = match parse_csv(
        new_source,
        FileSide::New,
        options.sheet_for(FileSide::New),
        options.delimiter,
        rerun_paths,
        active_profile.header_aliases.as_ref(),
    ) {
        Ok(parsed) => parsed,
        Err(refusal) => {
            return Ok(render_refusal(
                *refusal,
                options,
                key_columns.as_deref(),
                Some(dialect_receipt(&old)),
                None,
                &active_profile.info,
            ));
        }
    };

    let dialect_old = Some(dialect_receipt(&old));
    let dialect_new = Some(dialect_receipt(&new));
    let context = RunContext {
        args: options,
        dialect_old,
        dialect_new,
        rerun_paths,
        active_profile: &active_profile,
        redaction_key: redaction_key.as_ref(),
    };

    if let Some(keys) = key_columns.as_deref() {
        run_key_mode(keys, old, new, context)
    } else if options.key_mode == KeyMode::Overlap {
        let refusal = RefusalPayload::with_default_next(
            RefusalCode::NeedKey,
            RefusalKind::NeedKey {
                suggested_keys: Vec::new(),
            },
            rerun_paths,
        );
        Ok(render_refusal(
            refusal,
            options,
            None,
            dialect_old,
            dialect_new,
            &active_profile.info,
        ))
    } else {
        run_row_order(old, new, context)
    }
}

/// Verify both inputs against the `--lock` lockfiles, before any CSV parsing.
#[cfg(feature = "cli")]
fn verify_locks(
    args: &CompareOptions,
    rerun_paths: RerunPaths<'_>,
) -> Result<Vec<LockReceipt>, Box<RefusalPayload>> {
    let refuse = |code: RefusalCode, kind: RefusalKind| {
        Box::new(RefusalPayload::with_default_next(code, kind, rerun_paths))
    };
    let set = match LockSet::load(&args.lock) {
        Ok(set) => set,
        Err(LockfileError { lockfile, error }) => {
            return Err(refuse(
                RefusalCode::Io,
                RefusalKind::LockIo { lockfile, error },
            ));
        }
    };

    let mut receipts = Vec::new();
    for (side, path) in [
        (FileSide::Old, &args.old_path),
        (FileSide::New, &args.new_path),
    ] {
        let path_text = path.to_string_lossy().into_owned();
        match set.verify(path) {
            Ok(found) => merge_receipts(&mut receipts, found),
            Err(LockFailure::Lockfile { lockfile, error }) => {
                return Err(refuse(
                    RefusalCode::Io,
                    RefusalKind::LockIo { lockfile, error },
                ));
            }
            Err(LockFailure::InputUnreadable { error }) => {
                return Err(refuse(
                    RefusalCode::Io,
                    RefusalKind::Io { file: side, error },
                ));
            }
            Err(LockFailure::NotLocked) => {
                return Err(refuse(
                    RefusalCode::InputNotLocked,
                    RefusalKind::InputNotLocked {
                        file: side,
                        path: path_text,
                    },
                ));
            }
            Err(LockFailure::Drift {
                lockfile,
                expected_hash,
                actual_hash,
            }) => {
                return Err(refuse(
                    RefusalCode::InputDrift,
                    RefusalKind::InputDrift {
                        file: side,
                        path: path_text,
                        lockfile,
                        expected_hash,
                        actual_hash,
                    },
                ));
            }
        }
    }
    Ok(receipts)
}

#[cfg(feature = "cli")]
fn resolve_active_profile(
    args: &CompareOptions,
    rerun_paths: RerunPaths<'_>,
) -> Result<ActiveProfile, Box<RefusalPayload>> {
    if let (Some(profile_path), Some(profile_id)) =
        (args.profile.as_ref(), args.profile_id.as_ref())
    {
        return Err(Box::new(RefusalPayload::with_default_next(
            RefusalCode::AmbiguousProfile,
            RefusalKind::AmbiguousProfile {
                profile_path: profile_path.to_string_lossy().to_string(),
                profile_id: profile_id.clone(),
            },
            rerun_paths,
        )));
    }

    if let Some(profile_path) = args.profile.as_ref() {
        let selector = profile_path.to_string_lossy().to_string();
        let resolved = load_profile_from_path(profile_path)
            .map_err(|err| Box::new(map_profile_resolve_error(err, selector, rerun_paths)))?;
        return Ok(active_profile_from_resolved(resolved));
    }

    if let Some(profile_id) = args.profile_id.as_ref() {
        let resolved = resolve_profile_id(profile_id).map_err(|err| {
            Box::new(map_profile_resolve_error(
                err,
                profile_id.clone(),
                rerun_paths,
            ))
        })?;
        return Ok(active_profile_from_resolved(resolved));
    }

    Ok(ActiveProfile::default())
}

#[cfg(feature = "cli")]
fn map_profile_resolve_error(
    err: ResolveError,
    fallback_selector: String,
    rerun_paths: RerunPaths<'_>,
) -> RefusalPayload {
    match err {
        ResolveError::Registry {
            selector,
            column_registry,
            reason,
            file,
            ..
        } => RefusalPayload::with_default_next(
            RefusalCode::ProfileRegistry,
            RefusalKind::ProfileRegistry {
                profile: selector,
                column_registry,
                reason,
                file,
            },
            rerun_paths,
        ),
        ResolveError::NotFound { selector } | ResolveError::Invalid { selector, .. } => {
            RefusalPayload::with_default_next(
                RefusalCode::ProfileNotFound,
                RefusalKind::ProfileNotFound {
                    profile_id: if selector.is_empty() {
                        fallback_selector
                    } else {
                        selector
                    },
                },
                rerun_paths,
            )
        }
    }
}

#[cfg(feature = "cli")]
fn active_profile_from_resolved(profile: ResolvedProfile) -> ActiveProfile {
    let include_scope = Some(profile.include_set());
    let key = (!profile.key_columns.is_empty()).then(|| profile.key_columns.clone());
    let key_labels = profile.key_labels.clone();
    let column_types = profile.column_types.clone();
    // `profile freeze` emits both an immutable profile id and its source hash. Its generic
    // `text` metadata describes observed data, not an explicit rvl classification override.
    let frozen_artifact = profile.profile_id.is_some() && profile.profile_sha256.is_some();
    let header_aliases = profile
        .column_registry
        .as_ref()
        .map(|registry| registry.aliases.clone());
    let column_registry = profile
        .column_registry
        .as_ref()
        .map(|registry| ColumnRegistryRunInfo {
            reference: registry.reference.clone(),
            path: registry.resolved_path.to_string_lossy().to_string(),
            hash: registry.hash.clone(),
        });
    ActiveProfile {
        include_scope,
        key,
        key_labels,
        column_types,
        frozen_artifact,
        header_aliases,
        info: ProfileRunInfo {
            used: true,
            profile_id: profile.profile_id.clone(),
            profile_sha256: profile.profile_sha256.clone(),
            column_registry,
            capsule_profile: Some(profile),
            lock: Vec::new(),
        },
    }
}

fn run_key_mode(
    key_columns: &[Vec<u8>],
    old: ParsedCsv,
    new: ParsedCsv,
    context: RunContext<'_>,
) -> Result<PipelineResult, Box<dyn Error>> {
    let args = context.args;
    let dialect_old = context.dialect_old;
    let dialect_new = context.dialect_new;
    let rerun_paths = context.rerun_paths;
    let active_profile = context.active_profile;

    let old_key_indices = match find_key_indices(&old.headers, key_columns) {
        Ok(indices) => indices,
        Err(missing_key) => {
            let refusal = RefusalPayload::with_default_next(
                RefusalCode::NoKey,
                RefusalKind::NoKey {
                    key_column: missing_key.to_vec(),
                },
                rerun_paths,
            );
            return Ok(render_refusal(
                refusal,
                args,
                Some(key_columns),
                dialect_old,
                dialect_new,
                &active_profile.info,
            ));
        }
    };

    let new_key_indices = match find_key_indices(&new.headers, key_columns) {
        Ok(indices) => indices,
        Err(missing_key) => {
            let refusal = RefusalPayload::with_default_next(
                RefusalCode::NoKey,
                RefusalKind::NoKey {
                    key_column: missing_key.to_vec(),
                },
                rerun_paths,
            );
            return Ok(render_refusal(
                refusal,
                args,
                Some(key_columns),
                dialect_old,
                dialect_new,
                &active_profile.info,
            ));
        }
    };

    let rows_old = old.records.len() as u64;
    let rows_new = new.records.len() as u64;

    let old_map = match build_key_map_with_text(
        old.records
            .into_iter()
            .enumerate()
            .zip(old.text_cells)
            .map(|((idx, record), text)| ((idx + 1) as u64, record, text)),
        &old_key_indices,
    ) {
        Ok(map) => map,
        Err(err) => {
            let refusal = map_key_join_error(err, FileSide::Old, key_columns, rerun_paths);
            return Ok(render_refusal(
                refusal,
                args,
                Some(key_columns),
                dialect_old,
                dialect_new,
                &active_profile.info,
            ));
        }
    };

    let new_map = match build_key_map_with_text(
        new.records
            .into_iter()
            .enumerate()
            .zip(new.text_cells)
            .map(|((idx, record), text)| ((idx + 1) as u64, record, text)),
        &new_key_indices,
    ) {
        Ok(map) => map,
        Err(err) => {
            let refusal = map_key_join_error(err, FileSide::New, key_columns, rerun_paths);
            return Ok(render_refusal(
                refusal,
                args,
                Some(key_columns),
                dialect_old,
                dialect_new,
                &active_profile.info,
            ));
        }
    };

    let (aligned, membership) = if args.key_mode == KeyMode::Overlap {
        let (rows, membership) = join_overlapping_key_maps(old_map, new_map);
        (rows, Some(membership))
    } else {
        (
            match join_key_maps(old_map, new_map) {
                Ok(rows) => rows,
                Err(err) => {
                    let refusal = map_key_join_error(err, FileSide::New, key_columns, rerun_paths);
                    return Ok(render_refusal(
                        refusal,
                        args,
                        Some(key_columns),
                        dialect_old,
                        dialect_new,
                        &active_profile.info,
                    ));
                }
            },
            None,
        )
    };

    if aligned.is_empty() && args.key_mode == KeyMode::Overlap {
        let refusal = RefusalPayload::with_default_next(
            RefusalCode::NoOverlap,
            RefusalKind::NoOverlap { rows_old, rows_new },
            rerun_paths,
        );
        let mut alignment = JsonAlignment::key(key_columns);
        alignment.key_membership = membership
            .as_ref()
            .map(|m| json_key_membership(m, args.explicit));
        return Ok(render_refusal_with_context(
            refusal,
            args,
            RefusalContext {
                key: Some(key_columns),
                dialect_old,
                dialect_new,
                alignment,
                profile: active_profile.info.clone(),
                counts: Counts {
                    rows_old: Some(rows_old),
                    rows_new: Some(rows_new),
                    rows_aligned: Some(0),
                    ..Counts::default()
                },
                metrics: Metrics::default(),
            },
        ));
    }

    run_diff(
        AlignmentContext::Key {
            key_columns: key_columns.to_vec(),
            rows_old,
            rows_new,
            key_rows: aligned,
            membership,
        },
        old.headers,
        new.headers,
        context,
    )
}

fn run_row_order(
    old: ParsedCsv,
    new: ParsedCsv,
    context: RunContext<'_>,
) -> Result<PipelineResult, Box<dyn Error>> {
    let args = context.args;
    let dialect_old = context.dialect_old;
    let dialect_new = context.dialect_new;
    let rerun_paths = context.rerun_paths;
    let active_profile = context.active_profile;

    if old.records.len() != new.records.len() {
        let suggested_keys = discover_key_candidates(
            &old.headers,
            &new.headers,
            old.records.iter(),
            new.records.iter(),
        )
        .into_iter()
        .map(|candidate| candidate.name)
        .take(3)
        .collect();

        let refusal = RefusalPayload::with_default_next(
            RefusalCode::RowCount,
            RefusalKind::RowCount {
                rows_old: old.records.len() as u64,
                rows_new: new.records.len() as u64,
                suggested_keys,
            },
            rerun_paths,
        );
        let intersection = scope_intersection(
            intersect_headers(&old.headers, &new.headers, &[]),
            active_profile.include_scope.as_ref(),
        );
        let counts = Counts {
            rows_old: Some(old.records.len() as u64),
            rows_new: Some(new.records.len() as u64),
            rows_aligned: None,
            columns_old: Some(count_columns(
                &old.headers,
                &[],
                active_profile.include_scope.as_ref(),
            )),
            columns_new: Some(count_columns(
                &new.headers,
                &[],
                active_profile.include_scope.as_ref(),
            )),
            columns_common: Some(intersection.common.len() as u64),
            columns_old_only: Some(intersection.old_only.len() as u64),
            columns_new_only: Some(intersection.new_only.len() as u64),
            ..Counts::default()
        };
        let context = RefusalContext {
            key: None,
            dialect_old,
            dialect_new,
            alignment: JsonAlignment::row_order(),
            profile: active_profile.info.clone(),
            counts,
            metrics: Metrics::default(),
        };
        return Ok(render_refusal_with_context(refusal, args, context));
    }

    run_diff(
        AlignmentContext::RowOrder {
            old_rows: old.records,
            new_rows: new.records,
            old_text_cells: old.text_cells,
            new_text_cells: new.text_cells,
        },
        old.headers,
        new.headers,
        context,
    )
}

enum AlignmentContext {
    Key {
        key_columns: Vec<Vec<u8>>,
        rows_old: u64,
        rows_new: u64,
        key_rows: Vec<KeyAlignedRow>,
        membership: Option<KeyMembership>,
    },
    RowOrder {
        old_rows: Vec<OwnedRecord>,
        new_rows: Vec<OwnedRecord>,
        old_text_cells: Vec<Vec<bool>>,
        new_text_cells: Vec<Vec<bool>>,
    },
}

impl AlignmentContext {
    fn json_alignment(&self, explicit: bool) -> JsonAlignment {
        match self {
            Self::Key {
                key_columns,
                membership,
                ..
            } => {
                let mut alignment = JsonAlignment::key(key_columns);
                alignment.key_membership = membership
                    .as_ref()
                    .map(|m| json_key_membership(m, explicit));
                alignment
            }
            Self::RowOrder { .. } => JsonAlignment::row_order(),
        }
    }
}

fn json_key_membership(
    membership: &KeyMembership,
    explicit: bool,
) -> crate::output::json::KeyMembership {
    crate::output::json::KeyMembership {
        verdict_scope: "continuing_rows",
        overlap_count: membership.overlap_count,
        old_only_count: membership.old_only_count,
        new_only_count: membership.new_only_count,
        old_only_samples: explicit.then(|| {
            membership
                .old_only_samples
                .iter()
                .map(|key| encode_key_components_json(key))
                .collect()
        }),
        new_only_samples: explicit.then(|| {
            membership
                .new_only_samples
                .iter()
                .map(|key| encode_key_components_json(key))
                .collect()
        }),
    }
}

fn run_diff(
    alignment: AlignmentContext,
    old_headers: Vec<Vec<u8>>,
    new_headers: Vec<Vec<u8>>,
    context: RunContext<'_>,
) -> Result<PipelineResult, Box<dyn Error>> {
    let args = context.args;
    let dialect_old = context.dialect_old;
    let dialect_new = context.dialect_new;
    let rerun_paths = context.rerun_paths;
    let active_profile = context.active_profile;

    let alignment_key_columns = match &alignment {
        AlignmentContext::Key { key_columns, .. } => Some(key_columns.as_slice()),
        AlignmentContext::RowOrder { .. } => None,
    };
    let excluded_key_columns = alignment_key_columns.unwrap_or(&[]);

    let intersection = scope_intersection(
        intersect_headers(&old_headers, &new_headers, excluded_key_columns),
        active_profile.include_scope.as_ref(),
    );

    let (rows_old, rows_new, rows_aligned) = match &alignment {
        AlignmentContext::Key {
            rows_old,
            rows_new,
            key_rows,
            ..
        } => (*rows_old, *rows_new, key_rows.len() as u64),
        AlignmentContext::RowOrder {
            old_rows, new_rows, ..
        } => {
            let rows_old = old_rows.len() as u64;
            let rows_new = new_rows.len() as u64;
            (rows_old, rows_new, rows_old.min(rows_new))
        }
    };

    let skip_partial = args.missing_policy == MissingPolicy::SkipPartial;
    let mut skipped = skip_partial.then(|| PartialMissing::new(context.redaction_key));
    let numeric_columns = match &alignment {
        AlignmentContext::Key { key_rows, .. } => {
            let rows = key_rows.iter().map(|row| {
                (
                    RowRef {
                        old_record: row.old.record_number,
                        new_record: row.new.record_number,
                        key: Some(row.key.clone()),
                    },
                    TypedRecord {
                        fields: row.old.fields.as_slice(),
                        text_fields: row.old.text_fields.as_slice(),
                    },
                    TypedRecord {
                        fields: row.new.fields.as_slice(),
                        text_fields: row.new.text_fields.as_slice(),
                    },
                )
            });
            match detect_numeric_columns_with(
                &intersection.common,
                rows,
                args.non_numeric || skip_partial,
            ) {
                Ok(columns) => columns,
                Err(err) => {
                    let refusal = map_column_error(err, rerun_paths);
                    return Ok(render_refusal(
                        refusal,
                        args,
                        alignment_key_columns,
                        dialect_old,
                        dialect_new,
                        &active_profile.info,
                    ));
                }
            }
        }
        AlignmentContext::RowOrder {
            old_rows,
            new_rows,
            old_text_cells,
            new_text_cells,
        } => {
            let rows = old_rows
                .iter()
                .zip(new_rows.iter())
                .zip(old_text_cells.iter().zip(new_text_cells.iter()))
                .enumerate()
                .map(|(idx, ((old_row, new_row), (old_text, new_text)))| {
                    let record = (idx + 1) as u64;
                    (
                        RowRef {
                            old_record: record,
                            new_record: record,
                            key: None,
                        },
                        TypedRecord {
                            fields: old_row.as_slice(),
                            text_fields: old_text.as_slice(),
                        },
                        TypedRecord {
                            fields: new_row.as_slice(),
                            text_fields: new_text.as_slice(),
                        },
                    )
                });
            match detect_numeric_columns_with(&intersection.common, rows, args.non_numeric) {
                Ok(columns) => columns,
                Err(err) => {
                    let refusal = map_column_error(err, rerun_paths);
                    return Ok(render_refusal(
                        refusal,
                        args,
                        alignment_key_columns,
                        dialect_old,
                        dialect_new,
                        &active_profile.info,
                    ));
                }
            }
        }
    };

    let audit_fields_mode = args.audit_fields || args.non_numeric;
    let audit_mode = args.exhaustive || args.non_numeric;
    let field_columns = if args.non_numeric {
        non_numeric_columns_with_overrides(
            &intersection.common,
            &numeric_columns,
            &active_profile.column_types,
        )
    } else if args.audit_fields {
        non_numeric_columns(&intersection.common, &numeric_columns)
    } else {
        Vec::new()
    };

    if numeric_columns.is_empty() && !audit_fields_mode {
        let refusal = RefusalPayload::with_default_next(
            RefusalCode::NoNumeric,
            RefusalKind::NoNumeric,
            rerun_paths,
        );
        let mut alignment_mode = alignment.json_alignment(args.explicit);
        alignment_mode.missing = skipped.map(|skipped| skipped.report(args.explicit));
        let counts = Counts {
            rows_old: Some(rows_old),
            rows_new: Some(rows_new),
            rows_aligned: Some(rows_aligned),
            columns_old: Some(count_columns(
                &old_headers,
                excluded_key_columns,
                active_profile.include_scope.as_ref(),
            )),
            columns_new: Some(count_columns(
                &new_headers,
                excluded_key_columns,
                active_profile.include_scope.as_ref(),
            )),
            columns_common: Some(intersection.common.len() as u64),
            columns_old_only: Some(intersection.old_only.len() as u64),
            columns_new_only: Some(intersection.new_only.len() as u64),
            numeric_columns: Some(0),
            numeric_cells_checked: Some(0),
            numeric_cells_changed: Some(0),
        };
        let context = RefusalContext {
            key: alignment_key_columns,
            dialect_old,
            dialect_new,
            alignment: alignment_mode,
            profile: active_profile.info.clone(),
            counts,
            metrics: Metrics::default(),
        };
        return Ok(render_refusal_with_context(refusal, args, context));
    }

    if let AlignmentContext::RowOrder {
        old_rows, new_rows, ..
    } = &alignment
    {
        let detection = detect_shuffle(&old_headers, &new_headers, old_rows, new_rows);
        if detection.reordered {
            let refusal = RefusalPayload::with_default_next(
                RefusalCode::NeedKey,
                RefusalKind::NeedKey {
                    suggested_keys: detection.suggested_keys,
                },
                rerun_paths,
            );
            let context = RefusalContext {
                key: alignment_key_columns,
                dialect_old,
                dialect_new,
                alignment: alignment.json_alignment(args.explicit),
                profile: active_profile.info.clone(),
                counts: Counts {
                    rows_old: Some(rows_old),
                    rows_new: Some(rows_new),
                    rows_aligned: Some(rows_aligned),
                    columns_old: Some(count_columns(
                        &old_headers,
                        excluded_key_columns,
                        active_profile.include_scope.as_ref(),
                    )),
                    columns_new: Some(count_columns(
                        &new_headers,
                        excluded_key_columns,
                        active_profile.include_scope.as_ref(),
                    )),
                    columns_common: Some(intersection.common.len() as u64),
                    columns_old_only: Some(intersection.old_only.len() as u64),
                    columns_new_only: Some(intersection.new_only.len() as u64),
                    numeric_columns: Some(numeric_columns.len() as u64),
                    numeric_cells_checked: None,
                    numeric_cells_changed: None,
                },
                metrics: Metrics::default(),
            };
            return Ok(render_refusal_with_context(refusal, args, context));
        }
    }

    let zero = ExactDecimal::parse("0").expect("zero decimal");
    let mut total_change = zero.clone();
    let mut max_abs_delta = zero.clone();
    let mut top = Vec::new();
    let mut tie_breaker = TieBreaker::default();
    let tolerance = args.tolerance_decimal().clone();
    let mut numeric_cells_changed = 0u64;
    let mut numeric_pairs = 0u64;
    let mut exhaustive_details = Vec::new();
    let mut column_change_stats = BTreeMap::new();
    let mut last_contributing_cell = None;
    {
        let mut exact_cells = ExactAccumulator {
            total_change: &mut total_change,
            max_abs_delta: &mut max_abs_delta,
            top: &mut top,
            numeric_cells_changed: &mut numeric_cells_changed,
            exhaustive_details: &mut exhaustive_details,
            column_change_stats: &mut column_change_stats,
            tolerance: &tolerance,
            last_contributing_cell: &mut last_contributing_cell,
        };

        match &alignment {
            AlignmentContext::Key { key_rows, .. } => {
                for row in key_rows.iter() {
                    let row_id = RowId::key(row.key.clone());
                    let mut row_skipped = false;
                    for column in &numeric_columns {
                        let old_raw = row
                            .old
                            .fields
                            .get(column.old_index)
                            .map(|v| v.as_slice())
                            .unwrap_or(b"");
                        let new_raw = row
                            .new
                            .fields
                            .get(column.new_index)
                            .map(|v| v.as_slice())
                            .unwrap_or(b"");
                        let old_missing = is_missing_token(old_raw);
                        let new_missing = is_missing_token(new_raw);
                        if old_missing && new_missing {
                            continue;
                        }
                        if let Some(skipped) = &mut skipped
                            && (old_missing || new_missing)
                        {
                            skipped.record_cell(&column.name, old_missing);
                            row_skipped = true;
                            continue;
                        }
                        if row
                            .old
                            .text_fields
                            .get(column.old_index)
                            .copied()
                            .unwrap_or(false)
                            || row
                                .new
                                .text_fields
                                .get(column.new_index)
                                .copied()
                                .unwrap_or(false)
                        {
                            continue;
                        }
                        let cell_id = CellId::new(row_id.clone(), column.name.clone());
                        let old_val = match parse_numeric(old_raw) {
                            Ok(Some(value)) => value,
                            Ok(None) => continue,
                            Err(_) => {
                                return Ok(render_refusal(
                                    numeric_overflow_refusal(
                                        Some((cell_id, OverflowQuantity::Input)),
                                        rerun_paths,
                                    ),
                                    args,
                                    alignment_key_columns,
                                    dialect_old,
                                    dialect_new,
                                    &active_profile.info,
                                ));
                            }
                        };
                        let new_val = match parse_numeric(new_raw) {
                            Ok(Some(value)) => value,
                            Ok(None) => continue,
                            Err(_) => {
                                return Ok(render_refusal(
                                    numeric_overflow_refusal(
                                        Some((cell_id, OverflowQuantity::Input)),
                                        rerun_paths,
                                    ),
                                    args,
                                    alignment_key_columns,
                                    dialect_old,
                                    dialect_new,
                                    &active_profile.info,
                                ));
                            }
                        };
                        numeric_pairs += 1;
                        if let Err(quantity) = exact_cells.observe(
                            cell_id,
                            old_val,
                            new_val,
                            tie_breaker.next_value(),
                            args.exhaustive,
                            args.max_audit_changes,
                        ) {
                            return Ok(render_refusal(
                                numeric_overflow_refusal(Some(quantity), rerun_paths),
                                args,
                                alignment_key_columns,
                                dialect_old,
                                dialect_new,
                                &active_profile.info,
                            ));
                        }
                    }
                    if row_skipped && let Some(skipped) = &mut skipped {
                        skipped.record_key(&row.key, args.explicit);
                    }
                }
            }
            AlignmentContext::RowOrder {
                old_rows,
                new_rows,
                old_text_cells,
                new_text_cells,
            } => {
                for (idx, (old_row, new_row)) in old_rows.iter().zip(new_rows.iter()).enumerate() {
                    let row_id = RowId::row_index(idx + 1);
                    for column in &numeric_columns {
                        let old_raw = old_row
                            .get(column.old_index)
                            .map(|v| v.as_slice())
                            .unwrap_or(b"");
                        let new_raw = new_row
                            .get(column.new_index)
                            .map(|v| v.as_slice())
                            .unwrap_or(b"");
                        if is_missing_token(old_raw) && is_missing_token(new_raw) {
                            continue;
                        }
                        if old_text_cells
                            .get(idx)
                            .and_then(|row| row.get(column.old_index))
                            .copied()
                            .unwrap_or(false)
                            || new_text_cells
                                .get(idx)
                                .and_then(|row| row.get(column.new_index))
                                .copied()
                                .unwrap_or(false)
                        {
                            continue;
                        }
                        let cell_id = CellId::new(row_id.clone(), column.name.clone());
                        let old_val = match parse_numeric(old_raw) {
                            Ok(Some(value)) => value,
                            Ok(None) => continue,
                            Err(_) => {
                                return Ok(render_refusal(
                                    numeric_overflow_refusal(
                                        Some((cell_id, OverflowQuantity::Input)),
                                        rerun_paths,
                                    ),
                                    args,
                                    alignment_key_columns,
                                    dialect_old,
                                    dialect_new,
                                    &active_profile.info,
                                ));
                            }
                        };
                        let new_val = match parse_numeric(new_raw) {
                            Ok(Some(value)) => value,
                            Ok(None) => continue,
                            Err(_) => {
                                return Ok(render_refusal(
                                    numeric_overflow_refusal(
                                        Some((cell_id, OverflowQuantity::Input)),
                                        rerun_paths,
                                    ),
                                    args,
                                    alignment_key_columns,
                                    dialect_old,
                                    dialect_new,
                                    &active_profile.info,
                                ));
                            }
                        };
                        if let Err(quantity) = exact_cells.observe(
                            cell_id,
                            old_val,
                            new_val,
                            tie_breaker.next_value(),
                            args.exhaustive,
                            args.max_audit_changes,
                        ) {
                            return Ok(render_refusal(
                                numeric_overflow_refusal(Some(quantity), rerun_paths),
                                args,
                                alignment_key_columns,
                                dialect_old,
                                dialect_new,
                                &active_profile.info,
                            ));
                        }
                    }
                }
            }
        }
    }

    let mut field_audit = if audit_fields_mode {
        collect_field_changes(&alignment, &field_columns, args.max_audit_changes)
    } else {
        FieldChangeAudit::default()
    };
    let numeric_nullity_flips = if args.non_numeric {
        scan_numeric_nullity(
            &alignment,
            &numeric_columns,
            args.max_audit_changes,
            &mut field_audit,
        )
    } else {
        Vec::new()
    };
    let audit_changes = numeric_cells_changed.saturating_add(field_audit.changed);

    top.sort_by(exact_contributor_order);
    let contributions: Vec<ExactDecimal> = top.iter().map(|c| c.contribution.clone()).collect();

    let top_k_coverage = if !total_change.is_zero() {
        if args.exhaustive && numeric_cells_changed <= args.max_audit_changes {
            Some(total_change.clone())
        } else {
            let top_total = contributions
                .iter()
                .try_fold(zero.clone(), |sum, value| checked_add(&sum, value));
            match top_total {
                Ok(top_total) => Some(top_total),
                Err(_) => {
                    return Ok(render_refusal(
                        numeric_overflow_refusal(None, rerun_paths),
                        args,
                        alignment_key_columns,
                        dialect_old,
                        dialect_new,
                        &active_profile.info,
                    ));
                }
            }
        }
    } else {
        None
    };

    let mut alignment_mode = alignment.json_alignment(args.explicit);
    alignment_mode.missing = skipped.map(|skipped| skipped.report(args.explicit));

    let counts = Counts {
        rows_old: Some(rows_old),
        rows_new: Some(rows_new),
        rows_aligned: Some(rows_aligned),
        columns_old: Some(count_columns(
            &old_headers,
            excluded_key_columns,
            active_profile.include_scope.as_ref(),
        )),
        columns_new: Some(count_columns(
            &new_headers,
            excluded_key_columns,
            active_profile.include_scope.as_ref(),
        )),
        columns_common: Some(intersection.common.len() as u64),
        columns_old_only: Some(intersection.old_only.len() as u64),
        columns_new_only: Some(intersection.new_only.len() as u64),
        numeric_columns: Some(numeric_columns.len() as u64),
        numeric_cells_checked: Some(if skip_partial {
            numeric_pairs
        } else {
            rows_aligned * numeric_columns.len() as u64
        }),
        numeric_cells_changed: Some(numeric_cells_changed),
    };

    let metrics = Metrics {
        total_change: exact_output(&total_change),
        max_abs_delta: exact_output(&max_abs_delta),
        top_k_coverage: top_k_coverage
            .as_ref()
            .and_then(|coverage| crate::numeric::exact::ratio_f64(coverage, &total_change).ok()),
    };

    if skip_partial && numeric_pairs == 0 {
        let refusal = RefusalPayload::with_default_next(
            RefusalCode::NoNumericComparisons,
            RefusalKind::NoNumericComparisons,
            rerun_paths,
        );
        return Ok(render_refusal_with_context(
            refusal,
            args,
            RefusalContext {
                key: alignment_key_columns,
                dialect_old,
                dialect_new,
                alignment: alignment_mode,
                profile: active_profile.info.clone(),
                counts,
                metrics: Metrics::default(),
            },
        ));
    }

    let alignment_label = alignment_key_columns.map(render_key_human);

    // Core arithmetic has already produced the exact total. Coverage is the one intentionally
    // f64-derived presentation ratio; a ratio failure remains a typed refusal, while a value that
    // only exceeds f64 output range is rendered through the exact parallel report below.
    let coverage = match evaluate_coverage(&contributions, &total_change, args.threshold_decimal())
    {
        Ok(coverage) => coverage,
        Err(_) => {
            let refusal = numeric_overflow_refusal(None, rerun_paths);
            let mut counts = counts.clone();
            counts.numeric_cells_checked = None;
            counts.numeric_cells_changed = None;
            let context = RefusalContext {
                key: alignment_key_columns,
                dialect_old,
                dialect_new,
                alignment: alignment_mode,
                profile: active_profile.info.clone(),
                counts,
                metrics: Metrics::default(),
            };
            return Ok(render_refusal_with_context(refusal, args, context));
        }
    };
    if audit_mode && audit_changes > args.max_audit_changes {
        let refusal = RefusalPayload::with_default_next(
            RefusalCode::AuditLimit,
            RefusalKind::AuditLimit {
                changed_cells: audit_changes,
                max_audit_changes: args.max_audit_changes,
            },
            rerun_paths,
        );
        let mut counts = counts.clone();
        counts.numeric_cells_changed = None;
        let context = RefusalContext {
            key: alignment_key_columns,
            dialect_old,
            dialect_new,
            alignment: alignment_mode,
            profile: active_profile.info.clone(),
            counts,
            metrics,
        };
        return Ok(render_refusal_with_context(refusal, args, context));
    }

    if audit_mode {
        sort_field_change_details(&mut field_audit.details);
        let field_changes = if audit_fields_mode {
            Some(build_json_field_changes(
                &field_audit.details,
                args.explicit,
                args.non_numeric,
            ))
        } else {
            None
        };
        let non_numeric = args.non_numeric.then(|| {
            let mut report = build_non_numeric_report(
                &alignment,
                &field_columns,
                &active_profile.column_types,
                active_profile.frozen_artifact,
                args.explicit,
                context.redaction_key,
            );
            for (name, became_null, became_non_null) in numeric_nullity_flips {
                report.nullity_flips.push(NullityFlip {
                    column: non_numeric_label(&name, args.explicit),
                    became_null,
                    became_non_null,
                });
            }
            report
                .nullity_flips
                .sort_by(|left, right| left.column.cmp(&right.column));
            report
        });
        let ctx = json_context_with_field_changes(
            args,
            alignment_mode,
            dialect_old,
            dialect_new,
            &active_profile.info,
            counts,
            metrics,
            field_audit.changed,
            field_changes,
            non_numeric,
        );
        let non_numeric_changed = ctx
            .non_numeric
            .as_ref()
            .is_some_and(non_numeric_report_has_change);
        if total_change.is_zero() && field_audit.changed == 0 && !non_numeric_changed {
            return Ok(render_no_real_change(
                args,
                ctx,
                alignment_label.as_deref(),
                &max_abs_delta,
            ));
        }
        sort_contribution_details(&mut exhaustive_details);
        return Ok(render_real_change(
            args,
            ctx,
            RealChangeRenderContext {
                details: &exhaustive_details,
                column_change_stats: &column_change_stats,
                total_change: &total_change,
                max_abs_delta: &max_abs_delta,
                coverage: 1.0,
                alignment_label: alignment_label.as_deref(),
                field_details: &field_audit.details,
                redaction_key: context.redaction_key,
            },
        ));
    }

    match coverage {
        // Already refused above. If that ever changes, this still refuses: never a verdict.
        CoverageDecision::NoChange => {
            let ctx = json_context(
                args,
                alignment_mode,
                dialect_old,
                dialect_new,
                &active_profile.info,
                counts,
                metrics,
            );
            Ok(render_no_real_change(
                args,
                ctx,
                alignment_label.as_deref(),
                &max_abs_delta,
            ))
        }
        CoverageDecision::Diffuse { top_k } => {
            let top_k_coverage = match crate::numeric::exact::ratio_f64(&top_k, &total_change) {
                Ok(value) => value,
                Err(_) => {
                    let context = RefusalContext {
                        key: alignment_key_columns,
                        dialect_old,
                        dialect_new,
                        alignment: alignment_mode,
                        profile: active_profile.info.clone(),
                        counts,
                        metrics: Metrics::default(),
                    };
                    return Ok(render_refusal_with_context(
                        numeric_overflow_refusal(None, rerun_paths),
                        args,
                        context,
                    ));
                }
            };
            let refusal = RefusalPayload::with_default_next(
                RefusalCode::Diffuse,
                RefusalKind::Diffuse {
                    top_k_coverage,
                    threshold: args.threshold,
                },
                rerun_paths,
            );
            let context = RefusalContext {
                key: alignment_key_columns,
                dialect_old,
                dialect_new,
                alignment: alignment_mode,
                profile: active_profile.info.clone(),
                counts,
                metrics,
            };
            Ok(render_refusal_with_context(refusal, args, context))
        }
        CoverageDecision::Explainable { cutoff, coverage } => {
            let coverage = match crate::numeric::exact::ratio_f64(&coverage, &total_change) {
                Ok(value) => value,
                Err(_) => {
                    let context = RefusalContext {
                        key: alignment_key_columns,
                        dialect_old,
                        dialect_new,
                        alignment: alignment_mode,
                        profile: active_profile.info.clone(),
                        counts,
                        metrics: Metrics::default(),
                    };
                    return Ok(render_refusal_with_context(
                        numeric_overflow_refusal(None, rerun_paths),
                        args,
                        context,
                    ));
                }
            };
            let details = match collect_details(
                &alignment,
                &numeric_columns,
                &top[..cutoff],
                args.tolerance_decimal(),
            ) {
                Ok(details) => details,
                Err((cell, quantity)) => {
                    let context = RefusalContext {
                        key: alignment_key_columns,
                        dialect_old,
                        dialect_new,
                        alignment: alignment_mode,
                        profile: active_profile.info.clone(),
                        counts,
                        metrics: Metrics::default(),
                    };
                    return Ok(render_refusal_with_context(
                        numeric_overflow_refusal(Some((cell, quantity)), rerun_paths),
                        args,
                        context,
                    ));
                }
            };
            let ctx = json_context(
                args,
                alignment_mode,
                dialect_old,
                dialect_new,
                &active_profile.info,
                counts,
                metrics,
            );
            Ok(render_real_change(
                args,
                ctx,
                RealChangeRenderContext {
                    details: &details,
                    column_change_stats: &column_change_stats,
                    total_change: &total_change,
                    max_abs_delta: &max_abs_delta,
                    coverage,
                    alignment_label: alignment_label.as_deref(),
                    field_details: &[],
                    redaction_key: context.redaction_key,
                },
            ))
        }
    }
}

/// Raw input bytes. CSV/TSV and unknown extensions are read as-is. JSONL, Parquet and XLSX/XLS
/// go through the shared tabular reader and arrive here as canonical CSV bytes (see
/// `tabular_input`), so everything after this point is the unchanged CSV pipeline.
fn read_input_bytes(
    source: InputSource<'_>,
    file_side: FileSide,
    sheet: Option<&str>,
    forced_delimiter: Option<u8>,
    rerun_paths: RerunPaths<'_>,
) -> Result<InputBytes, Box<RefusalPayload>> {
    #[cfg(not(feature = "tabular"))]
    let _ = (sheet, forced_delimiter);
    #[cfg(not(any(feature = "cli", feature = "tabular")))]
    let _ = (file_side, rerun_paths);
    #[cfg(any(feature = "cli", feature = "tabular"))]
    let io_refusal = |error: String| {
        Box::new(RefusalPayload::with_default_next(
            RefusalCode::Io,
            RefusalKind::Io {
                file: file_side,
                error,
            },
            rerun_paths,
        ))
    };
    match source {
        InputSource::Bytes { bytes, name } => {
            #[cfg(not(feature = "tabular"))]
            let _ = name;
            #[cfg(feature = "tabular")]
            if crate::tabular_input::is_tabular_name(name) {
                return crate::tabular_input::render_bytes_as_csv(
                    bytes,
                    name,
                    sheet,
                    forced_delimiter.unwrap_or(b','),
                )
                .map(|rendered| InputBytes {
                    bytes: rendered.bytes,
                    text_cells: rendered.text_cells,
                })
                .map_err(|refusal| {
                    if refusal.is_io {
                        return io_refusal(refusal.detail);
                    }
                    Box::new(RefusalPayload::with_default_next(
                        RefusalCode::InputFormat,
                        RefusalKind::InputFormat {
                            file: file_side,
                            tabular_code: refusal.code,
                            detail: refusal.detail,
                            context: refusal.context,
                        },
                        rerun_paths,
                    ))
                });
            }
            Ok(InputBytes {
                bytes: bytes.to_vec(),
                text_cells: Vec::new(),
            })
        }
        #[cfg(feature = "cli")]
        InputSource::Path(path) => {
            #[cfg(feature = "cli")]
            {
                #[cfg(feature = "tabular")]
                if crate::tabular_input::is_tabular_path(path).is_some() {
                    return crate::tabular_input::read_as_csv(
                        path,
                        sheet,
                        forced_delimiter.unwrap_or(b','),
                    )
                    .map(|rendered| InputBytes {
                        bytes: rendered.bytes,
                        text_cells: rendered.text_cells,
                    })
                    .map_err(|refusal| {
                        if refusal.is_io {
                            return io_refusal(refusal.detail);
                        }
                        Box::new(RefusalPayload::with_default_next(
                            RefusalCode::InputFormat,
                            RefusalKind::InputFormat {
                                file: file_side,
                                tabular_code: refusal.code,
                                detail: refusal.detail,
                                context: refusal.context,
                            },
                            rerun_paths,
                        ))
                    });
                }
                fs::read(path)
                    .map(|bytes| InputBytes {
                        bytes,
                        text_cells: Vec::new(),
                    })
                    .map_err(|err| io_refusal(err.to_string()))
            }
            #[cfg(not(feature = "cli"))]
            {
                let _ = path;
                Err(io_refusal(
                    "filesystem inputs require the `cli` feature".to_owned(),
                ))
            }
        }
    }
}

fn parse_csv(
    source: InputSource<'_>,
    file_side: FileSide,
    sheet: Option<&str>,
    forced_delimiter: Option<u8>,
    rerun_paths: RerunPaths<'_>,
    header_aliases: Option<&HashMap<Vec<u8>, Vec<u8>>>,
) -> Result<ParsedCsv, Box<RefusalPayload>> {
    let input = read_input_bytes(source, file_side, sheet, forced_delimiter, rerun_paths)?;

    let guarded = guard_input_bytes(&input.bytes).map_err(|issue| {
        Box::new(RefusalPayload::with_default_next(
            RefusalCode::Encoding,
            RefusalKind::Encoding {
                file: file_side,
                issue: map_encoding_issue(&input.bytes, issue),
            },
            rerun_paths,
        ))
    })?;

    let mut skip_sep = false;
    let mut sep_delimiter = None;
    match scan_first_non_blank_line(guarded.split(|byte| *byte == b'\n')) {
        SepScan::Directive { delimiter, .. } => {
            sep_delimiter = Some(delimiter);
            skip_sep = true;
        }
        SepScan::FirstNonBlank { .. } | SepScan::NoLines => {}
    }

    let (delimiter, escape) = if let Some(forced) = forced_delimiter {
        let mut cursor = Cursor::new(guarded);
        let escape = detect_escape_mode(&mut cursor, forced).map_err(|err| {
            Box::new(RefusalPayload::with_default_next(
                RefusalCode::CsvParse,
                RefusalKind::CsvParse {
                    file: file_side,
                    line: err.line,
                    column: None,
                },
                rerun_paths,
            ))
        })?;
        (forced, escape)
    } else if let Some(sep) = sep_delimiter {
        let mut cursor = Cursor::new(guarded);
        let escape = detect_escape_mode(&mut cursor, sep).map_err(|err| {
            Box::new(RefusalPayload::with_default_next(
                RefusalCode::CsvParse,
                RefusalKind::CsvParse {
                    file: file_side,
                    line: err.line,
                    column: None,
                },
                rerun_paths,
            ))
        })?;
        (sep, escape)
    } else {
        match auto_detect(guarded) {
            Ok(dialect) => (dialect.delimiter, dialect.escape),
            Err(err) => return Err(Box::new(map_dialect_error(err, file_side, rerun_paths))),
        }
    };

    let mut reader = build_reader(Cursor::new(guarded), delimiter, escape);
    let mut record = ByteRecord::new();
    let mut header: Option<Vec<Vec<u8>>> = None;
    let mut records = Vec::new();
    let mut text_cells = Vec::new();
    let mut data_index: u64 = 0;
    let mut skipped_sep = !skip_sep;

    loop {
        match reader.read_byte_record(&mut record) {
            Ok(true) => {
                if header.is_none() {
                    if is_blank_record(&record) && record.len() == 1 {
                        continue;
                    }
                    if !skipped_sep {
                        skipped_sep = true;
                        continue;
                    }
                    let normalized = normalize_headers_with_aliases(record.iter(), header_aliases)
                        .map_err(|err| {
                            Box::new(RefusalPayload::with_default_next(
                                RefusalCode::Headers,
                                RefusalKind::Headers {
                                    file: file_side,
                                    issue: HeadersIssue::Duplicate { name: err.name },
                                },
                                rerun_paths,
                            ))
                        })?;
                    header = Some(normalized);
                    continue;
                }

                if is_blank_record(&record) {
                    continue;
                }

                data_index += 1;
                let header_len = header.as_ref().map(|h| h.len()).unwrap_or(0);
                let normalized =
                    normalize_record(&record, header_len, data_index).map_err(|err| {
                        Box::new(RefusalPayload::with_default_next(
                            RefusalCode::Headers,
                            RefusalKind::Headers {
                                file: file_side,
                                issue: HeadersIssue::ExtraFields {
                                    record: err.record_number,
                                },
                            },
                            rerun_paths,
                        ))
                    })?;
                records.push(owned_record(normalized));
                let mut row_text = input
                    .text_cells
                    .get((data_index - 1) as usize)
                    .cloned()
                    .unwrap_or_default();
                row_text.resize(header_len, false);
                row_text.truncate(header_len);
                text_cells.push(row_text);
            }
            Ok(false) => break,
            Err(err) => {
                return Err(Box::new(RefusalPayload::with_default_next(
                    RefusalCode::CsvParse,
                    RefusalKind::CsvParse {
                        file: file_side,
                        line: err.position().map(|pos| pos.line()),
                        column: None,
                    },
                    rerun_paths,
                )));
            }
        }
    }

    let headers = match header {
        Some(headers) => headers,
        None => {
            return Err(Box::new(RefusalPayload::with_default_next(
                RefusalCode::Headers,
                RefusalKind::Headers {
                    file: file_side,
                    issue: HeadersIssue::MissingHeader,
                },
                rerun_paths,
            )));
        }
    };

    Ok(ParsedCsv {
        delimiter,
        escape,
        headers,
        records,
        text_cells,
    })
}

fn owned_record(normalized: crate::csv::records::NormalizedRecord<'_>) -> OwnedRecord {
    let mut fields = Vec::with_capacity(normalized.len());
    for idx in 0..normalized.len() {
        fields.push(normalized.field(idx).to_vec());
    }
    fields
}

fn map_dialect_error(
    err: DialectError,
    file_side: FileSide,
    paths: RerunPaths<'_>,
) -> RefusalPayload {
    match err {
        DialectError::NoHeader => RefusalPayload::with_default_next(
            RefusalCode::Headers,
            RefusalKind::Headers {
                file: file_side,
                issue: HeadersIssue::MissingHeader,
            },
            paths,
        ),
        DialectError::CsvParse { error } => RefusalPayload::with_default_next(
            RefusalCode::CsvParse,
            RefusalKind::CsvParse {
                file: file_side,
                line: error.as_ref().and_then(|err| err.line),
                column: None,
            },
            paths,
        ),
        DialectError::Ambiguous { tied } => RefusalPayload::with_default_next(
            RefusalCode::Dialect,
            RefusalKind::Dialect {
                file: file_side,
                tied_delimiters: tied.clone(),
                suggestion: DialectSuggestion::SepDirective(tied.first().copied().unwrap_or(b',')),
            },
            paths,
        ),
        DialectError::SingleColumn { delimiter } => RefusalPayload::with_default_next(
            RefusalCode::Dialect,
            RefusalKind::Dialect {
                file: file_side,
                tied_delimiters: vec![delimiter],
                suggestion: DialectSuggestion::ForceDelimiter(delimiter_hint(delimiter)),
            },
            paths,
        ),
    }
}

fn delimiter_hint(delimiter: u8) -> DelimiterHint {
    match delimiter {
        b',' => DelimiterHint::Named(NamedDelimiter::Comma),
        b'\t' => DelimiterHint::Named(NamedDelimiter::Tab),
        b';' => DelimiterHint::Named(NamedDelimiter::Semicolon),
        b'|' => DelimiterHint::Named(NamedDelimiter::Pipe),
        b'^' => DelimiterHint::Named(NamedDelimiter::Caret),
        other => DelimiterHint::Byte(other),
    }
}

fn find_key_indices<'a>(
    headers: &[Vec<u8>],
    key_columns: &'a [Vec<u8>],
) -> Result<Vec<usize>, &'a [u8]> {
    key_columns
        .iter()
        .map(|key| {
            headers
                .iter()
                .position(|name| name.as_slice() == key.as_slice())
                .ok_or(key.as_slice())
        })
        .collect()
}

fn map_key_join_error(
    err: KeyJoinError,
    file: FileSide,
    key_columns: &[Vec<u8>],
    paths: RerunPaths<'_>,
) -> RefusalPayload {
    match err {
        KeyJoinError::EmptyKey {
            record_number,
            component_index,
        } => {
            let key_column = key_columns
                .get(component_index)
                .cloned()
                .unwrap_or_default();
            RefusalPayload::with_default_next(
                RefusalCode::KeyEmpty,
                RefusalKind::KeyEmpty {
                    file,
                    record: record_number,
                    key_column,
                },
                paths,
            )
        }
        KeyJoinError::DuplicateKey {
            key: key_value,
            second_record,
            ..
        } => RefusalPayload::with_default_next(
            RefusalCode::KeyDup,
            RefusalKind::KeyDup {
                file,
                record: second_record,
                key_value,
            },
            paths,
        ),
        KeyJoinError::KeySetMismatch {
            missing_count,
            extra_count,
            missing_samples,
            extra_samples,
        } => RefusalPayload::with_default_next(
            RefusalCode::KeyMismatch,
            RefusalKind::KeyMismatch {
                missing_in_new: missing_count,
                extra_in_new: extra_count,
                missing_samples,
                extra_samples,
            },
            paths,
        ),
        KeyJoinError::NumericParse {
            record_number,
            component_index,
            ..
        } => RefusalPayload::with_default_next(
            RefusalCode::NumericOverflow,
            RefusalKind::NumericOverflow {
                quantity: OverflowQuantity::Input,
                column: key_columns.get(component_index).cloned(),
                key_value: None,
                record: Some(record_number),
            },
            paths,
        ),
    }
}

fn numeric_overflow_refusal(
    overflow: Option<(CellId, OverflowQuantity)>,
    paths: RerunPaths<'_>,
) -> RefusalPayload {
    let (column, key_value, record, quantity) = match overflow {
        Some((cell, quantity)) => {
            let (key_value, record) = match cell.row_id {
                RowId::Key(components) => (Some(components), None),
                RowId::RowIndex(index) => (None, Some(index as u64)),
            };
            (Some(cell.column), key_value, record, quantity)
        }
        None => (None, None, None, OverflowQuantity::TotalChange),
    };
    RefusalPayload::with_default_next(
        RefusalCode::NumericOverflow,
        RefusalKind::NumericOverflow {
            quantity,
            column,
            key_value,
            record,
        },
        paths,
    )
}

fn map_column_error(err: ColumnTypingError<RowRef>, paths: RerunPaths<'_>) -> RefusalPayload {
    match err {
        ColumnTypingError::NumericParse(detail) => RefusalPayload::with_default_next(
            RefusalCode::NumericOverflow,
            RefusalKind::NumericOverflow {
                quantity: OverflowQuantity::Input,
                column: Some(detail.column),
                key_value: detail.row_id.key.clone(),
                record: detail
                    .row_id
                    .key
                    .is_none()
                    .then(|| detail.row_id.record_for(detail.side)),
            },
            paths,
        ),
        ColumnTypingError::MixedTypes(detail) => {
            let file = match detail.side {
                ColumnSide::Old => FileSide::Old,
                ColumnSide::New => FileSide::New,
            };
            let key_value = detail.row_id.key.clone();
            RefusalPayload::with_default_next(
                RefusalCode::MixedTypes,
                RefusalKind::MixedTypes {
                    file,
                    record: if key_value.is_some() {
                        None
                    } else {
                        Some(detail.row_id.record_for(detail.side))
                    },
                    column: detail.column,
                    value: detail.value,
                    key_value,
                },
                paths,
            )
        }
        ColumnTypingError::Missingness(detail) => {
            let present_side = match detail.missing_side {
                ColumnSide::Old => ColumnSide::New,
                ColumnSide::New => ColumnSide::Old,
            };
            let file = match present_side {
                ColumnSide::Old => FileSide::Old,
                ColumnSide::New => FileSide::New,
            };
            let key_value = detail.row_id.key.clone();
            RefusalPayload::with_default_next(
                RefusalCode::Missingness,
                RefusalKind::Missingness {
                    file,
                    record: if key_value.is_some() {
                        None
                    } else {
                        Some(detail.row_id.record_for(present_side))
                    },
                    column: detail.column,
                    value: detail.present_value,
                    key_value,
                },
                paths,
            )
        }
    }
}

fn render_refusal(
    refusal: RefusalPayload,
    args: &CompareOptions,
    key: Option<&[Vec<u8>]>,
    dialect_old: Option<DialectReceipt>,
    dialect_new: Option<DialectReceipt>,
    profile: &ProfileRunInfo,
) -> PipelineResult {
    let alignment_mode = match key {
        Some(key) => JsonAlignment::key(key),
        None => JsonAlignment::row_order(),
    };

    let context = RefusalContext {
        key,
        dialect_old,
        dialect_new,
        alignment: alignment_mode,
        profile: profile.clone(),
        counts: Counts::default(),
        metrics: Metrics::default(),
    };

    render_refusal_with_context(refusal, args, context)
}

fn render_refusal_with_context(
    mut refusal: RefusalPayload,
    args: &CompareOptions,
    context: RefusalContext<'_>,
) -> PipelineResult {
    // Zero retention: without --explicit no refusal prints cell values, key values or data column
    // names. An unusable RVL_REDACTION_KEY becomes its own data-free refusal, never a fallback.
    if !args.explicit && refusal.detail.carries_data() {
        match (&args.redaction_key_error, &args.redaction_key) {
            (Some(reason), _) => {
                let old_path = args.old_name.clone();
                let new_path = args.new_name.clone();
                refusal = RefusalPayload::with_default_next(
                    RefusalCode::RedactionKeyInvalid,
                    RefusalKind::RedactionKeyInvalid { reason },
                    RerunPaths {
                        old: &old_path,
                        new: &new_path,
                    },
                );
            }
            (None, key) => {
                let mut marker = Marker::new(key.as_ref());
                refusal.detail = refusal.detail.redact(&mut marker);
            }
        }
    }

    let old_display = display_name(Path::new(&args.old_name));
    let new_display = display_name(Path::new(&args.new_name));

    #[cfg(feature = "cli")]
    let next_command = if refusal.code == RefusalCode::KeyMismatch {
        let mut overlap_args = args.clone();
        overlap_args.key_mode = KeyMode::Overlap;
        let command =
            capsule::build_comparison_command(&overlap_args, &args.old_name, &args.new_name, false);
        refusal.detail.next = command.clone();
        Some(command)
    } else if refusal.code == RefusalCode::InputDrift {
        // The default next step for drift is a literal, runnable `lock verify` invocation.
        Some(refusal.detail.next.clone())
    } else {
        None
    };
    #[cfg(not(feature = "cli"))]
    let next_command = None;

    let result = if args.json {
        let ctx = json_context(
            args,
            context.alignment,
            context.dialect_old,
            context.dialect_new,
            &context.profile,
            context.counts,
            context.metrics,
        );
        let detail = refusal_detail_json(&refusal.detail);
        let mut refusal_json = JsonRefusal::new(refusal.code, refusal.code.reason(), detail);
        refusal_json.next_command = next_command;
        let output = crate::output::json::render_json_exact(
            &JsonOutput::refusal(ctx, refusal_json),
            &exact_output_values(args),
        )
        .unwrap_or_else(|_| "{}".to_string());
        PipelineResult {
            outcome: Outcome::Refusal,
            output,
            profile: context.profile.clone(),
            column_changes: Vec::new(),
        }
    } else {
        let mut lines = Vec::new();
        lines.push(format!("RVL ERROR ({})", refusal.code));
        lines.push(String::new());
        let alignment_label = context.key.map(render_key_human);
        let header = RefusalHeader {
            old_name: &old_display,
            new_name: &new_display,
            alignment: match alignment_label.as_deref() {
                Some(label) => HumanAlignment::Key { column: label },
                None => HumanAlignment::RowOrder,
            },
            profile: to_human_profile(&context.profile),
            dialect_old: context.dialect_old,
            dialect_new: context.dialect_new,
            settings: HumanSettings {
                threshold: args.threshold,
                tolerance: args.tolerance,
            },
        };
        lines.extend(render_refusal_header_exact(
            &header,
            &args.tolerance_decimal().to_normalized_string(),
        ));
        append_skipped_count(&mut lines, context.alignment.missing.as_ref());
        lines.push(String::new());
        let body = RefusalBody {
            code: refusal.code,
            detail: &refusal.detail,
            old_name: &old_display,
            new_name: &new_display,
        };
        lines.extend(render_refusal_body(&body));
        PipelineResult {
            outcome: Outcome::Refusal,
            output: lines.join("\n"),
            profile: context.profile.clone(),
            column_changes: Vec::new(),
        }
    };

    #[cfg(feature = "cli")]
    capsule::write_capsule(
        args,
        &result,
        &CapsuleRunSummary::refusal(refusal.code.to_string()),
    );
    result
}

fn render_no_real_change(
    args: &CompareOptions,
    ctx: JsonContext,
    alignment_label: Option<&str>,
    max_abs_delta: &ExactDecimal,
) -> PipelineResult {
    let run_profile = profile_from_json_context(&ctx);
    let arithmetic_zero = ExactDecimal::parse("0").expect("zero decimal");
    let result = if args.json {
        let output = crate::output::json::render_json_exact(
            &JsonOutput::no_real_change(ctx),
            &ExactOutputValues {
                total_change: Some(crate::numeric::exact::to_rvl_output_string(
                    &arithmetic_zero,
                )),
                max_abs_delta: Some(crate::numeric::exact::to_rvl_output_string(max_abs_delta)),
                ..exact_output_values(args)
            },
        )
        .unwrap_or_else(|_| "{}".to_string());
        PipelineResult {
            outcome: Outcome::NoRealChange,
            output,
            profile: run_profile.clone(),
            column_changes: Vec::new(),
        }
    } else {
        let old_display = display_name(Path::new(&args.old_name));
        let new_display = display_name(Path::new(&args.new_name));
        let mut lines = vec![
            "RVL".to_string(),
            String::new(),
            "NO REAL CHANGE".to_string(),
            String::new(),
        ];
        lines.extend(render_human_header_lines_exact(
            args,
            &ctx,
            alignment_label,
            &old_display,
            &new_display,
        ));
        append_skipped_count(&mut lines, ctx.alignment.missing.as_ref());
        lines.push(String::new());
        lines.extend(render_no_real_body_exact(
            &crate::numeric::exact::to_rvl_output_string(max_abs_delta),
            &args.tolerance_decimal().to_normalized_string(),
        ));
        PipelineResult {
            outcome: Outcome::NoRealChange,
            output: lines.join("\n"),
            profile: run_profile.clone(),
            column_changes: Vec::new(),
        }
    };

    #[cfg(feature = "cli")]
    capsule::write_capsule(args, &result, &CapsuleRunSummary::no_real_change());
    result
}

fn render_real_change(
    args: &CompareOptions,
    ctx: JsonContext,
    render_context: RealChangeRenderContext<'_>,
) -> PipelineResult {
    let RealChangeRenderContext {
        details,
        column_change_stats,
        total_change,
        max_abs_delta,
        coverage,
        alignment_label,
        field_details,
        redaction_key,
    } = render_context;
    let run_profile = profile_from_json_context(&ctx);
    let audit_mode = matches!(
        ctx.mode,
        Some(JsonOutputMode::ExhaustiveNumeric | JsonOutputMode::NonNumeric)
    );
    #[cfg(feature = "cli")]
    let contributor_summary = build_capsule_contributor_summary(details, total_change, coverage);

    let result = if args.json {
        let mut marker = Marker::new(redaction_key);
        let contributors =
            build_json_contributors(details, total_change, args.explicit, &mut marker);
        let column_changes =
            build_json_column_changes(column_change_stats, args.explicit, &mut marker);
        let mut ctx = ctx;
        ctx.column_changes = column_changes.clone();
        let output = crate::output::json::render_json_exact(
            &JsonOutput::real_change(ctx, contributors),
            &exact_output_values_for_real_change(
                args,
                total_change,
                max_abs_delta,
                details,
                column_change_stats,
            ),
        )
        .unwrap_or_else(|_| "{}".to_string());
        PipelineResult {
            outcome: Outcome::RealChange,
            output,
            profile: run_profile.clone(),
            column_changes,
        }
    } else {
        let old_display = display_name(Path::new(&args.old_name));
        let new_display = display_name(Path::new(&args.new_name));
        let mut lines = vec![
            "RVL".to_string(),
            String::new(),
            "REAL CHANGE".to_string(),
            String::new(),
        ];
        lines.extend(render_human_header_lines_exact(
            args,
            &ctx,
            alignment_label,
            &old_display,
            &new_display,
        ));
        append_skipped_count(&mut lines, ctx.alignment.missing.as_ref());
        lines.push(String::new());
        let mut marker = Marker::new(redaction_key);
        let exact_contributors =
            build_exact_human_contributors(details, total_change, args.explicit, &mut marker);
        let exact_column_changes =
            build_exact_human_column_changes(column_change_stats, args.explicit, &mut marker);
        let column_changes = build_human_column_changes(
            column_change_stats,
            args.explicit,
            &mut Marker::new(redaction_key),
        );
        let field_changes =
            build_human_field_changes(field_details, args.explicit, args.non_numeric);
        let body = ExactRealChangeBody {
            contributors: &exact_contributors,
            column_changes: &exact_column_changes,
            field_changes: &field_changes,
            coverage,
            threshold: args.threshold,
            explicit: args.explicit,
            audit_mode,
            audit_fields: args.audit_fields || args.non_numeric,
        };
        lines.extend(render_real_change_body_exact(&body));
        PipelineResult {
            outcome: Outcome::RealChange,
            output: lines.join("\n"),
            profile: run_profile.clone(),
            column_changes: column_changes
                .iter()
                .map(|change| ColumnChange {
                    column: change.label.clone(),
                    changed_cells: change.changed_cells,
                    max_abs_delta: change.max_abs_delta,
                })
                .collect(),
        }
    };

    #[cfg(feature = "cli")]
    if let (Some(contributor_summary), Some(column_changes)) = (
        contributor_summary,
        build_capsule_column_changes(column_change_stats, args.explicit, redaction_key),
    ) {
        capsule::write_capsule(
            args,
            &result,
            &CapsuleRunSummary::real_change(contributor_summary, column_changes),
        );
    }
    result
}

fn render_human_header_lines_exact(
    args: &CompareOptions,
    ctx: &JsonContext,
    alignment_label: Option<&str>,
    old_name: &str,
    new_name: &str,
) -> Vec<String> {
    let alignment = match alignment_label {
        Some(label) => HumanAlignment::Key { column: label },
        None => HumanAlignment::RowOrder,
    };

    let columns = ColumnCounts {
        common: ctx.counts.columns_common.unwrap_or(0),
        old_only: ctx.counts.columns_old_only.unwrap_or(0),
        new_only: ctx.counts.columns_new_only.unwrap_or(0),
    };

    let checked = CheckedCounts {
        rows: ctx.counts.rows_aligned.unwrap_or(0),
        numeric_columns: ctx.counts.numeric_columns.unwrap_or(0),
        cells: ctx.counts.numeric_cells_checked.unwrap_or(0),
    };

    let dialect_old = ctx
        .dialect
        .old
        .as_ref()
        .map(|dialect| DialectReceipt {
            delimiter: dialect.delimiter.as_bytes()[0],
            quote: dialect.quote.as_bytes()[0],
            escape: dialect.escape.as_ref().map(|s| s.as_bytes()[0]),
        })
        .unwrap_or(DialectReceipt {
            delimiter: b',',
            quote: b'"',
            escape: None,
        });
    let dialect_new = ctx
        .dialect
        .new
        .as_ref()
        .map(|dialect| DialectReceipt {
            delimiter: dialect.delimiter.as_bytes()[0],
            quote: dialect.quote.as_bytes()[0],
            escape: dialect.escape.as_ref().map(|s| s.as_bytes()[0]),
        })
        .unwrap_or(DialectReceipt {
            delimiter: b',',
            quote: b'"',
            escape: None,
        });
    let profile = profile_from_json_context(ctx);

    let header = HumanHeader {
        old_name,
        new_name,
        alignment,
        profile: to_human_profile(&profile),
        columns,
        checked,
        dialect_old,
        dialect_new,
        settings: HumanSettings {
            threshold: args.threshold,
            tolerance: args.tolerance,
        },
    };

    let mut lines =
        render_real_no_real_header_exact(&header, &args.tolerance_decimal().to_normalized_string());
    if let Some(membership) = ctx.alignment.key_membership.as_ref() {
        lines.push(format!(
            "Key membership: overlap={} old_only={} new_only={}",
            membership.overlap_count, membership.old_only_count, membership.new_only_count
        ));
        lines.push(
            "Verdict scope: continuing rows only; added/removed rows are excluded.".to_string(),
        );
        if let Some(samples) = &membership.old_only_samples {
            lines.push(format!(
                "Removed key samples: {}",
                serde_json::to_string(samples).expect("key samples serialize")
            ));
        }
        if let Some(samples) = &membership.new_only_samples {
            lines.push(format!(
                "Added key samples: {}",
                serde_json::to_string(samples).expect("key samples serialize")
            ));
        }
    }
    lines
}

fn json_context(
    args: &CompareOptions,
    alignment: JsonAlignment,
    dialect_old: Option<DialectReceipt>,
    dialect_new: Option<DialectReceipt>,
    profile: &ProfileRunInfo,
    counts: Counts,
    metrics: Metrics,
) -> JsonContext {
    json_context_with_field_changes(
        args,
        alignment,
        dialect_old,
        dialect_new,
        profile,
        counts,
        metrics,
        0,
        None,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn json_context_with_field_changes(
    args: &CompareOptions,
    alignment: JsonAlignment,
    dialect_old: Option<DialectReceipt>,
    dialect_new: Option<DialectReceipt>,
    profile: &ProfileRunInfo,
    counts: Counts,
    metrics: Metrics,
    field_changes_emitted: u64,
    field_changes: Option<Vec<JsonFieldChange>>,
    non_numeric: Option<NonNumericReport>,
) -> JsonContext {
    let audit = if args.exhaustive || args.non_numeric {
        counts
            .numeric_cells_changed
            .map(|numeric_changes_emitted| JsonAudit {
                numeric_changes_emitted,
                field_changes_emitted,
                truncated: false,
            })
    } else {
        None
    };
    JsonContext {
        files: Files {
            old: args.old_name.clone(),
            new: args.new_name.clone(),
        },
        alignment,
        dialect: Dialect {
            old: dialect_old
                .map(|dialect| DialectSide::new(dialect.delimiter, dialect.quote, dialect.escape)),
            new: dialect_new
                .map(|dialect| DialectSide::new(dialect.delimiter, dialect.quote, dialect.escape)),
        },
        profile_used: profile.used,
        profile_id: profile.profile_id.clone(),
        profile_sha256: profile.profile_sha256.clone(),
        profile_column_registry: profile.column_registry.clone(),
        capsule_profile: profile.capsule_profile.clone(),
        lock: profile.lock.clone(),
        mode: if args.non_numeric {
            Some(JsonOutputMode::NonNumeric)
        } else if args.exhaustive {
            Some(JsonOutputMode::ExhaustiveNumeric)
        } else {
            None
        },
        audit,
        threshold: args.threshold,
        tolerance: args.tolerance,
        counts,
        metrics,
        column_changes: Vec::new(),
        field_changes,
        non_numeric,
    }
}

fn profile_from_json_context(ctx: &JsonContext) -> ProfileRunInfo {
    ProfileRunInfo {
        used: ctx.profile_used,
        profile_id: ctx.profile_id.clone(),
        profile_sha256: ctx.profile_sha256.clone(),
        column_registry: ctx.profile_column_registry.clone(),
        capsule_profile: ctx.capsule_profile.clone(),
        lock: ctx.lock.clone(),
    }
}

fn to_human_profile<'a>(profile: &'a ProfileRunInfo) -> Option<HumanProfile<'a>> {
    if !profile.used {
        return None;
    }
    match profile.profile_id.as_deref() {
        Some(profile_id) => Some(HumanProfile::Id {
            profile_id,
            profile_sha256: profile.profile_sha256.as_deref(),
        }),
        None => Some(HumanProfile::Draft),
    }
}

/// Without `--explicit`, the marker of a contributor's row identity (one ref per key TUPLE, the
/// length-framed components; or the row position) and of its column name. Called once per
/// contributor in rank (emission) order, so ordinals never follow value or name bytes (bd-u7n).
fn mark_contributor(marker: &mut Marker<'_>, id: &CellId) -> (String, String) {
    let row_bytes = match &id.row_id {
        RowId::RowIndex(index) => index.to_string().into_bytes(),
        RowId::Key(components) => {
            let display_key: Vec<Vec<u8>> = components
                .iter()
                .map(|component| display_key_component(component).to_vec())
                .collect();
            frame_components(&display_key)
        }
    };
    let row = marker.mark(Namespace::Row, &row_bytes);
    let column = marker.mark(Namespace::Column, &id.column);
    (row, column)
}

fn exact_legacy_f64(value: &ExactDecimal) -> f64 {
    crate::numeric::exact::to_output_f64(value).unwrap_or(0.0)
}

fn exact_ratio(numerator: &ExactDecimal, denominator: &ExactDecimal) -> f64 {
    crate::numeric::exact::ratio_f64(numerator, denominator).unwrap_or(0.0)
}

fn exact_output_values(args: &CompareOptions) -> ExactOutputValues {
    ExactOutputValues {
        threshold: crate::numeric::exact::to_rvl_output_string(args.threshold_decimal()),
        tolerance: crate::numeric::exact::to_rvl_output_string(args.tolerance_decimal()),
        ..ExactOutputValues::default()
    }
}

fn exact_output_values_for_real_change(
    args: &CompareOptions,
    total_change: &ExactDecimal,
    max_abs_delta: &ExactDecimal,
    details: &[ContributionDetail],
    column_change_stats: &BTreeMap<Vec<u8>, ColumnChangeStats>,
) -> ExactOutputValues {
    let mut values = exact_output_values(args);
    values.total_change = Some(crate::numeric::exact::to_rvl_output_string(total_change));
    values.max_abs_delta = Some(crate::numeric::exact::to_rvl_output_string(max_abs_delta));
    if args.explicit {
        values.contributors = details
            .iter()
            .map(|detail| ExactContributorValues {
                old: Some(crate::numeric::exact::to_rvl_output_string(&detail.old)),
                new: Some(crate::numeric::exact::to_rvl_output_string(&detail.new)),
                delta: Some(crate::numeric::exact::to_rvl_output_string(&detail.delta)),
                contribution: Some(crate::numeric::exact::to_rvl_output_string(
                    &detail.contribution,
                )),
            })
            .collect();
        values.column_max_abs_delta = column_change_stats
            .values()
            .map(|stats| {
                Some(crate::numeric::exact::to_rvl_output_string(
                    &stats.max_abs_delta,
                ))
            })
            .collect();
    }
    values
}

fn build_exact_human_contributors(
    details: &[ContributionDetail],
    total_change: &ExactDecimal,
    explicit: bool,
    marker: &mut Marker<'_>,
) -> Vec<ExactRealChangeContributor> {
    details
        .iter()
        .map(|detail| ExactRealChangeContributor {
            label: if explicit {
                render_cell_label(&detail.id)
            } else {
                let (row, column) = mark_contributor(marker, &detail.id);
                format!("{row}.{column}")
            },
            old: detail.old.to_normalized_string(),
            new: detail.new.to_normalized_string(),
            delta: detail.delta.to_normalized_string(),
            share: exact_ratio(&detail.contribution, total_change),
        })
        .collect()
}

fn build_exact_human_column_changes(
    stats: &BTreeMap<Vec<u8>, ColumnChangeStats>,
    explicit: bool,
    marker: &mut Marker<'_>,
) -> Vec<ExactRealChangeColumnChange> {
    stats
        .iter()
        .map(|(column, stats)| ExactRealChangeColumnChange {
            label: if explicit {
                render_identifier_human(column)
            } else {
                marker.mark(Namespace::Column, column)
            },
            changed_cells: stats.changed_cells,
            max_abs_delta: explicit.then_some(crate::numeric::exact::to_rvl_output_string(
                &stats.max_abs_delta,
            )),
            legacy_max_abs_delta: explicit.then_some(stats.legacy_max_abs_delta).flatten(),
        })
        .collect()
}

fn build_json_contributors(
    details: &[ContributionDetail],
    total_change: &ExactDecimal,
    explicit: bool,
    marker: &mut Marker<'_>,
) -> Vec<crate::output::json::Contributor> {
    let mut contributors = Vec::with_capacity(details.len());
    let mut cumulative = 0.0;
    for detail in details {
        let share = exact_ratio(&detail.contribution, total_change);
        cumulative += share;
        if !explicit {
            let (row, column) = mark_contributor(marker, &detail.id);
            contributors.push(crate::output::json::Contributor::redacted(
                row, column, share, cumulative,
            ));
            continue;
        }
        let (row_id, row_key) = encode_row_id_json(&detail.id.row_id);
        contributors.push(crate::output::json::Contributor::new(
            row_id,
            row_key,
            &detail.id.column,
            exact_legacy_f64(&detail.old),
            exact_legacy_f64(&detail.new),
            exact_legacy_f64(&detail.delta),
            exact_legacy_f64(&detail.contribution),
            share,
            cumulative,
            explicit,
        ));
    }
    contributors
}

fn build_human_column_changes(
    stats: &BTreeMap<Vec<u8>, ColumnChangeStats>,
    explicit: bool,
    marker: &mut Marker<'_>,
) -> Vec<RealChangeColumnChange> {
    stats
        .iter()
        .map(|(column, stats)| RealChangeColumnChange {
            label: if explicit {
                render_identifier_human(column)
            } else {
                marker.mark(Namespace::Column, column)
            },
            changed_cells: stats.changed_cells,
            max_abs_delta: explicit.then_some(exact_legacy_f64(&stats.max_abs_delta)),
        })
        .collect()
}

fn build_json_column_changes(
    stats: &BTreeMap<Vec<u8>, ColumnChangeStats>,
    explicit: bool,
    marker: &mut Marker<'_>,
) -> Vec<ColumnChange> {
    stats
        .iter()
        .map(|(column, stats)| ColumnChange {
            column: if explicit {
                encode_identifier_json(column)
            } else {
                marker.mark(Namespace::Column, column)
            },
            changed_cells: stats.changed_cells,
            max_abs_delta: explicit.then_some(exact_legacy_f64(&stats.max_abs_delta)),
        })
        .collect()
}

#[cfg(feature = "cli")]
fn build_capsule_column_changes(
    stats: &BTreeMap<Vec<u8>, ColumnChangeStats>,
    explicit: bool,
    redaction_key: Option<&RedactionKey>,
) -> Option<Vec<CapsuleColumnChange>> {
    let mut marker = Marker::new(redaction_key);
    stats
        .iter()
        .map(|(column, stats)| {
            let max_abs_delta = if explicit {
                Some(
                    serde_json::value::RawValue::from_string(
                        stats.max_abs_delta.to_normalized_string(),
                    )
                    .ok()?,
                )
            } else {
                None
            };
            Some(CapsuleColumnChange {
                column: if explicit {
                    encode_identifier_json(column)
                } else {
                    marker.mark(Namespace::Column, column)
                },
                changed_cells: stats.changed_cells,
                max_abs_delta,
            })
        })
        .collect()
}

fn build_json_field_changes(
    details: &[FieldChangeDetail],
    explicit: bool,
    redact_identifiers: bool,
) -> Vec<JsonFieldChange> {
    details
        .iter()
        .map(|detail| {
            let (row_id, row_key) = encode_row_id_json(&detail.id.row_id);
            if redact_identifiers && !explicit {
                JsonFieldChange {
                    row_id: "redacted".to_string(),
                    row_key: None,
                    column: "[REDACTED]".to_string(),
                    old: None,
                    new: None,
                }
            } else {
                JsonFieldChange::new(
                    row_id,
                    row_key,
                    &detail.id.column,
                    &detail.old,
                    &detail.new,
                    explicit,
                )
            }
        })
        .collect()
}

fn build_human_field_changes(
    details: &[FieldChangeDetail],
    explicit: bool,
    redact_identifiers: bool,
) -> Vec<RealChangeFieldChange> {
    details
        .iter()
        .map(|detail| RealChangeFieldChange {
            label: if redact_identifiers && !explicit {
                "[REDACTED]".to_string()
            } else {
                render_cell_label(&detail.id)
            },
            old: if redact_identifiers && !explicit {
                "[REDACTED]".to_string()
            } else {
                render_identifier_human(&detail.old)
            },
            new: if redact_identifiers && !explicit {
                "[REDACTED]".to_string()
            } else {
                render_identifier_human(&detail.new)
            },
        })
        .collect()
}

/// Old and new raw cell bytes of a changed non-numeric cell.
type TransitionKey = (Vec<u8>, Vec<u8>);

/// How one row is identified inside a transition. Explicit output prints a readable label; the
/// default keeps the raw identity bytes only in memory until they become a redaction marker.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum RowIdent {
    Label(String),
    Opaque(Vec<u8>),
}

impl RowIdent {
    fn into_label(self) -> String {
        match self {
            Self::Label(label) => label,
            Self::Opaque(bytes) => encode_identifier_json(&bytes),
        }
    }
}

/// One `(old -> new)` transition in a column: how many rows made it, when it first appeared in
/// the traversal, and which rows (each with the traversal position where it first appeared).
struct TransitionStat {
    count: u64,
    first_seen: u64,
    rows: BTreeMap<RowIdent, u64>,
}

/// A categorical transition waiting for its markers (or explicit labels).
struct PendingTransition {
    column: String,
    old: Vec<u8>,
    new: Vec<u8>,
    count: u64,
    rows: Vec<RowIdent>,
}

#[derive(Default)]
struct NonNumericColumnStats {
    non_null_values: u64,
    parsed_date_values: u64,
    distinct_values: BTreeSet<Vec<u8>>,
    date_deltas: BTreeMap<i64, u64>,
    transitions: BTreeMap<TransitionKey, TransitionStat>,
    changed_rows: u64,
    byte_length_delta: i64,
    became_null: u64,
    became_non_null: u64,
}

fn build_non_numeric_report(
    alignment: &AlignmentContext,
    columns: &[crate::numeric::columns::CommonColumn],
    column_types: &HashMap<Vec<u8>, String>,
    frozen_artifact: bool,
    explicit: bool,
    redaction_key: Option<&RedactionKey>,
) -> NonNumericReport {
    let mut stats = (0..columns.len())
        .map(|_| NonNumericColumnStats::default())
        .collect::<Vec<_>>();

    match alignment {
        AlignmentContext::Key { key_rows, .. } => {
            for (row_seq, row) in key_rows.iter().enumerate() {
                let row_seq = row_seq as u64;
                let row_token = non_numeric_row_token(Some(row.key.as_ref()), 0, explicit);
                for (index, column) in columns.iter().enumerate() {
                    let old_raw = row
                        .old
                        .fields
                        .get(column.old_index)
                        .map(|value| value.as_slice())
                        .unwrap_or(b"");
                    let new_raw = row
                        .new
                        .fields
                        .get(column.new_index)
                        .map(|value| value.as_slice())
                        .unwrap_or(b"");
                    update_non_numeric_stats(
                        &mut stats[index],
                        old_raw,
                        new_raw,
                        &row_token,
                        row_seq,
                    );
                }
            }
        }
        AlignmentContext::RowOrder {
            old_rows, new_rows, ..
        } => {
            for (row_index, (old_row, new_row)) in old_rows.iter().zip(new_rows.iter()).enumerate()
            {
                let row_seq = row_index as u64;
                let row_token = non_numeric_row_token(None, row_index + 1, explicit);
                for (index, column) in columns.iter().enumerate() {
                    let old_raw = old_row
                        .get(column.old_index)
                        .map(|value| value.as_slice())
                        .unwrap_or(b"");
                    let new_raw = new_row
                        .get(column.new_index)
                        .map(|value| value.as_slice())
                        .unwrap_or(b"");
                    update_non_numeric_stats(
                        &mut stats[index],
                        old_raw,
                        new_raw,
                        &row_token,
                        row_seq,
                    );
                }
            }
        }
    }

    let mut date_shifts = Vec::new();
    let mut pending_transitions = Vec::new();
    let mut text_churn = Vec::new();
    let mut nullity_flips = Vec::new();

    for (column, stats) in columns.iter().zip(stats) {
        let column_label = non_numeric_label(&column.name, explicit);
        if stats.became_null > 0 || stats.became_non_null > 0 {
            nullity_flips.push(NullityFlip {
                column: column_label.clone(),
                became_null: stats.became_null,
                became_non_null: stats.became_non_null,
            });
        }

        let override_type = column_types.get(&column.name).map(String::as_str);
        let override_type =
            override_type.filter(|column_type| !(frozen_artifact && *column_type == "text"));
        let is_date = match override_type {
            Some("date") => true,
            Some("categorical" | "text") => false,
            _ => {
                stats.non_null_values > 0
                    && stats.parsed_date_values.saturating_mul(100)
                        >= stats.non_null_values.saturating_mul(95)
            }
        };
        let is_categorical = match override_type {
            Some("categorical") => true,
            Some("date" | "text") => false,
            _ => {
                stats.distinct_values.len() <= 32
                    || (stats.non_null_values > 0
                        && (stats.distinct_values.len() as u64).saturating_mul(5)
                            <= stats.non_null_values)
            }
        };

        if is_date {
            for (delta_days, changed_rows) in stats.date_deltas {
                date_shifts.push(DateShift {
                    column: column_label.clone(),
                    delta_days,
                    changed_rows,
                });
            }
        } else if is_categorical {
            // Data order (first appearance), never value order: in the default output the order
            // decides the ordinal numbers, and sorting by value bytes would leak their ordering.
            let mut transitions: Vec<_> = stats.transitions.into_iter().collect();
            transitions.sort_by_key(|(_, stat)| stat.first_seen);
            for ((old, new), stat) in transitions {
                let mut rows: Vec<(RowIdent, u64)> = stat.rows.into_iter().collect();
                if !explicit {
                    rows.sort_by_key(|(_, seq)| *seq);
                }
                pending_transitions.push(PendingTransition {
                    column: column_label.clone(),
                    old,
                    new,
                    count: stat.count,
                    rows: rows.into_iter().map(|(row, _)| row).collect(),
                });
            }
        } else if stats.changed_rows > 0 {
            text_churn.push(TextChurn {
                column: column_label,
                changed_rows: stats.changed_rows,
                byte_length_delta: stats.byte_length_delta,
            });
        }
    }

    let row_churn = match alignment {
        AlignmentContext::Key { membership, .. } => {
            membership.as_ref().map(|membership| RowChurn {
                removed: membership.old_only_count as u64,
                added: membership.new_only_count as u64,
            })
        }
        AlignmentContext::RowOrder {
            old_rows, new_rows, ..
        } => {
            let removed = old_rows.len().saturating_sub(new_rows.len()) as u64;
            let added = new_rows.len().saturating_sub(old_rows.len()) as u64;
            (removed > 0 || added > 0).then_some(RowChurn { removed, added })
        }
    };

    date_shifts.sort_by(|left, right| {
        left.column
            .cmp(&right.column)
            .then_with(|| left.delta_days.cmp(&right.delta_days))
    });
    let categorical_transitions =
        finalize_transitions(pending_transitions, explicit, redaction_key);
    text_churn.sort_by(|left, right| left.column.cmp(&right.column));
    nullity_flips.sort_by(|left, right| left.column.cmp(&right.column));

    NonNumericReport {
        date_shifts,
        categorical_transitions,
        text_churn,
        nullity_flips,
        row_churn,
    }
}

fn update_non_numeric_stats(
    stats: &mut NonNumericColumnStats,
    old_raw: &[u8],
    new_raw: &[u8],
    row_ident: &RowIdent,
    row_seq: u64,
) {
    let old_missing = is_missing_token(old_raw);
    let new_missing = is_missing_token(new_raw);
    if !old_missing {
        stats.non_null_values = stats.non_null_values.saturating_add(1);
        stats.distinct_values.insert(old_raw.to_vec());
        if parse_date_days(old_raw).is_some() {
            stats.parsed_date_values = stats.parsed_date_values.saturating_add(1);
        }
    }
    if !new_missing {
        stats.non_null_values = stats.non_null_values.saturating_add(1);
        stats.distinct_values.insert(new_raw.to_vec());
        if parse_date_days(new_raw).is_some() {
            stats.parsed_date_values = stats.parsed_date_values.saturating_add(1);
        }
    }
    if old_missing && !new_missing {
        stats.became_non_null = stats.became_non_null.saturating_add(1);
    } else if !old_missing && new_missing {
        stats.became_null = stats.became_null.saturating_add(1);
    }
    if old_raw == new_raw {
        return;
    }

    stats.changed_rows = stats.changed_rows.saturating_add(1);
    stats.byte_length_delta += new_raw.len() as i64 - old_raw.len() as i64;
    if !old_missing && !new_missing {
        if let (Some(old_date), Some(new_date)) =
            (parse_date_days(old_raw), parse_date_days(new_raw))
        {
            let delta_days = new_date - old_date;
            *stats.date_deltas.entry(delta_days).or_default() += 1;
        }
        let key = (old_raw.to_vec(), new_raw.to_vec());
        let entry = stats
            .transitions
            .entry(key)
            .or_insert_with(|| TransitionStat {
                count: 0,
                first_seen: row_seq,
                rows: BTreeMap::new(),
            });
        entry.count = entry.count.saturating_add(1);
        entry.rows.entry(row_ident.clone()).or_insert(row_seq);
    }
}

fn non_numeric_report_has_change(report: &NonNumericReport) -> bool {
    !report.date_shifts.is_empty()
        || !report.categorical_transitions.is_empty()
        || !report.text_churn.is_empty()
        || !report.nullity_flips.is_empty()
        || report
            .row_churn
            .as_ref()
            .is_some_and(|churn| churn.removed > 0 || churn.added > 0)
}

fn non_numeric_label(column: &[u8], explicit: bool) -> String {
    if explicit {
        encode_identifier_json(column)
    } else {
        "[REDACTED]".to_string()
    }
}

fn append_skipped_count(lines: &mut Vec<String>, missing: Option<&MissingReport>) {
    if let Some(report) = missing {
        lines.push(format!(
            "Skipped {} partial numeric pairs",
            report.skipped_partial_count
        ));
    }
}

struct PartialMissing<'a> {
    cells: u64,
    columns: BTreeMap<Vec<u8>, (u64, u64)>,
    keys: Vec<Vec<String>>,
    keys_truncated: bool,
    marker: Marker<'a>,
}

impl<'a> PartialMissing<'a> {
    fn new(redaction_key: Option<&'a RedactionKey>) -> Self {
        Self {
            cells: 0,
            columns: BTreeMap::new(),
            keys: Vec::new(),
            keys_truncated: false,
            marker: Marker::new(redaction_key),
        }
    }

    fn record_cell(&mut self, column: &[u8], old_missing: bool) {
        self.cells += 1;
        let (old_blank, new_blank) = self.columns.entry(column.to_vec()).or_default();
        if old_missing {
            *old_blank += 1;
        } else {
            *new_blank += 1;
        }
    }

    // Overlap rows arrive in byte-sorted key order.
    fn record_key(&mut self, key: &KeyValue, explicit: bool) {
        if self.keys.len() == 10 {
            self.keys_truncated = true;
            return;
        }
        let sample = if explicit {
            encode_key_components_json(key)
        } else if let RowIdent::Opaque(bytes) = non_numeric_row_token(Some(key), 0, false) {
            vec![self.marker.mark(Namespace::Row, &bytes)]
        } else {
            unreachable!("redacted key identity is opaque")
        };
        self.keys.push(sample);
    }

    fn report(mut self, explicit: bool) -> MissingReport {
        let skipped_by_column = self
            .columns
            .into_iter()
            .map(
                |(column, (old_blank_new_num, old_num_new_blank))| SkippedColumn {
                    column: if explicit {
                        encode_identifier_json(&column)
                    } else {
                        self.marker.mark(Namespace::Column, &column)
                    },
                    old_blank_new_num,
                    old_num_new_blank,
                },
            )
            .collect();
        MissingReport {
            missing_policy: MissingPolicy::SkipPartial,
            skipped_partial_count: self.cells,
            skipped_by_column,
            skipped_keys_sample: self.keys,
            skipped_keys_truncated: self.keys_truncated,
        }
    }
}

/// Turn pending transitions into report entries.
///
/// Explicit output prints the encoded values and row labels, sorted by column, old, new.
/// Default output never prints a value: entries stay in data order and every value and row
/// becomes a marker, numbered over exactly the entries emitted here, in this order.
fn finalize_transitions(
    pending: Vec<PendingTransition>,
    explicit: bool,
    redaction_key: Option<&RedactionKey>,
) -> Vec<CategoricalTransition> {
    if explicit {
        let mut transitions: Vec<CategoricalTransition> = pending
            .into_iter()
            .map(|transition| CategoricalTransition {
                column: transition.column,
                old: encode_identifier_json(&transition.old),
                new: encode_identifier_json(&transition.new),
                count: transition.count,
                affected_rows: transition
                    .rows
                    .into_iter()
                    .map(RowIdent::into_label)
                    .collect(),
            })
            .collect();
        transitions.sort_by(|left, right| {
            left.column
                .cmp(&right.column)
                .then_with(|| left.old.cmp(&right.old))
                .then_with(|| left.new.cmp(&right.new))
        });
        return transitions;
    }

    let mut marker = Marker::new(redaction_key);
    pending
        .into_iter()
        .map(|transition| {
            let old = marker.mark(Namespace::Value, &transition.old);
            let new = marker.mark(Namespace::Value, &transition.new);
            let affected_rows = transition
                .rows
                .into_iter()
                .map(|row| match row {
                    RowIdent::Opaque(bytes) => marker.mark(Namespace::Row, &bytes),
                    RowIdent::Label(label) => marker.mark(Namespace::Row, label.as_bytes()),
                })
                .collect();
            CategoricalTransition {
                column: transition.column,
                old,
                new,
                count: transition.count,
                affected_rows,
            }
        })
        .collect()
}

/// Identity of one aligned row: a readable label for `--explicit`, otherwise the raw identity
/// bytes (length-framed key components, or the row position) kept only until marked.
fn non_numeric_row_token(key: Option<&[Vec<u8>]>, row_index: usize, explicit: bool) -> RowIdent {
    match key {
        Some(key) if explicit => RowIdent::Label(encode_key_label_json(key)),
        Some(key) => {
            let mut bytes = Vec::new();
            for component in key {
                bytes.extend_from_slice(&(component.len() as u64).to_le_bytes());
                bytes.extend_from_slice(component);
            }
            RowIdent::Opaque(bytes)
        }
        None if explicit => RowIdent::Label(format!("row:{row_index}")),
        None => RowIdent::Opaque(row_index.to_string().into_bytes()),
    }
}

fn parse_date_days(raw: &[u8]) -> Option<i64> {
    let value = std::str::from_utf8(raw).ok()?.trim();
    if let Ok(serial) = value.parse::<f64>()
        && serial.is_finite()
        && (1.0..=2_958_465.0).contains(&serial)
    {
        return Some(civil_date_days(1899, 12, 30) + serial.floor() as i64);
    }

    let date_value = if value.len() >= 10
        && value.as_bytes()[4..5]
            .iter()
            .any(|byte| *byte == b'-' || *byte == b'/')
        && value.as_bytes()[7..8]
            .iter()
            .any(|byte| *byte == b'-' || *byte == b'/')
    {
        value.get(..10).unwrap_or(value)
    } else {
        value
    };
    let mut parts = date_value.split(['-', '/']);
    let year_text = parts.next()?;
    if year_text.len() != 4 {
        return None;
    }
    let year: i64 = year_text.parse().ok()?;
    let month: i64 = parts.next()?.parse().ok()?;
    let day: i64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let days_in_month = match month {
        2 if is_leap_year(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if day > days_in_month {
        return None;
    }

    Some(civil_date_days(year, month, day))
}

fn civil_date_days(year: i64, month: i64, day: i64) -> i64 {
    // Days from civil date, adapted from Howard Hinnant's public-domain algorithm.
    let adjusted_year = year - i64::from(month <= 2);
    let era = if adjusted_year >= 0 {
        adjusted_year / 400
    } else {
        (adjusted_year - 399) / 400
    };
    let year_of_era = adjusted_year - era * 400;
    let month_index = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * month_index + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

#[cfg(feature = "cli")]
fn build_capsule_contributor_summary(
    details: &[ContributionDetail],
    total_change: &ExactDecimal,
    coverage: f64,
) -> Option<CapsuleContributorSummary> {
    let top = details
        .iter()
        .map(|detail| {
            let share = exact_ratio(&detail.contribution, total_change);
            let (row_id, row_key) = encode_row_id_json(&detail.id.row_id);
            Some(CapsuleContributor {
                row_id,
                row_key,
                column: encode_identifier_json(&detail.id.column),
                delta: serde_json::value::RawValue::from_string(
                    crate::numeric::exact::to_rvl_output_string(&detail.delta),
                )
                .ok()?,
                contribution: serde_json::value::RawValue::from_string(
                    crate::numeric::exact::to_rvl_output_string(&detail.contribution),
                )
                .ok()?,
                share,
            })
        })
        .collect::<Option<Vec<_>>>()?;

    Some(CapsuleContributorSummary {
        count: details.len(),
        coverage,
        top,
    })
}

fn encode_row_id_json(row_id: &RowId) -> (String, Option<Vec<String>>) {
    match row_id {
        RowId::RowIndex(index) => (encode_identifier_json(index.to_string().as_bytes()), None),
        RowId::Key(components) => (
            encode_key_label_json(components),
            Some(encode_key_components_json(components)),
        ),
    }
}

fn render_cell_label(cell_id: &CellId) -> String {
    let row_label = match &cell_id.row_id {
        RowId::RowIndex(index) => index.to_string(),
        RowId::Key(components) => render_key_human(components),
    };
    let column = render_identifier_human(&cell_id.column);
    format!("{row_label}.{column}")
}

fn scope_intersection(
    intersection: ColumnIntersection,
    include_scope: Option<&HashSet<Vec<u8>>>,
) -> ColumnIntersection {
    let Some(scope) = include_scope else {
        return intersection;
    };

    let common = intersection
        .common
        .into_iter()
        .filter(|column| scope.contains(&column.name))
        .collect();
    let old_only = intersection
        .old_only
        .into_iter()
        .filter(|column| scope.contains(column))
        .collect();
    let new_only = intersection
        .new_only
        .into_iter()
        .filter(|column| scope.contains(column))
        .collect();

    ColumnIntersection {
        common,
        old_only,
        new_only,
    }
}

fn count_columns(
    headers: &[Vec<u8>],
    key_columns: &[Vec<u8>],
    include_scope: Option<&HashSet<Vec<u8>>>,
) -> u64 {
    headers
        .iter()
        .filter(|name| {
            if let Some(scope) = include_scope
                && !scope.contains(name.as_slice())
            {
                return false;
            }
            !key_columns
                .iter()
                .any(|key| name.as_slice() == key.as_slice())
        })
        .count() as u64
}

fn dialect_receipt(parsed: &ParsedCsv) -> DialectReceipt {
    DialectReceipt {
        delimiter: parsed.delimiter,
        quote: b'"',
        escape: parsed.escape.escape_byte(),
    }
}

fn display_name(path: &Path) -> String {
    path.file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_else(|| path.to_string_lossy().to_string())
}

fn map_encoding_issue(bytes: &[u8], issue: InputEncodingIssue) -> EncodingIssue {
    match issue {
        InputEncodingIssue::Utf16Or32Bom => {
            if bytes.starts_with(&UTF32_BE_BOM) || bytes.starts_with(&UTF32_LE_BOM) {
                EncodingIssue::Utf32
            } else {
                EncodingIssue::Utf16
            }
        }
        InputEncodingIssue::NulByte => EncodingIssue::NulByte,
    }
}

#[derive(Clone)]
struct ContributionDetail {
    id: CellId,
    old: ExactDecimal,
    new: ExactDecimal,
    delta: ExactDecimal,
    contribution: ExactDecimal,
}

#[derive(Clone)]
struct ExactContribution {
    id: CellId,
    contribution: ExactDecimal,
    tie_break: u64,
}

#[derive(Clone)]
struct ColumnChangeStats {
    changed_cells: u64,
    max_abs_delta: ExactDecimal,
    legacy_max_abs_delta: Option<f64>,
}

impl Default for ColumnChangeStats {
    fn default() -> Self {
        Self {
            changed_cells: 0,
            max_abs_delta: ExactDecimal::parse("0").expect("zero decimal"),
            legacy_max_abs_delta: None,
        }
    }
}

fn record_column_change(
    stats: &mut BTreeMap<Vec<u8>, ColumnChangeStats>,
    column: &[u8],
    delta: &ExactDecimal,
    legacy_delta: Option<f64>,
) {
    let entry = stats.entry(column.to_vec()).or_default();
    entry.changed_cells += 1;
    if delta > &entry.max_abs_delta {
        entry.max_abs_delta = delta.clone();
    }
    if let Some(legacy_delta) = legacy_delta
        && entry
            .legacy_max_abs_delta
            .is_none_or(|current| legacy_delta > current)
    {
        entry.legacy_max_abs_delta = Some(legacy_delta);
    }
}

fn exact_contributor_order(
    left: &ExactContribution,
    right: &ExactContribution,
) -> std::cmp::Ordering {
    right
        .contribution
        .cmp(&left.contribution)
        .then_with(|| left.id.cmp(&right.id))
        .then_with(|| left.tie_break.cmp(&right.tie_break))
}

fn exact_output(value: &ExactDecimal) -> Option<f64> {
    crate::numeric::exact::to_output_f64(value).ok()
}

struct ExactAccumulator<'a> {
    total_change: &'a mut ExactDecimal,
    max_abs_delta: &'a mut ExactDecimal,
    top: &'a mut Vec<ExactContribution>,
    numeric_cells_changed: &'a mut u64,
    exhaustive_details: &'a mut Vec<ContributionDetail>,
    column_change_stats: &'a mut BTreeMap<Vec<u8>, ColumnChangeStats>,
    tolerance: &'a ExactDecimal,
    last_contributing_cell: &'a mut Option<CellId>,
}

impl ExactAccumulator<'_> {
    fn observe(
        &mut self,
        id: CellId,
        old: ExactDecimal,
        new: ExactDecimal,
        tie_break: u64,
        exhaustive: bool,
        max_audit_changes: u64,
    ) -> Result<(), (CellId, OverflowQuantity)> {
        let delta = new
            .checked_sub(&old)
            .map_err(|_| (id.clone(), OverflowQuantity::Delta))?;
        let abs = abs_diff(&old, &new).map_err(|_| (id.clone(), OverflowQuantity::Delta))?;
        if abs > *self.max_abs_delta {
            *self.max_abs_delta = abs.clone();
        }
        let zero = ExactDecimal::parse("0").expect("zero decimal");
        let contribution = if abs <= *self.tolerance {
            zero
        } else {
            abs.clone()
        };
        *self.total_change = checked_add(self.total_change, &contribution)
            .map_err(|_| (id.clone(), OverflowQuantity::TotalChange))?;
        if contribution.is_zero() {
            return Ok(());
        }

        *self.last_contributing_cell = Some(id.clone());

        *self.numeric_cells_changed = self.numeric_cells_changed.saturating_add(1);
        let legacy_abs_delta = to_output_f64(&old)
            .ok()
            .zip(to_output_f64(&new).ok())
            .map(|(old, new)| (new - old).abs())
            .filter(|value| value.is_finite());
        record_column_change(self.column_change_stats, &id.column, &abs, legacy_abs_delta);
        if exhaustive && *self.numeric_cells_changed <= max_audit_changes {
            self.exhaustive_details.push(ContributionDetail {
                id: id.clone(),
                old: old.clone(),
                new: new.clone(),
                delta: delta.clone(),
                contribution: contribution.clone(),
            });
        }
        self.top.push(ExactContribution {
            id,
            contribution,
            tie_break,
        });
        self.top.sort_by(exact_contributor_order);
        self.top.truncate(crate::diff::heap::MAX_CONTRIBUTORS);
        Ok(())
    }
}

#[derive(Clone, Default)]
struct FieldChangeAudit {
    changed: u64,
    details: Vec<FieldChangeDetail>,
}

#[derive(Clone)]
struct FieldChangeDetail {
    id: CellId,
    old: Vec<u8>,
    new: Vec<u8>,
}

fn sort_contribution_details(details: &mut [ContributionDetail]) {
    details.sort_by(
        |left, right| match right.contribution.cmp(&left.contribution) {
            std::cmp::Ordering::Equal => left.id.cmp(&right.id),
            ord => ord,
        },
    );
}

fn sort_field_change_details(details: &mut [FieldChangeDetail]) {
    details.sort_by(|left, right| left.id.cmp(&right.id));
}

fn non_numeric_columns(
    common: &[crate::numeric::columns::CommonColumn],
    numeric: &[crate::numeric::columns::CommonColumn],
) -> Vec<crate::numeric::columns::CommonColumn> {
    let numeric_names: HashSet<&[u8]> = numeric
        .iter()
        .map(|column| column.name.as_slice())
        .collect();
    common
        .iter()
        .filter(|column| !numeric_names.contains(column.name.as_slice()))
        .cloned()
        .collect()
}

fn non_numeric_columns_with_overrides(
    common: &[crate::numeric::columns::CommonColumn],
    numeric: &[crate::numeric::columns::CommonColumn],
    column_types: &HashMap<Vec<u8>, String>,
) -> Vec<crate::numeric::columns::CommonColumn> {
    let numeric_names: HashSet<&[u8]> = numeric
        .iter()
        .map(|column| column.name.as_slice())
        .collect();
    common
        .iter()
        .filter(|column| {
            !numeric_names.contains(column.name.as_slice())
                || column_types.get(&column.name).is_some_and(|column_type| {
                    !matches!(column_type.as_str(), "integer" | "number")
                })
        })
        .cloned()
        .collect()
}

fn collect_field_changes(
    alignment: &AlignmentContext,
    columns: &[crate::numeric::columns::CommonColumn],
    max_details: u64,
) -> FieldChangeAudit {
    let mut audit = FieldChangeAudit::default();

    match alignment {
        AlignmentContext::Key { key_rows, .. } => {
            for row in key_rows {
                let row_id = RowId::key(row.key.clone());
                for column in columns {
                    let old_raw = row
                        .old
                        .fields
                        .get(column.old_index)
                        .map(|v| v.as_slice())
                        .unwrap_or(b"");
                    let new_raw = row
                        .new
                        .fields
                        .get(column.new_index)
                        .map(|v| v.as_slice())
                        .unwrap_or(b"");
                    if old_raw == new_raw {
                        continue;
                    }
                    audit.changed = audit.changed.saturating_add(1);
                    if audit.details.len() < max_details as usize {
                        audit.details.push(FieldChangeDetail {
                            id: CellId::new(row_id.clone(), column.name.clone()),
                            old: old_raw.to_vec(),
                            new: new_raw.to_vec(),
                        });
                    }
                }
            }
        }
        AlignmentContext::RowOrder {
            old_rows, new_rows, ..
        } => {
            for (idx, (old_row, new_row)) in old_rows.iter().zip(new_rows.iter()).enumerate() {
                let row_id = RowId::row_index(idx + 1);
                for column in columns {
                    let old_raw = old_row
                        .get(column.old_index)
                        .map(|v| v.as_slice())
                        .unwrap_or(b"");
                    let new_raw = new_row
                        .get(column.new_index)
                        .map(|v| v.as_slice())
                        .unwrap_or(b"");
                    if old_raw == new_raw {
                        continue;
                    }
                    audit.changed = audit.changed.saturating_add(1);
                    if audit.details.len() < max_details as usize {
                        audit.details.push(FieldChangeDetail {
                            id: CellId::new(row_id.clone(), column.name.clone()),
                            old: old_raw.to_vec(),
                            new: new_raw.to_vec(),
                        });
                    }
                }
            }
        }
    }

    audit
}

/// `--non-numeric` only: blank<->numeric transitions in numeric columns. They cannot be numeric
/// contributions (one side has no number), so they are recorded as nullity flips and, within the
/// audit limit, as field changes. Returns `(column, became_null, became_non_null)` in column
/// order for the columns that flipped.
fn scan_numeric_nullity(
    alignment: &AlignmentContext,
    numeric_columns: &[crate::numeric::columns::CommonColumn],
    max_details: u64,
    audit: &mut FieldChangeAudit,
) -> Vec<(Vec<u8>, u64, u64)> {
    let mut counts = vec![(0u64, 0u64); numeric_columns.len()];
    let mut observe = |row_id: &RowId, index: usize, old_raw: &[u8], new_raw: &[u8]| {
        let old_missing = is_missing_token(old_raw);
        let new_missing = is_missing_token(new_raw);
        if old_missing == new_missing {
            return;
        }
        if old_missing {
            counts[index].1 += 1;
        } else {
            counts[index].0 += 1;
        }
        audit.changed = audit.changed.saturating_add(1);
        if audit.details.len() < max_details as usize {
            audit.details.push(FieldChangeDetail {
                id: CellId::new(row_id.clone(), numeric_columns[index].name.clone()),
                old: old_raw.to_vec(),
                new: new_raw.to_vec(),
            });
        }
    };

    match alignment {
        AlignmentContext::Key { key_rows, .. } => {
            for row in key_rows {
                let row_id = RowId::key(row.key.clone());
                for (index, column) in numeric_columns.iter().enumerate() {
                    let old_raw = row.old.fields.get(column.old_index).map_or(&b""[..], |v| v);
                    let new_raw = row.new.fields.get(column.new_index).map_or(&b""[..], |v| v);
                    observe(&row_id, index, old_raw, new_raw);
                }
            }
        }
        AlignmentContext::RowOrder {
            old_rows, new_rows, ..
        } => {
            for (idx, (old_row, new_row)) in old_rows.iter().zip(new_rows.iter()).enumerate() {
                let row_id = RowId::row_index(idx + 1);
                for (index, column) in numeric_columns.iter().enumerate() {
                    let old_raw = old_row.get(column.old_index).map_or(&b""[..], |v| v);
                    let new_raw = new_row.get(column.new_index).map_or(&b""[..], |v| v);
                    observe(&row_id, index, old_raw, new_raw);
                }
            }
        }
    }

    numeric_columns
        .iter()
        .zip(counts)
        .filter(|(_, (became_null, became_non_null))| *became_null > 0 || *became_non_null > 0)
        .map(|(column, (became_null, became_non_null))| {
            (column.name.clone(), became_null, became_non_null)
        })
        .collect()
}

fn collect_details(
    alignment: &AlignmentContext,
    columns: &[crate::numeric::columns::CommonColumn],
    top: &[ExactContribution],
    tolerance: &ExactDecimal,
) -> Result<Vec<ContributionDetail>, (CellId, OverflowQuantity)> {
    let mut details: Vec<Option<ContributionDetail>> = vec![None; top.len()];

    match alignment {
        AlignmentContext::Key { key_rows, .. } => {
            for row in key_rows.iter() {
                let row_id = RowId::key(row.key.clone());
                for column in columns {
                    let old_raw = row
                        .old
                        .fields
                        .get(column.old_index)
                        .map(|v| v.as_slice())
                        .unwrap_or(b"");
                    let new_raw = row
                        .new
                        .fields
                        .get(column.new_index)
                        .map(|v| v.as_slice())
                        .unwrap_or(b"");
                    if is_missing_token(old_raw) && is_missing_token(new_raw) {
                        continue;
                    }
                    let old_val = match parse_numeric(old_raw) {
                        Ok(Some(value)) => value,
                        Ok(None) => continue,
                        Err(_) => {
                            return Err((
                                CellId::new(row_id.clone(), column.name.clone()),
                                OverflowQuantity::Input,
                            ));
                        }
                    };
                    let new_val = match parse_numeric(new_raw) {
                        Ok(Some(value)) => value,
                        Ok(None) => continue,
                        Err(_) => {
                            return Err((
                                CellId::new(row_id.clone(), column.name.clone()),
                                OverflowQuantity::Input,
                            ));
                        }
                    };
                    let delta = new_val.checked_sub(&old_val).map_err(|_| {
                        (
                            CellId::new(row_id.clone(), column.name.clone()),
                            OverflowQuantity::Delta,
                        )
                    })?;
                    let contribution = abs_diff(&old_val, &new_val).map_err(|_| {
                        (
                            CellId::new(row_id.clone(), column.name.clone()),
                            OverflowQuantity::Delta,
                        )
                    })?;
                    if contribution <= *tolerance {
                        continue;
                    }
                    let cell_id = CellId::new(row_id.clone(), column.name.clone());
                    for (idx, top_item) in top.iter().enumerate() {
                        if top_item.id == cell_id {
                            details[idx] = Some(ContributionDetail {
                                id: cell_id.clone(),
                                old: old_val.clone(),
                                new: new_val.clone(),
                                delta: delta.clone(),
                                contribution: contribution.clone(),
                            });
                        }
                    }
                }
            }
        }
        AlignmentContext::RowOrder {
            old_rows, new_rows, ..
        } => {
            for (idx, (old_row, new_row)) in old_rows.iter().zip(new_rows.iter()).enumerate() {
                let row_id = RowId::row_index(idx + 1);
                for column in columns {
                    let old_raw = old_row
                        .get(column.old_index)
                        .map(|v| v.as_slice())
                        .unwrap_or(b"");
                    let new_raw = new_row
                        .get(column.new_index)
                        .map(|v| v.as_slice())
                        .unwrap_or(b"");
                    if is_missing_token(old_raw) && is_missing_token(new_raw) {
                        continue;
                    }
                    let old_val = match parse_numeric(old_raw) {
                        Ok(Some(value)) => value,
                        Ok(None) => continue,
                        Err(_) => {
                            return Err((
                                CellId::new(row_id.clone(), column.name.clone()),
                                OverflowQuantity::Input,
                            ));
                        }
                    };
                    let new_val = match parse_numeric(new_raw) {
                        Ok(Some(value)) => value,
                        Ok(None) => continue,
                        Err(_) => {
                            return Err((
                                CellId::new(row_id.clone(), column.name.clone()),
                                OverflowQuantity::Input,
                            ));
                        }
                    };
                    let delta = new_val.checked_sub(&old_val).map_err(|_| {
                        (
                            CellId::new(row_id.clone(), column.name.clone()),
                            OverflowQuantity::Delta,
                        )
                    })?;
                    let contribution = abs_diff(&old_val, &new_val).map_err(|_| {
                        (
                            CellId::new(row_id.clone(), column.name.clone()),
                            OverflowQuantity::Delta,
                        )
                    })?;
                    if contribution <= *tolerance {
                        continue;
                    }
                    let cell_id = CellId::new(row_id.clone(), column.name.clone());
                    for (idx, top_item) in top.iter().enumerate() {
                        if top_item.id == cell_id {
                            details[idx] = Some(ContributionDetail {
                                id: cell_id.clone(),
                                old: old_val.clone(),
                                new: new_val.clone(),
                                delta: delta.clone(),
                                contribution: contribution.clone(),
                            });
                        }
                    }
                }
            }
        }
    }

    Ok(details.into_iter().flatten().collect())
}

impl RefusalPayload {
    fn with_default_next(code: RefusalCode, kind: RefusalKind, paths: RerunPaths<'_>) -> Self {
        Self {
            code,
            detail: RefusalDetail::with_default_next(kind, paths),
        }
    }
}

fn refusal_detail_json(detail: &RefusalDetail) -> Value {
    match &detail.kind {
        RefusalKind::Io { file, error } => json!({
            "file": file.as_str(),
            "error": error,
        }),
        RefusalKind::Encoding { file, issue } => json!({
            "file": file.as_str(),
            "issue": match issue {
                EncodingIssue::Utf16 => "utf16",
                EncodingIssue::Utf32 => "utf32",
                EncodingIssue::NulByte => "nul_byte",
            },
        }),
        RefusalKind::CsvParse { file, line, column } => json!({
            "file": file.as_str(),
            "line": line,
            "column": column,
        }),
        RefusalKind::Headers { file, issue } => match issue {
            HeadersIssue::MissingHeader => json!({
                "file": file.as_str(),
                "issue": "missing_header",
            }),
            HeadersIssue::Duplicate { name } => json!({
                "file": file.as_str(),
                "issue": "duplicate",
                "name": detail.data_ident_json(name),
            }),
            HeadersIssue::ExtraFields { record } => json!({
                "file": file.as_str(),
                "issue": "extra_fields",
                "record": record,
            }),
        },
        RefusalKind::NoKey { key_column } => json!({
            "key_column": encode_identifier_json(key_column),
        }),
        RefusalKind::KeyEmpty {
            file,
            record,
            key_column,
        } => json!({
            "file": file.as_str(),
            "record": record,
            "column": encode_identifier_json(key_column),
        }),
        RefusalKind::KeyDup {
            file,
            record,
            key_value,
        } => json!({
            "file": file.as_str(),
            "record": record,
            "key": detail.data_key_label_json(key_value),
            "key_values": detail.data_key_components_json(key_value),
        }),
        RefusalKind::KeyMismatch {
            missing_in_new,
            extra_in_new,
            missing_samples,
            extra_samples,
        } => {
            let mut obj = json!({
                "missing_in_new": missing_in_new,
                "extra_in_new": extra_in_new,
                "missing_samples": missing_samples.iter().map(|key| detail.data_key_label_json(key)).collect::<Vec<_>>(),
                "extra_samples": extra_samples.iter().map(|key| detail.data_key_label_json(key)).collect::<Vec<_>>(),
                "missing_key_samples": missing_samples.iter().map(|key| detail.data_key_components_json(key)).collect::<Vec<_>>(),
                "extra_key_samples": extra_samples.iter().map(|key| detail.data_key_components_json(key)).collect::<Vec<_>>(),
            });
            if detail.redacted && missing_samples.is_empty() && extra_samples.is_empty() {
                obj["samples_withheld"] = json!(true);
            }
            obj
        }
        RefusalKind::InputNotLocked { file, path } => json!({
            "file": file.as_str(),
            "path": path,
        }),
        RefusalKind::InputDrift {
            file,
            path,
            lockfile,
            expected_hash,
            actual_hash,
        } => json!({
            "file": file.as_str(),
            "path": path,
            "lockfile": lockfile,
            "expected_hash": expected_hash,
            "actual_hash": actual_hash,
        }),
        RefusalKind::InputFormat {
            file,
            tabular_code,
            detail,
            context,
        } => json!({
            "file": file.as_str(),
            "tabular_code": tabular_code,
            "detail": detail,
            "context": context,
        }),
        RefusalKind::LockIo { lockfile, error } => json!({
            "lockfile": lockfile,
            "error": error,
        }),
        RefusalKind::NoOverlap { rows_old, rows_new } => json!({
            "rows_old": rows_old,
            "rows_new": rows_new,
            "overlap_count": 0,
        }),
        RefusalKind::RowCount {
            rows_old,
            rows_new,
            suggested_keys,
        } => json!({
            "rows_old": rows_old,
            "rows_new": rows_new,
            "suggested_keys": suggested_keys.iter().map(|k| detail.data_ident_json(k)).collect::<Vec<_>>(),
        }),
        RefusalKind::NeedKey { suggested_keys } => json!({
            "suggested_keys": suggested_keys.iter().map(|k| detail.data_ident_json(k)).collect::<Vec<_>>(),
        }),
        RefusalKind::Dialect {
            file,
            tied_delimiters,
            suggestion,
        } => json!({
            "file": file.as_str(),
            "tied_delimiters": tied_delimiters
                .iter()
                .map(|b| byte_to_string(*b))
                .collect::<Vec<_>>(),
            "suggestion": match suggestion {
                DialectSuggestion::ForceDelimiter(hint) => format!("--delimiter {}", render_hint(*hint)),
                DialectSuggestion::SepDirective(byte) => format!("sep={}", byte_to_string(*byte)),
            },
        }),
        RefusalKind::AmbiguousProfile {
            profile_path,
            profile_id,
        } => json!({
            "profile_path": profile_path,
            "profile_id": profile_id,
        }),
        RefusalKind::ProfileNotFound { profile_id } => json!({
            "profile_id": profile_id,
        }),
        RefusalKind::ProfileRegistry {
            profile,
            column_registry,
            reason,
            file,
        } => json!({
            "profile": profile,
            "column_registry": column_registry,
            "reason": reason,
            "file": file,
        }),
        RefusalKind::KeyConflict {
            key_flag,
            profile_key,
        } => json!({
            "key_flag": key_flag,
            "profile_key": profile_key,
        }),
        RefusalKind::MixedTypes {
            file,
            record,
            column,
            value,
            key_value,
        } => {
            let mut obj = json!({
                "file": file.as_str(),
                "column": detail.data_ident_json(column),
                "value": detail.data_ident_json(value),
            });
            if let Some(record) = record {
                obj["record"] = json!(record);
            }
            if let Some(key) = key_value {
                obj["key"] = json!(detail.data_key_label_json(key));
                obj["key_values"] = json!(detail.data_key_components_json(key));
            }
            obj
        }
        RefusalKind::NoNumeric => json!({}),
        RefusalKind::MissingPolicyRequiresOverlap => json!({"required_key_mode": "overlap"}),
        RefusalKind::NoNumericComparisons => json!({"numeric_cells_checked": 0}),
        RefusalKind::Missingness {
            file,
            record,
            column,
            value,
            key_value,
        } => {
            let mut obj = json!({
                "file": file.as_str(),
                "column": detail.data_ident_json(column),
                "value": detail.data_ident_json(value),
            });
            if let Some(record) = record {
                obj["record"] = json!(record);
            }
            if let Some(key) = key_value {
                obj["key"] = json!(detail.data_key_label_json(key));
                obj["key_values"] = json!(detail.data_key_components_json(key));
            }
            obj
        }
        RefusalKind::Diffuse {
            top_k_coverage,
            threshold,
        } => json!({
            "top_k_coverage": top_k_coverage,
            "threshold": threshold,
        }),
        RefusalKind::NumericOverflow {
            quantity,
            column,
            key_value,
            record,
        } => {
            let mut obj = json!({ "quantity": quantity.as_str() });
            if let Some(column) = column {
                obj["column"] = json!(detail.data_ident_json(column));
            }
            if let Some(key) = key_value {
                obj["key"] = json!(detail.data_key_label_json(key));
                obj["key_values"] = json!(detail.data_key_components_json(key));
            }
            if let Some(record) = record {
                obj["record"] = json!(record);
            }
            obj
        }
        RefusalKind::AuditLimit {
            changed_cells,
            max_audit_changes,
        } => json!({
            "changed_cells": changed_cells,
            "max_audit_changes": max_audit_changes,
        }),
        RefusalKind::AuditFieldsRequiresExhaustive => json!({}),
        RefusalKind::RedactionKeyInvalid { reason } => json!({
            "env_var": crate::redaction::ENV_KEY,
            "reason": reason,
            "min_bytes": crate::redaction::MIN_KEY_BYTES,
        }),
        RefusalKind::AuditFieldsRequiresProfile => json!({}),
    }
}

fn render_hint(hint: DelimiterHint) -> String {
    match hint {
        DelimiterHint::Named(name) => match name {
            NamedDelimiter::Comma => "comma".to_string(),
            NamedDelimiter::Tab => "tab".to_string(),
            NamedDelimiter::Semicolon => "semicolon".to_string(),
            NamedDelimiter::Pipe => "pipe".to_string(),
            NamedDelimiter::Caret => "caret".to_string(),
        },
        DelimiterHint::Byte(byte) => format!("0x{byte:02X}"),
    }
}

fn byte_to_string(byte: u8) -> String {
    (byte as char).to_string()
}
