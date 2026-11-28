//! Column typing & numeric intersection (bd-3hn).
//!
//! Determines which common columns are numeric and enforces refusal rules
//! for mixed types and missingness mismatches.

use std::collections::{HashMap, HashSet};

use cmdrvl_core::exact_decimal::DecimalError;

use crate::csv::records::NormalizedRecord;
use crate::numeric::missing::is_missing_token;
use crate::numeric::parse::parse_numeric;

/// Column present in both files (after header normalization).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommonColumn {
    pub name: Vec<u8>,
    pub old_index: usize,
    pub new_index: usize,
}

/// Header intersection results (excluding all key columns, if provided).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnIntersection {
    pub common: Vec<CommonColumn>,
    pub old_only: Vec<Vec<u8>>,
    pub new_only: Vec<Vec<u8>>,
}

/// File side for error reporting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Old,
    New,
}

/// Error returned when a column contains both numeric and non-numeric tokens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MixedTypesError<RowId> {
    pub row_id: RowId,
    pub column: Vec<u8>,
    pub side: Side,
    pub value: Vec<u8>,
}

/// Error returned when one side is missing and the other is numeric.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingnessError<RowId> {
    pub row_id: RowId,
    pub column: Vec<u8>,
    pub missing_side: Side,
    pub present_value: Vec<u8>,
}

/// Column typing failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnTypingError<RowId> {
    MixedTypes(MixedTypesError<RowId>),
    Missingness(MissingnessError<RowId>),
    NumericParse(NumericParseError<RowId>),
}

/// A token was numeric but exceeded the bounded exact-decimal contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NumericParseError<RowId> {
    pub row_id: RowId,
    pub column: Vec<u8>,
    pub side: Side,
    pub error: DecimalError,
}

/// Minimal access to CSV fields for column typing.
pub trait FieldAccess {
    fn field(&self, index: usize) -> &[u8];

    fn is_text(&self, _index: usize) -> bool {
        false
    }
}

impl<'a> FieldAccess for NormalizedRecord<'a> {
    fn field(&self, index: usize) -> &[u8] {
        NormalizedRecord::field(self, index)
    }
}

impl FieldAccess for Vec<Vec<u8>> {
    fn field(&self, index: usize) -> &[u8] {
        self.get(index).map(|v| v.as_slice()).unwrap_or(b"")
    }
}

impl FieldAccess for &[Vec<u8>] {
    fn field(&self, index: usize) -> &[u8] {
        self.get(index).map(|v| v.as_slice()).unwrap_or(b"")
    }
}

/// A record plus the type bits retained by a non-CSV reader.
pub struct TypedRecord<'a> {
    pub fields: &'a [Vec<u8>],
    pub text_fields: &'a [bool],
}

impl FieldAccess for TypedRecord<'_> {
    fn field(&self, index: usize) -> &[u8] {
        self.fields.get(index).map(|v| v.as_slice()).unwrap_or(b"")
    }

    fn is_text(&self, index: usize) -> bool {
        self.text_fields.get(index).copied().unwrap_or(false)
    }
}

/// Compute the common columns and old/new-only lists.
pub fn intersect_headers(
    old_headers: &[Vec<u8>],
    new_headers: &[Vec<u8>],
    key_columns: &[Vec<u8>],
) -> ColumnIntersection {
    let key_columns: HashSet<&[u8]> = key_columns.iter().map(|column| column.as_slice()).collect();
    let mut new_index: HashMap<&[u8], usize> = HashMap::new();
    for (idx, name) in new_headers.iter().enumerate() {
        if key_columns.contains(name.as_slice()) {
            continue;
        }
        new_index.insert(name.as_slice(), idx);
    }

    let mut common = Vec::new();
    let mut old_only = Vec::new();
    let mut old_seen: HashSet<&[u8]> = HashSet::new();

    for (idx, name) in old_headers.iter().enumerate() {
        if key_columns.contains(name.as_slice()) {
            continue;
        }
        old_seen.insert(name.as_slice());
        if let Some(new_idx) = new_index.get(name.as_slice()) {
            common.push(CommonColumn {
                name: name.clone(),
                old_index: idx,
                new_index: *new_idx,
            });
        } else {
            old_only.push(name.clone());
        }
    }

    let mut new_only = Vec::new();
    for name in new_headers {
        if key_columns.contains(name.as_slice()) {
            continue;
        }
        if !old_seen.contains(name.as_slice()) {
            new_only.push(name.clone());
        }
    }

    ColumnIntersection {
        common,
        old_only,
        new_only,
    }
}

/// Determine numeric columns and refuse mixed/missingness cases (the default numeric contract:
/// a numeric value against a blank is `E_MISSINGNESS`).
pub fn detect_numeric_columns<RowId, Old, New, I>(
    columns: &[CommonColumn],
    rows: I,
) -> Result<Vec<CommonColumn>, ColumnTypingError<RowId>>
where
    RowId: Clone,
    Old: FieldAccess,
    New: FieldAccess,
    I: IntoIterator<Item = (RowId, Old, New)>,
{
    detect_numeric_columns_with(columns, rows, false)
}

/// Like [`detect_numeric_columns`]. With `tolerate_nullity` (`--non-numeric`), a blank on one
/// side against a numeric value on the other is a nullity flip that counts as numeric evidence
/// instead of a refusal; the flip itself is reported under `non_numeric.nullity_flips`. Mixed
/// types are still refused.
pub fn detect_numeric_columns_with<RowId, Old, New, I>(
    columns: &[CommonColumn],
    rows: I,
    tolerate_nullity: bool,
) -> Result<Vec<CommonColumn>, ColumnTypingError<RowId>>
where
    RowId: Clone,
    Old: FieldAccess,
    New: FieldAccess,
    I: IntoIterator<Item = (RowId, Old, New)>,
{
    let mut states: Vec<ColumnState<RowId>> = columns
        .iter()
        .cloned()
        .map(|column| ColumnState::new(column))
        .collect();

    for (row_id, old, new) in rows {
        for state in &mut states {
            let old_raw = old.field(state.column.old_index);
            let new_raw = new.field(state.column.new_index);

            let old_missing = is_missing_token(old_raw);
            let new_missing = is_missing_token(new_raw);

            if old_missing && new_missing {
                continue;
            }

            if old_missing || new_missing {
                let (present_raw, present_side, missing_side) = if old_missing {
                    (new_raw, Side::New, Side::Old)
                } else {
                    (old_raw, Side::Old, Side::New)
                };

                let present_is_text = match present_side {
                    Side::Old => old.is_text(state.column.old_index),
                    Side::New => new.is_text(state.column.new_index),
                };
                let present_num = if present_is_text {
                    Ok(None)
                } else {
                    parse_numeric(present_raw)
                }
                .map_err(|error| {
                    ColumnTypingError::NumericParse(NumericParseError {
                        row_id: row_id.clone(),
                        column: state.column.name.clone(),
                        side: present_side,
                        error,
                    })
                })?;
                if present_num.is_some() {
                    if tolerate_nullity {
                        if let Some(non_numeric) = state.first_non_numeric.take() {
                            return Err(ColumnTypingError::MixedTypes(MixedTypesError {
                                row_id: non_numeric.row_id,
                                column: state.column.name.clone(),
                                side: non_numeric.side,
                                value: non_numeric.value,
                            }));
                        }
                        state.saw_numeric = true;
                        continue;
                    }
                    return Err(ColumnTypingError::Missingness(MissingnessError {
                        row_id: row_id.clone(),
                        column: state.column.name.clone(),
                        missing_side,
                        present_value: present_raw.to_vec(),
                    }));
                }

                if state.saw_numeric {
                    return Err(ColumnTypingError::MixedTypes(MixedTypesError {
                        row_id: row_id.clone(),
                        column: state.column.name.clone(),
                        side: present_side,
                        value: present_raw.to_vec(),
                    }));
                }

                state.record_non_numeric(row_id.clone(), present_side, present_raw);
                continue;
            }

            let old_num = if old.is_text(state.column.old_index) {
                Ok(None)
            } else {
                parse_numeric(old_raw)
            }
            .map_err(|error| {
                ColumnTypingError::NumericParse(NumericParseError {
                    row_id: row_id.clone(),
                    column: state.column.name.clone(),
                    side: Side::Old,
                    error,
                })
            })?;
            let new_num = if new.is_text(state.column.new_index) {
                Ok(None)
            } else {
                parse_numeric(new_raw)
            }
            .map_err(|error| {
                ColumnTypingError::NumericParse(NumericParseError {
                    row_id: row_id.clone(),
                    column: state.column.name.clone(),
                    side: Side::New,
                    error,
                })
            })?;

            match (old_num.is_some(), new_num.is_some()) {
                (true, true) => {
                    if let Some(non_numeric) = state.first_non_numeric.take() {
                        return Err(ColumnTypingError::MixedTypes(MixedTypesError {
                            row_id: non_numeric.row_id,
                            column: state.column.name.clone(),
                            side: non_numeric.side,
                            value: non_numeric.value,
                        }));
                    }
                    state.saw_numeric = true;
                }
                (true, false) | (false, true) => {
                    let (non_numeric_raw, non_numeric_side) = if old_num.is_some() {
                        (new_raw, Side::New)
                    } else {
                        (old_raw, Side::Old)
                    };

                    if state.saw_numeric {
                        return Err(ColumnTypingError::MixedTypes(MixedTypesError {
                            row_id: row_id.clone(),
                            column: state.column.name.clone(),
                            side: non_numeric_side,
                            value: non_numeric_raw.to_vec(),
                        }));
                    }

                    state.record_non_numeric(row_id.clone(), non_numeric_side, non_numeric_raw);
                }
                (false, false) => {
                    if state.saw_numeric {
                        return Err(ColumnTypingError::MixedTypes(MixedTypesError {
                            row_id: row_id.clone(),
                            column: state.column.name.clone(),
                            side: Side::Old,
                            value: old_raw.to_vec(),
                        }));
                    }
                    state.record_non_numeric(row_id.clone(), Side::Old, old_raw);
                }
            }
        }
    }

    let numeric = states
        .into_iter()
        .filter(|state| state.saw_numeric)
        .map(|state| state.column)
        .collect();

    Ok(numeric)
}

#[derive(Debug)]
struct ColumnState<RowId> {
    column: CommonColumn,
    saw_numeric: bool,
    first_non_numeric: Option<NonNumeric<RowId>>,
}

impl<RowId> ColumnState<RowId> {
    fn new(column: CommonColumn) -> Self {
        Self {
            column,
            saw_numeric: false,
            first_non_numeric: None,
        }
    }

    fn record_non_numeric(&mut self, row_id: RowId, side: Side, value: &[u8]) {
        if self.first_non_numeric.is_none() {
            self.first_non_numeric = Some(NonNumeric {
                row_id,
                side,
                value: value.to_vec(),
            });
        }
    }
}

#[derive(Debug)]
struct NonNumeric<RowId> {
    row_id: RowId,
    side: Side,
    value: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str, old_index: usize, new_index: usize) -> CommonColumn {
        CommonColumn {
            name: name.as_bytes().to_vec(),
            old_index,
            new_index,
        }
    }

    fn record(fields: &[&[u8]]) -> Vec<Vec<u8>> {
        fields.iter().map(|field| field.to_vec()).collect()
    }

    #[test]
    fn intersect_headers_excludes_key() {
        let old = vec![b"id".to_vec(), b"a".to_vec(), b"b".to_vec()];
        let new = vec![b"a".to_vec(), b"id".to_vec(), b"c".to_vec()];
        let intersection = intersect_headers(&old, &new, &[b"id".to_vec()]);
        assert_eq!(
            intersection.common,
            vec![CommonColumn {
                name: b"a".to_vec(),
                old_index: 1,
                new_index: 0
            }]
        );
        assert_eq!(intersection.old_only, vec![b"b".to_vec()]);
        assert_eq!(intersection.new_only, vec![b"c".to_vec()]);
    }

    #[test]
    fn numeric_column_detected() {
        let columns = vec![column("a", 0, 0)];
        let rows = vec![
            (1u64, record(&[b"1"]), record(&[b"2"])),
            (2u64, record(&[b""]), record(&[b""])),
        ];
        let numeric = detect_numeric_columns(&columns, rows).expect("numeric");
        assert_eq!(numeric.len(), 1);
        assert_eq!(numeric[0].name, b"a".to_vec());
    }

    #[test]
    fn non_numeric_column_is_ignored() {
        let columns = vec![column("a", 0, 0)];
        let rows = vec![(1u64, record(&[b"foo"]), record(&[b"bar"]))];
        let numeric = detect_numeric_columns(&columns, rows).expect("ok");
        assert!(numeric.is_empty());
    }

    #[test]
    fn mixed_types_numeric_then_text() {
        let columns = vec![column("a", 0, 0)];
        let rows = vec![
            (1u64, record(&[b"1"]), record(&[b"2"])),
            (2u64, record(&[b"foo"]), record(&[b"bar"])),
        ];
        let err = detect_numeric_columns(&columns, rows).unwrap_err();
        assert!(matches!(&err, ColumnTypingError::MixedTypes(_)));
        let ColumnTypingError::MixedTypes(detail) = err else {
            return;
        };
        assert_eq!(detail.row_id, 2);
        assert_eq!(detail.side, Side::Old);
        assert_eq!(detail.value, b"foo".to_vec());
    }

    #[test]
    fn mixed_types_text_then_numeric_reports_first_text() {
        let columns = vec![column("a", 0, 0)];
        let rows = vec![
            (1u64, record(&[b"foo"]), record(&[b"bar"])),
            (2u64, record(&[b"1"]), record(&[b"2"])),
        ];
        let err = detect_numeric_columns(&columns, rows).unwrap_err();
        assert!(matches!(&err, ColumnTypingError::MixedTypes(_)));
        let ColumnTypingError::MixedTypes(detail) = err else {
            return;
        };
        assert_eq!(detail.row_id, 1);
        assert_eq!(detail.side, Side::Old);
        assert_eq!(detail.value, b"foo".to_vec());
    }

    #[test]
    fn missingness_is_refused() {
        let columns = vec![column("a", 0, 0)];
        let rows = vec![(7u64, record(&[b""]), record(&[b"9"]))];
        let err = detect_numeric_columns(&columns, rows).unwrap_err();
        assert!(matches!(&err, ColumnTypingError::Missingness(_)));
        let ColumnTypingError::Missingness(detail) = err else {
            return;
        };
        assert_eq!(detail.row_id, 7);
        assert_eq!(detail.missing_side, Side::Old);
        assert_eq!(detail.present_value, b"9".to_vec());
    }

    #[test]
    fn missing_vs_text_without_numeric_is_ignored() {
        let columns = vec![column("a", 0, 0)];
        let rows = vec![
            (1u64, record(&[b""]), record(&[b"foo"])),
            (2u64, record(&[b""]), record(&[b"bar"])),
        ];
        let numeric = detect_numeric_columns(&columns, rows).expect("ok");
        assert!(numeric.is_empty());
    }

    #[test]
    fn missing_vs_text_then_numeric_is_mixed_types() {
        let columns = vec![column("a", 0, 0)];
        let rows = vec![
            (1u64, record(&[b""]), record(&[b"foo"])),
            (2u64, record(&[b"1"]), record(&[b"2"])),
        ];
        let err = detect_numeric_columns(&columns, rows).unwrap_err();
        assert!(matches!(&err, ColumnTypingError::MixedTypes(_)));
        let ColumnTypingError::MixedTypes(detail) = err else {
            return;
        };
        assert_eq!(detail.row_id, 1);
        assert_eq!(detail.side, Side::New);
        assert_eq!(detail.value, b"foo".to_vec());
    }
}
