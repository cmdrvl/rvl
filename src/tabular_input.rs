//! Non-CSV inputs (JSONL, Parquet, XLSX/XLS) via the shared `cmdrvl-tabular` reader.
//!
//! The comparison pipeline is built around CSV bytes (dialect handling, record width rules,
//! numeric parsing, keys). Rather than fork it, a non-CSV input is read through tabular and
//! re-rendered as canonical CSV bytes IN MEMORY (comma, or the forced delimiter, `\n` line
//! ends, quotes only where needed), then handed to the unchanged CSV path. Consequences:
//!
//! - identical data in any container yields identical bytes after this step, so verdicts match
//!   across formats by construction (golden tests in `tests/formats.rs` check that);
//! - CSV and TSV inputs never come through here: they keep rvl's own reader so existing
//!   byte-deterministic reports cannot change;
//! - nothing is written to disk and tabular reads no environment variables.

use std::collections::BTreeMap;
use std::path::Path;

use cmdrvl_tabular::{CellClass, Format, OpenOptions, SheetSel, open, open_bytes};
use serde_json::value::RawValue;

/// A tabular refusal reduced to its typed, value-free parts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TabularRefusal {
    /// `E_*` code from cmdrvl-tabular (`E_IO` is reported as rvl's own `E_IO` instead).
    pub code: String,
    pub detail: String,
    /// Sorted context (sheet listings, row/column coordinates, type names; never cell values).
    pub context: serde_json::Value,
    pub is_io: bool,
}

/// Canonical CSV bytes plus the type bits that CSV itself cannot carry. The bits keep JSON
/// strings such as `"1"` distinct from numeric `1` without adding a marker to user-visible
/// output or changing tabular's public cell rendering.
#[derive(Debug, Clone)]
pub struct RenderedCsv {
    pub bytes: Vec<u8>,
    pub text_cells: Vec<Vec<bool>>,
}

/// Formats that go through tabular, by extension. Anything else (including `.csv`, `.tsv`,
/// `.txt`, no extension) keeps the CSV path unchanged.
pub fn is_tabular_path(path: &Path) -> Option<&'static str> {
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    match extension.as_str() {
        "jsonl" | "ndjson" => Some("jsonl"),
        "parquet" => Some("parquet"),
        "xlsx" | "xlsm" | "xls" => Some("xlsx"),
        _ => None,
    }
}

pub fn is_tabular_name(name: &str) -> bool {
    let extension = name
        .rsplit_once('.')
        .map(|(_, extension)| extension.to_ascii_lowercase());
    matches!(
        extension.as_deref(),
        Some("jsonl" | "ndjson" | "parquet" | "xlsx" | "xlsm" | "xls")
    )
}

fn format_for_name(name: &str) -> Option<Format> {
    let extension = name.rsplit_once('.')?.1.to_ascii_lowercase();
    match extension.as_str() {
        "jsonl" | "ndjson" => Some(Format::Jsonl),
        "parquet" => Some(Format::Parquet),
        "xlsx" | "xlsm" | "xls" => Some(Format::Xlsx),
        _ => None,
    }
}

/// Read `path` through tabular and render it as CSV bytes with `delimiter`.
pub fn read_as_csv(
    path: &Path,
    sheet: Option<&str>,
    delimiter: u8,
) -> Result<RenderedCsv, Box<TabularRefusal>> {
    let opts = OpenOptions {
        sheet: sheet.map(SheetSel::parse),
        ..OpenOptions::default()
    };
    let table = open(path, &opts).map_err(refusal_parts)?;
    let source = (format_for_name(&path.to_string_lossy()) == Some(Format::Jsonl))
        .then(|| std::fs::read(path).ok())
        .flatten();
    render_table(table, delimiter, source.as_deref())
}

/// Read a native tabular container from memory and render it as canonical CSV bytes.
pub fn render_bytes_as_csv(
    bytes: &[u8],
    name: &str,
    sheet: Option<&str>,
    delimiter: u8,
) -> Result<RenderedCsv, Box<TabularRefusal>> {
    let opts = OpenOptions {
        format: format_for_name(name),
        sheet: sheet.map(SheetSel::parse),
        ..OpenOptions::default()
    };
    let table = open_bytes(bytes.to_vec(), Some(name), &opts).map_err(refusal_parts)?;
    render_table(
        table,
        delimiter,
        (opts.format == Some(Format::Jsonl)).then_some(bytes),
    )
}

fn render_table(
    mut table: cmdrvl_tabular::Table,
    delimiter: u8,
    source_jsonl: Option<&[u8]>,
) -> Result<RenderedCsv, Box<TabularRefusal>> {
    debug_assert!(matches!(
        table.format(),
        Format::Jsonl | Format::Parquet | Format::Xlsx
    ));

    let mut writer = csv::WriterBuilder::new()
        .delimiter(delimiter)
        .terminator(csv::Terminator::Any(b'\n'))
        .from_writer(Vec::new());
    writer
        .write_record(table.headers())
        .map_err(|_| render_failure())?;
    let text_cells = source_jsonl
        .map(|source| jsonl_text_cells(source, table.headers()))
        .unwrap_or_default();
    let mut rendered_rows = Vec::new();
    for row in table.rows() {
        let row = row.map_err(refusal_parts)?;
        if source_jsonl.is_none() {
            rendered_rows.push(
                row.cells
                    .iter()
                    .map(|cell| cell.classify() == CellClass::Text)
                    .collect(),
            );
        }
        writer
            .write_record(row.cells.iter().map(|cell| cell.as_bytes()))
            .map_err(|_| render_failure())?;
    }
    Ok(RenderedCsv {
        bytes: writer.into_inner().map_err(|_| render_failure())?,
        text_cells: if source_jsonl.is_some() {
            text_cells
        } else {
            rendered_rows
        },
    })
}

/// Recover JSON string-vs-number identity that the shared table cell bytes intentionally
/// flatten. This is metadata only: tabular remains the parser and source of rendered values.
fn jsonl_text_cells(source: &[u8], headers: &[Vec<u8>]) -> Vec<Vec<bool>> {
    source
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.iter().all(u8::is_ascii_whitespace))
        .filter_map(|line| {
            let fields = serde_json::from_slice::<BTreeMap<String, Box<RawValue>>>(line).ok()?;
            Some(
                headers
                    .iter()
                    .map(|header| {
                        std::str::from_utf8(header)
                            .ok()
                            .and_then(|name| fields.get(name))
                            .is_some_and(|value| value.get().trim_start().starts_with('"'))
                    })
                    .collect(),
            )
        })
        .collect()
}

fn refusal_parts(refusal: cmdrvl_tabular::Refusal) -> Box<TabularRefusal> {
    Box::new(TabularRefusal {
        code: refusal.code.as_str().to_owned(),
        detail: refusal.detail,
        context: serde_json::to_value(&refusal.context)
            .unwrap_or_else(|_| serde_json::Value::Object(Default::default())),
        is_io: refusal.code == cmdrvl_tabular::RefusalCode::EIo,
    })
}

fn render_failure() -> Box<TabularRefusal> {
    Box::new(TabularRefusal {
        code: "E_IO".to_owned(),
        detail: "could not render the input as CSV in memory".to_owned(),
        context: serde_json::Value::Object(Default::default()),
        is_io: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_non_csv_extensions_are_routed_to_tabular() {
        for (name, want) in [
            ("a.jsonl", Some("jsonl")),
            ("a.NDJSON", Some("jsonl")),
            ("a.parquet", Some("parquet")),
            ("a.xlsx", Some("xlsx")),
            ("a.xlsm", Some("xlsx")),
            ("a.xls", Some("xlsx")),
            ("a.csv", None),
            ("a.tsv", None),
            ("a.txt", None),
            ("a", None),
        ] {
            assert_eq!(is_tabular_path(Path::new(name)), want, "{name}");
        }
    }
}
