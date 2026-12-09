# rvl

![rvl: numeric change explainer. A painterly dashboard comparing two snapshots of a loan portfolio joined on loan_id, with a ranked-by-magnitude table highlighting the top three changes (LN-4117 payoff in red, LN-2208 rate-reset in amber, LN-3091 small balance change in cyan) and seven more rows below. An aggregate row reports 3,201 loans compared, 187 changes, 12 material, 175 minor, 0 type drift. A WHAT RVL DOES NOT DO panel explicitly names shape (use first) and canon (use first). Two side-by-side physical printouts on the desk show the same comparison with the relevant cells highlighted and handwritten operator-questions in the margins (payoff confirmed? rate reset, in covenant?).](docs/images/rvl.webp)

> *Two files. Fifty thousand cells. Something changed. Here's what.*

<div align="center">

[![CI](https://github.com/cmdrvl/rvl/actions/workflows/ci.yml/badge.svg)](https://github.com/cmdrvl/rvl/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![GitHub release](https://img.shields.io/github/v/release/cmdrvl/rvl)](https://github.com/cmdrvl/rvl/releases)

**Two files. 50,000 cells. Something changed. What?**

```bash
brew install cmdrvl/tap/rvl
```

</div>

> **Try `rvl` offline in your browser:** Walk through the interactive 4-step demo and copy-ready Claude Artifact prompt at **[cmdrvl.com/tools/rvl/](https://cmdrvl.com/tools/rvl/)** (zero uploads, works offline) · Browse all 17 interactive CLI demos at **[cmdrvl.com/tools/](https://cmdrvl.com/tools/)**.

---

Two CSV exports. 50,000 numeric cells. Your boss wants to know what changed and whether it matters — by end of day. You could open Excel and start scrolling. You could write a pandas script and spend the afternoon debugging edge cases. Or you could ask for the answer.

**rvl finds the smallest set of numeric changes that explain the difference.** Three cells out of thousands, ranked by unscaled `abs(delta)`, accounting for 95.2% of total numeric change. That's the whole answer — not a diff of every row, not a spreadsheet full of deltas. (Because ranking sums unscaled `abs(delta)` across common numeric columns, use single-unit tables or scope columns with `--profile` when mixing dollars with rates or ratios.) If nothing changed, rvl proves it: every cell checked, max delta below tolerance, deterministic guarantee.

### What makes this different

- **Explanations, not diffs** — rvl doesn't show you every change. It ranks cells by `abs(delta)` and prints only the smallest prefix that reaches your coverage threshold (default 95%). Three cells explaining 95% of change is more useful than 10,000 rows of diff output.
- **Refuses instead of guessing** — if the top 25 contributors can't reach the threshold, rvl refuses with `E_DIFFUSE` instead of printing a misleading partial list. If rows are reordered without a key, it refuses with `E_NEED_KEY` and suggests which column to use.
- **Zero config** — auto-detects delimiters, parses currency symbols (`$1,234.56`), accounting parentheses (`(123.45)` → negative), and thousands separators. No format flags needed.
- **Tolerance built in** — floating-point noise below `1e-9` (configurable) is zeroed out. No false positives from rounding differences.
- **CSV, TSV, JSONL, Parquet and Excel** — `rvl old.xlsx new.parquet --sheet loans --key id` works, and the two inputs may be different formats. See [Input formats](#input-formats).

---

## Library feature boundary

The default `native` feature keeps filesystem-backed `LockSet::load`,
`LockSet::verify`, and `profile::load_profile_from_path` available for the
CLI. Disable default features for a filesystem-free comparison kernel; the
pure `compare_bytes` API remains available, while those path entry points are
intentionally not compiled. The `cli` feature enables `native` automatically.

Set coverage and tolerance through checked decimal strings before calling
`compare_bytes`.

```rust
let mut options = rvl::CompareOptions::default();
options.set_threshold_str("0.99")?;
options.set_tolerance_str("0.005")?;
```

These setters update the values used by comparisons and leave the previous
setting intact on error. Migrate direct assignments to the old public fields
to the setters. `threshold()` and `tolerance()` return approximate values for
display. Run `cargo test --no-default-features` for the portable test suite.

## Input formats

rvl reads CSV, TSV, JSONL / NDJSON, Parquet and XLSX/XLS, chosen by file extension, and the old and new files may be different formats. CSV and TSV (and any other extension) go through rvl's own reader exactly as before. JSONL, Parquet and Excel go through the shared [`cmdrvl-tabular`](https://github.com/cmdrvl/tabular) reader, which renders every value to one canonical text form; rvl then feeds that text, in memory, to the same CSV pipeline, so the same data gives the same comparison in any container (`tests/formats.rs` runs all 25 old × new pairings of the five formats against the CSV result, redacted and `--explicit`). For JSONL, rvl also retains whether each source cell was a JSON string or number: numeric comparisons use exact decimals, while a JSON string such as `"1"` never becomes numeric key `1`.

- **Worksheets:** `--sheet <name|index>` picks the sheet for both files; `--old-sheet` / `--new-sheet` override per side. A workbook with several sheets and no sheet flag refuses `E_INPUT_FORMAT` (`detail.tabular_code` = `E_AMBIGUOUS_SHEET`, with the sheet list).
- **Refusals:** anything the shared reader refuses (a Parquet binary or nested column, an unsupported Excel cell, a file whose content disagrees with its extension, an unknown sheet) is `E_INPUT_FORMAT`, with the reader's typed code and coordinates in `detail` and never a cell value. A missing file is the ordinary `E_IO`.
- **Dates, timestamps and decimals** arrive as ISO text (`2024-02-29`, `2018-11-02T19:22:09.153Z`, `12.50`), which rvl treats as non-numeric labels, not numbers; see the tabular README for the exact forms. An Excel date and a midnight datetime are the same text.
- **Not covered:** `--delimiter` applies to CSV text only (non-CSV inputs are rendered with it if you pass one, otherwise with a comma); `--lock` hashes the file bytes as they are on disk; large Excel and Parquet files are read into memory by their libraries (rvl already holds both inputs in memory).

## Quick Example

> **Redacted by default.** rvl is zero-retention safe out of the box: without `--explicit`, human and JSON output show contributor refs and shares of total change but **no raw data values and no raw contributor identity** (no old/new/delta numbers, no key values, no data column names in contributors, no changed-field text). Add `--explicit` to see the values. The examples below use `--explicit`; the redacted form follows.

```bash
$ rvl old.csv new.csv --key id --explicit
```

```
RVL

REAL CHANGE

Compared: old.csv -> new.csv
Alignment: key=id
Columns: common=3 old_only=0 new_only=0
Checked: 1,003 rows, 3 numeric columns (3,009 cells)
Dialect(old): delimiter=, quote=" escape=none
Dialect(new): delimiter=, quote=" escape=none
Ranking: abs(delta) (unscaled)
Settings: threshold=95.0% tolerance=1e-9

3 cells explain 95.2% of total numeric change (threshold 95.0%):

1. NVDA.market_value_usd  +1.12e6  (4,250,000 -> 5,370,000)
2. MSFT.market_value_usd  -5.1e5  (3,890,000 -> 3,380,000)
3. AAPL.cost_basis_usd  +274000  (1,920,000 -> 2,194,000)

Everything else in common numeric columns is <= tolerance or in the tail (not required to reach threshold).
```

Out of 3,009 cells (all USD columns), **3 cells** explain 95.2% of total numeric change (`$1,904,000` of `$2,000,000`, with `$96,000` across 12 smaller positions in the tail). That's the whole answer.

The same run **without** `--explicit` (the default) keeps the verdict and shares, replaces each contributor's row and column with ordinal refs, and drops the values:

```bash
$ rvl old.csv new.csv --key id
```

```
3 cells explain 95.2% of total numeric change (threshold 95.0%):

1. redacted:ref:k1.redacted:ref:c1  +56.0% of total change
2. redacted:ref:k2.redacted:ref:c1  -25.5% of total change
3. redacted:ref:k3.redacted:ref:c2  +13.7% of total change
```

Use `--explicit` for local, non-sensitive runs where you want the numbers. Keep the default when output may be logged, pasted, or retained (for example `veil`/`airlock` zero-retention workflows). In `--json`, redacted contributors omit `old`, `new`, `delta`, `contribution` and `row_key`, and `row_id` / `column` are refs (see **Redacted contributor identity** below); `--explicit` adds the raw identity and the values.

```bash
# No change? Proof:
$ rvl old.csv old_copy.csv
# → NO REAL CHANGE (exit 0), max delta 7e-10

# Machine-readable:
$ rvl old.csv new.csv --json | jq '.contributors[0]'

# Exit code only (for scripts):
$ rvl old.csv new.csv > /dev/null 2>&1
$ echo $?  # 0 = no change, 1 = changed, 2 = refused
```

---

## The Three Outcomes

`rvl` always produces exactly one of three outcomes. There are no partial results, "and N more" buckets, or probabilistic scores.

### 1. REAL CHANGE

Printed when the top contributors (up to 25) explain ≥ threshold of total numeric change.

```
RVL

REAL CHANGE

Compared: old.csv -> new.csv
Alignment: key=id
Columns: common=3 old_only=0 new_only=0
Checked: 1,003 rows, 3 numeric columns (3,009 cells)
Dialect(old): delimiter=, quote=" escape=none
Dialect(new): delimiter=, quote=" escape=none
Ranking: abs(delta) (unscaled)
Settings: threshold=95.0% tolerance=1e-9

3 cells explain 95.2% of total numeric change (threshold 95.0%):

1. NVDA.market_value_usd  +1.12e6  (4,250,000 -> 5,370,000)
2. MSFT.market_value_usd  -5.1e5  (3,890,000 -> 3,380,000)
3. AAPL.cost_basis_usd  +274000  (1,920,000 -> 2,194,000)

Everything else in common numeric columns is <= tolerance or in the tail (not required to reach threshold).
```

*(Shown with `--explicit`; by default the cell label is a pair of refs and the signed delta and `(old -> new)` values are replaced by each cell's share of total change.)*

**How to read this:**
- **3 cells explain 95.2%** — only 3 numeric cells (out of 3,009) account for 95.2% of total numeric change.
- **Contributors** — ranked by `abs(delta)`, largest first. Each shows the cell label (`row_id.column`), signed delta, and old → new values.
- **Coverage** — cumulative share of total change (L1 distance). rvl prints the smallest prefix of contributors whose cumulative coverage reaches the threshold.
- **Threshold** — if the top 25 contributors can't reach 95%, rvl refuses (`E_DIFFUSE`) instead of printing a misleading partial list.

### 2. NO REAL CHANGE

Printed when all numeric deltas are within tolerance.

```
RVL

NO REAL CHANGE

Compared: old.csv -> new.csv
Alignment: row-order (no key)
Columns: common=15 old_only=2 new_only=1
Checked: 4,183 rows, 12 numeric columns (50,196 cells)
Dialect(old): delimiter=, quote=" escape=none
Dialect(new): delimiter=, quote=" escape=none
Ranking: abs(delta) (unscaled)
Settings: threshold=95.0% tolerance=1e-9
Max abs delta: 7e-10 (<= tolerance 1e-9).
No numeric deltas above tolerance in common numeric columns.
```

**How to read this:**
- **Max abs delta** — the largest absolute difference observed across all cells (before tolerance zeroing). Proves nothing slipped through.
- This is a deterministic guarantee: every common numeric cell was checked.

### 3. REFUSAL

Printed when rvl cannot produce a deterministic verdict. Always includes a concrete next step.

```
RVL ERROR (E_KEY_DUP)

Compared: old.csv -> new.csv
Alignment: key=id
Dialect(old): delimiter=, quote=" escape=none
Dialect(new): delimiter=, quote=" escape=none
Settings: threshold=95.0% tolerance=1e-9

Cannot align rows: key "id" is not unique in old.csv (first duplicate: "A123" at data record 184).
Next: choose a unique key column or dedupe the data, then rerun.
```

**How to read this:**
- **Error code** — machine-stable identifier (e.g., `E_KEY_DUP`). See [Refusal Codes](#refusal-codes).
- **Example** — first concrete instance of the problem (file, record number, value).
- **Next** — a concrete rerun command or remediation step. Refusals are operator handoffs, never dead ends.

---

## How It Works

### Alignment

**Row-order mode** (no `--key`): rows align by position. Requires identical non-blank row counts. If rvl detects that rows are shuffled (via key discovery), it refuses with `E_NEED_KEY` and suggests a `--key` to use.

**Key mode** (`--key <column>`): rows align by matching key values. Key values are ASCII-trimmed, must be non-empty and unique within each file, and must match exactly between files. Numeric spellings are compared as exact mathematical values (`1`, `1.0`, `1.00` and `1e0` match); JSON strings remain strings and do not match numeric keys. Any violation produces a specific refusal (`E_NO_KEY`, `E_KEY_EMPTY`, `E_KEY_DUP`, `E_KEY_MISMATCH`).

### Numeric Columns

Only columns present in **both** files are compared. Only numeric columns are diffed. A column is numeric if every aligned row is either missing on both sides or parseable finite numbers on both sides.

**Supported numeric formats:**
- Plain: `123`, `-123.45`, `1e6`, `-1.2E-3`
- Thousands separators: `1,234`, `-1,234,567.89` (US-style, 3-digit groups)
- Currency prefix: `$123.45`, `-$1,234.56`, `$-100`
- Accounting parentheses: `(123.45)` → parsed as `-123.45`
- Leading `+` is allowed: `+123`, `+$1,234.56`

**Missing tokens** (case-insensitive): empty string, `-`, `NA`, `N/A`, `NULL`, `NAN`, `NONE`.

### Tolerance

Absolute noise floor applied per-cell. If `abs(new - old) <= tolerance`, the delta is treated as zero (no contribution). The comparison uses exact decimal arithmetic; the original CLI token controls the tolerance, so a value such as `1.1000000000000000001` is not rounded to binary `f64` before the verdict. Default: `1e-9`. There is no relative/percentage tolerance in v0.

Decimal values in reports, human output, capsules and witness parameters use the deterministic normalized exact form. The coverage, share and cumulative-share ratios remain bounded display-only `f64` values; they do not decide the verdict or round any echoed decimal.

`max_abs_delta` in the output tracks the largest raw delta observed (before zeroing) for transparency.

### Threshold and Coverage

- **Total change** = sum of all `abs(delta)` values above tolerance (L1 distance across all common numeric cells).
- **Contribution** = `abs(delta)` for a single cell (after tolerance).
- **Coverage** = sum of top contributor contributions / total change.
- **Threshold** (default `0.95`) = minimum coverage required for a REAL CHANGE verdict.
- **MAX_CONTRIBUTORS** = 25 (hard cap, not configurable in v0).

If the top 25 contributors can't reach the threshold, rvl refuses with `E_DIFFUSE` rather than printing an incomplete explanation. Lower the threshold explicitly if needed: `--threshold 0.80`.

**Exact answers beyond f64.** Two finite numbers can differ by more than a 64-bit float can hold (`1e308` against `-1e308`), and finite differences can add up past that range. rvl still answers from exact decimal arithmetic and prints the normalized exact values; it does not return `E_NUMERIC_OVERFLOW` merely because a report field cannot fit in `f64`. `E_NUMERIC_OVERFLOW` is reserved for the bounded exact-decimal input or arithmetic contract (for example, an exponent, coefficient, or scale beyond the core limit), and is redacted unless `--explicit`.

### Contributor Ranking

Contributors are ranked by `abs(delta)` descending (unscaled — large-magnitude columns dominate by design). Ties are broken by row ID ascending, then column name ascending (byte order). rvl prints only the smallest prefix of contributors whose cumulative coverage reaches the threshold.

---

## How rvl Compares

| Capability | rvl | Excel / Sheets | `diff` / `csvdiff` | Custom pandas script |
|------------|-----|----------------|---------------------|----------------------|
| Ranked numeric explanation | ✅ Top-K with coverage proof | ❌ Manual | ❌ Row-level only | ⚠️ You write it |
| Deterministic verdict | ✅ Always | ❌ Human judgment | ⚠️ Text diff only | ⚠️ You write it |
| Tolerance handling | ✅ Built-in | ❌ Manual rounding | ❌ None | ⚠️ You write it |
| Refusal on ambiguity | ✅ Never wrong, refuses instead | ❌ Silent errors | ❌ Garbage in/out | ❌ Crashes |
| Auto-detects delimiters | ✅ | N/A | ❌ | ❌ |
| Setup time | ✅ One curl command | N/A | ⚠️ Minutes | ❌ Hours |
| Machine-readable output | ✅ `--json` | ❌ | ⚠️ Text only | ✅ |

**When to use rvl:**
- Monthly/quarterly reconciliation of CSV exports (holdings, positions, balances)
- CI gate: did the pipeline output actually change?
- Audit trail: prove what changed and by how much

**When rvl might not be ideal:**
- Non-numeric diffs (text columns, schema changes) — use [`shape`](https://github.com/cmdrvl/shape) for structural checks first
- Files that don't fit in memory
- Diffs where you need relative (percentage) tolerance — not yet supported in v0

---

## Installation

### Homebrew (Recommended)

```bash
brew install cmdrvl/tap/rvl
```

### Shell Script

```bash
curl -fsSL https://raw.githubusercontent.com/cmdrvl/rvl/main/scripts/install.sh | bash
```

### Windows (PowerShell)

```powershell
Set-ExecutionPolicy -ExecutionPolicy Bypass -Scope Process -Force; iex ((New-Object System.Net.WebClient).DownloadString('https://raw.githubusercontent.com/cmdrvl/rvl/main/scripts/install.ps1'))
```

### From Source

```bash
cargo build --release
./target/release/rvl --help
```

Prebuilt binaries are available for x86_64 and ARM64 on Linux, macOS, and Windows (x86_64). Each release includes SHA256 checksums, cosign signatures, and an SBOM.

---

## CLI Reference

```
rvl <old.csv> <new.csv> [OPTIONS]
```

### Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--key <column>` | string | *(none)* | Align rows by key column value. Without this, rows align by position (1st↔1st, 2nd↔2nd, etc.). |
| `--key-mode <exact\|overlap>` | string | `exact` | Key-set policy. `exact` requires identical key sets (else `E_KEY_MISMATCH`, whose `next_command` is a runnable `--key-mode overlap` rerun). `overlap` compares continuing keys only, reports `alignment.key_membership` (overlap / old-only / new-only counts), and scopes the verdict to continuing rows; zero overlap refuses `E_NO_OVERLAP`. Needs `--key` or a profile key. |
| `--missing-policy <refuse\|skip-partial>` | string | `refuse` | In keyed overlap mode, `skip-partial` excludes each numeric-vs-blank cell pair independently. The JSON `alignment` includes the exclusion count, counts by column and direction, and up to ten affected keys (redacted by default). `counts.numeric_cells_checked` counts pairs with numbers on both sides. Zero remaining pairs refuse with `E_NO_NUMERIC_COMPARISONS`. |
| `--threshold <float>` | float | `0.95` | Coverage target (0 < x ≤ 1.0). The minimum fraction of total numeric change that the top contributors must explain. |
| `--tolerance <float>` | float | `1e-9` | Per-cell noise floor (x ≥ 0). Absolute deltas ≤ this value are treated as zero. |
| `--delimiter <delim>` | string | *(auto-detect)* | Force CSV delimiter for both files. See [Delimiter](#delimiter). |
| `--exhaustive` | flag | `false` | Emit every changed numeric cell above tolerance instead of the smallest explanation prefix. |
| `--audit-fields` | flag | `false` | With `--exhaustive` and an active profile, emit exact changes in profile-scoped non-numeric fields. |
| `--non-numeric` | flag | `false` | Compare common non-numeric columns without a profile: date shifts, categorical transitions, text churn, nullity flips and row churn. |
| `--max-audit-changes <n>` | integer | `10000` | Maximum changed cells to emit in audit modes before refusing with `E_AUDIT_LIMIT`. |
| `--profile <path>` | string | *(none)* | Use a profile YAML for key derivation and column scoping. |
| `--profile-id <id>` | string | *(none)* | Resolve a frozen profile from `~/.cmdrvl/config/profile/profiles/*.yaml`; legacy `~/.epistemic/profiles` is copied on first default use. |
| `--exit-zero-on-change` | flag | `false` | Exit `0` instead of `1` on REAL CHANGE so `set -e` scripts do not abort on an expected change. Refusals still exit `2`; `doctor` exit codes are never affected. |
| `--lock <lockfile>` | path (repeatable) | *(none)* | Verify both inputs against pinned `lock.v0` lockfile(s) before comparing with R1 matching: leading `./` is ignored, exact normalized path wins, otherwise one normalized basename path is required, and every candidate digest must match. Refuses `E_INPUT_NOT_LOCKED` / `E_INPUT_DRIFT`. Verified lockfile identities appear in the JSON `lock` array and the witness record. |
| `--capsule-dir <dir>` (alias `--capsule-out`) | string | *(disabled)* | Write deterministic replay capsule artifacts (`manifest.json`, `old.csv`, `new.csv`, `output.txt`, `replay.sh`, and `profile.yaml` when a profile is active) to `<dir>/capsule-<id>/`. |
| `--json` | flag | `false` | Emit a single JSON object on stdout instead of human-readable output. |
| `--explicit` | flag | `false` (redacted) | Show raw data values (old/new/delta, key samples, audit field text). **Default is redacted for zero-retention safety**: output carries labels, counts and shares only. |
| `--no-witness` | flag | `false` | Suppress witness ledger recording. |

Invalid `--threshold` or `--tolerance` values are CLI argument errors (exit 2).

### Lock matching and two-period inputs

`--lock` uses the shared R1 names-and-digests rule. Leading `./` is removed from the typed input
name and lock member paths; no other trimming or path cleanup is performed, and a backslash is a
literal character except that Windows converts a typed backslash to `/` before matching. An exact
normalized path wins. Otherwise, a basename match is allowed only when all candidates have one
member path, every candidate digest is usable, and every candidate digest matches the input. This
means that passing two per-period lockfiles that both call their member `loans.csv` but pin
different bytes now refuses with `E_INPUT_DRIFT`, even when the input is correct for one period.

For two periods, lock the parent folder once and pass the distinct relative member paths from the
parent directory:

```bash
rvl dec/loans.csv nov/loans.csv --lock parent.lock.json --json
```

The parent-folder lock preserves period identity and reports drift if either period's bytes are
swapped. If a command reads only one period, passing only that period's lock remains an option.

### Exit Codes

| Code | Meaning |
|------|---------|
| `0` | NO REAL CHANGE (or REAL CHANGE with `--exit-zero-on-change`; `doctor`: healthy) |
| `1` | REAL CHANGE, a normal expected outcome (`doctor`: unhealthy) |
| `2` | REFUSAL or CLI error |

**`set -e` scripts:** exit `1` on REAL CHANGE aborts a `set -e` shell. Pass `--exit-zero-on-change` (REAL CHANGE then exits `0`, refusals still exit `2`), or guard the call: `rvl a.csv b.csv || [ $? -eq 1 ]`. The flag never changes `doctor`'s exit codes.

**Typos:** a usage error (exit `2`, empty stdout) for an unknown flag or subcommand gets one extra stderr line, ``hint: did you mean `--json`?``, when exactly one flag or subcommand of the command you are inside is one edit away (a swapped pair counts as one). Ties and far misses get no hint, and a hint is never offered for a flag the current command does not have. A single bare word one edit from a subcommand (`rvl witnes`) gets a hint; a word with a `/` or `.` (a file name) or two inputs never does. Same behavior as `assess`.

**Environment:** `NO_COLOR` (any value) and `TERM=dumb` disable ANSI styling, and output is unstyled whenever it is not a TTY. `SOURCE_DATE_EPOCH` replaces the wall clock in the witness record timestamp.

### Output Routing

| Mode | REAL CHANGE | NO REAL CHANGE | REFUSAL |
|------|-------------|----------------|---------|
| Human (default) | stdout | stdout | stderr |
| `--json` | stdout | stdout | stdout |

In `--json` mode, stderr is reserved for process-level failures only (CLI parse errors, panics).

---

## Delimiter

### Auto-Detection (default)

Each file's delimiter is detected independently by sampling the header plus up to 200 data records (or ~64KB). Candidate delimiters are tried in order: `,` → `\t` → `;` → `|` → `^`. The candidate with the best score (most records parsed, most consistent field count, most fields) wins.

If multiple candidates tie and produce different parsed output, rvl refuses with `E_DIALECT`. If they produce identical output, the tie breaks by candidate order (comma first).

If auto-detection yields only 1 column, rvl refuses with `E_DIALECT` (the file may use an unsupported delimiter).

### `sep=` Directive

If the first non-blank line of a file is `sep=<char>` (e.g., `sep=;`), rvl uses that delimiter for the file (unless `--delimiter` overrides it). The `sep=` line is skipped during parsing.

### `--delimiter` (forced)

Overrides both auto-detection and `sep=` directives for **both** files. Accepted values:

| Format | Examples |
|--------|----------|
| Named | `comma`, `tab`, `semicolon`, `pipe`, `caret` (case-insensitive) |
| Hex | `0x09` (tab), `0x1f` (unit separator), `0x2c` (comma) |
| Single ASCII char | `,`, `\|`, `;` |

Valid range: ASCII `0x01`–`0x7F`, excluding `"` (`0x22`), `\r` (`0x0D`), `\n` (`0x0A`). Invalid values are CLI argument errors (exit 2). Use `tab` or `0x09`, not `\t` (no escape sequences).

---

## Profiles

Profiles can provide `include_columns` and an ordered `key` list. A one-element list behaves like `--key`; a multi-element list is a composite key, and rvl aligns rows by the complete tuple. When a profile is active, rvl compares only profile-scoped common numeric columns, excludes every key component from analysis, and derives the key from the profile unless `key: []` is used.

```yaml
include_columns: [unit_id, building, amount]
key: [unit_id, building]
```

Composite components are kept separate internally, so arbitrary byte values cannot collide. In JSON, `alignment.key_columns` and per-row `row_key` arrays are the authoritative machine-readable identity.

Profiles may also define `column_registry: <dir>`. rvl loads that registry directory, applies exact `canonical_type: "column_name"` aliases to normalized CSV headers, and then performs key lookup, column scoping, counts, contributors, capsules, and witness recording using the canonical header IDs.

Relative `column_registry` paths resolve relative to the profile YAML file. Missing or malformed registries refuse with `E_PROFILE_REGISTRY`; there is no fuzzy header matching or case/punctuation normalization.

### Column Registry Content Hash

When a profile uses `column_registry`, rvl computes the same registry content hash contract shared by `profile` and `shape`. The registry locator path is never hashed. Absolute paths are used as-is; relative paths resolve relative to the profile YAML file.

CRV1 does not redefine `profile_sha256`. Frozen profiles may carry `column_registry_hash` in their canonical YAML so `profile_sha256` covers registry bytes transitively; rvl still recomputes the registry content hash from the loaded registry files at read time for runtime audit, witness, and capsule metadata.

The framed byte stream is:

1. `registry.json` first. It must exist, parse as JSON, and be a JSON object.
2. Then direct child `*.json` files with UTF-8 file names, excluding `registry.json` and `_build.json`, sorted by file name.
3. For each file: `relative_path_bytes`, `0x00`, ASCII decimal byte length, `0x00`, raw file bytes, `0xff`.

rvl hashes that framed raw byte stream with BLAKE3 and records it as `blake3:<hex>`. JSON parsing is only for validation and alias loading; the hash is not computed from parsed JSON, pretty-printed JSON, normalized text, or the resolved absolute registry path.

Only entries with `canonical_type: "column_name"` affect header aliases. Duplicate alias inputs are first-wins in sorted file order. Non-column entries are skipped for aliasing but still affect the registry hash because their file bytes are included.

---

## Exhaustive Audit

By default, rvl prints the smallest numeric contributor prefix that reaches the coverage threshold and refuses with `E_DIFFUSE` when the top 25 contributors cannot explain enough change.

Use `--exhaustive` when you need an audit listing of every changed numeric cell above tolerance:

```bash
rvl old.csv new.csv --key id --exhaustive --json
```

Exhaustive mode still uses the same parsing, alignment, profile scoping, tolerance, capsules, and witness semantics. By itself it remains numeric-only and refuses with `E_AUDIT_LIMIT` when changed cells exceed `--max-audit-changes`.

Add `--audit-fields` when you also need exact non-numeric field changes:

```bash
rvl old.csv new.csv --profile profile.yaml --exhaustive --audit-fields --json
```

Field audit is deliberately profile-scoped. It compares common non-numeric columns by exact parsed CSV bytes after header canonicalization; it does not trim, case-fold, fuzzy-match, or score text similarity. Field changes appear in `field_changes[]`, are redacted by default, include `old`/`new` only with `--explicit`, and count toward the same `--max-audit-changes` limit as numeric audit entries.

For a domain-agnostic non-numeric comparison, use `--non-numeric` without a profile:

```bash
rvl old.csv new.csv --key id --non-numeric --json
```

The `non_numeric` report contains deterministic `date_shifts[]`, low-cardinality `categorical_transitions[]` (including affected-row refs), high-cardinality `text_churn[]`, `nullity_flips[]`, and key/row `row_churn`. Dates are parsed when at least 95% of observed values are valid civil dates and report exact signed day deltas. Default output uses `[REDACTED]` for column labels and deterministic ordinal refs for values and affected rows (see below); `--explicit` shows encoded identifiers and values.

**Ordinal refs (default).** Categorical old and new values become `redacted:ref:v1`, `redacted:ref:v2`, ... (one value namespace for the whole output) and affected rows become `redacted:ref:k1`, `redacted:ref:k2`, ... (their own namespace, so a value and a key holding equal bytes do not share a ref). Numbers follow first appearance over the entries printed, in data order (never sorted by value, which would leak value order), so the same inputs give byte-identical output. No hash of any value is computed. A ref reveals which printed entries share a value and how many distinct values there are, never the content; refs are not comparable across different inputs.

**Redacted contributor identity (numeric mode, bd-u7n).** Without `--explicit`, the numeric `contributors` (JSON and the human "N cells explain ..." lines) never print a key value, a row position or a data column name. `row_id` is one ordinal ref per key TUPLE (`redacted:ref:k1`, `k2`, ...; a composite key is one ref, `row_key` is omitted) and `column` is `redacted:ref:c1`, `c2`, ...; the human label is `<row ref>.<column ref>`. Refs are numbered in contribution-rank (emission) order, never by value or name bytes, equal tuples or columns share a ref, and reruns are byte-identical. With `RVL_REDACTION_KEY` they become the `redacted:hmac-sha256:` markers described below (a row marker is the HMAC of the length-framed key components, a column marker the HMAC of the raw column bytes). `--explicit` prints the raw `row_id`, `row_key` and `column` and the values. An unusable key refuses `E_REDACTION_KEY_INVALID` (exit 2) in default numeric runs too; with `--explicit` numeric runs ignore the key. Not covered by this change: the `alignment` block and the human `Alignment: key=...` line still name the key COLUMNS, and `--capsule-dir` artifacts (input copies, manifest) keep real identifiers.

**Stable markers (opt-in).** Set `RVL_REDACTION_KEY` to a secret of at least 16 bytes (always in default numeric runs, and with `--non-numeric`) and values and rows become `redacted:hmac-sha256:<32 hex>`: HMAC-SHA256 (RustCrypto `hmac` 0.12 with `sha2` 0.10) of the raw value bytes (rows: the length-framed key components), truncated to 128 bits. Markers are stable across runs and inputs for the key holder and cannot be guessed without the key. A set-but-empty or shorter key refuses with `E_REDACTION_KEY_INVALID` (exit 2) before any input is read, even with `--explicit`, and never falls back to ordinal refs; the key is never printed, logged or written to the witness ledger. There is deliberately no random per-run salt: it would make output non-reproducible.

Changed in this release: the earlier default tokens `blake3:<16 hex>` (an unsalted hash of each value, reversible by dictionary) are gone from `categorical_transitions[].old`, `.new` and `affected_rows[]`. The JSON shape is unchanged (still strings). Other `blake3:` strings in rvl output (witness and capsule hashes of whole files) are unrelated. Numeric columns remain available to the ordinary numeric explanation in the same run.

**Blank to number is a nullity flip, not a refusal (`--non-numeric`).** A cell that is blank on one side and numeric on the other is counted under `non_numeric.nullity_flips` (`became_null` / `became_non_null`, per column) and, within the audit limit, as a field change (redacted unless `--explicit`); the run exits 1 `REAL_CHANGE` when something changed. Other numeric cells in the column are still compared numerically, and mixed text/number columns are still refused (`E_MIXED_TYPES`). Without `--non-numeric` the numeric contract is unchanged: a number against a blank refuses with `E_MISSINGNESS`.

**Refusals are redacted too.** Without `--explicit`, refusals that would name data (`E_MISSINGNESS`, `E_MIXED_TYPES`, `E_KEY_DUP`, `E_KEY_MISMATCH`, `E_HEADERS` for a duplicate header, and the suggested key columns of `E_ROWCOUNT`/`E_NEED_KEY`) print ordinal refs in both JSON and human output: `redacted:ref:v#` for a cell value, `redacted:ref:k#` for a key tuple (one ref per tuple), `redacted:ref:c#` for a data column name, numbered in the order they are emitted. With `RVL_REDACTION_KEY` they become `redacted:hmac-sha256:<32 hex>` markers as above (an unusable key refuses with `E_REDACTION_KEY_INVALID`). Without a key, the `E_KEY_MISMATCH` sample lists are withheld (counts remain, `samples_withheld: true`), because the samples are the byte-sorted head of each key set and numbering them would expose sort rank. The `--key` names you typed are echoed as typed. `--explicit` keeps the exact failing key, column and value.

Profiles may optionally override inference with `columns.<column>.type: date`, `categorical`, or `text`; the override is still domain-neutral and is carried into deterministic capsule replay. Hand-written profiles without both `profile_id` and `profile_sha256` keep these override meanings. A frozen profile carrying both freeze fields is different: `text` is read as the column's observed data type and rvl infers whether the values are dates, low-cardinality categories, or high-cardinality text. `date` and `categorical` remain explicit frozen-profile overrides when present, but the released profile 0.13.0 schema can emit `date` and does not have a `categorical` type; therefore a profile produced by that release cannot express "never categorical" for a frozen column. This is a deliberate behavior change for frozen profiles, and capsules preserve it.

---

## Agent / CI Integration

For the full toolchain guide, see the [Agent Operator Guide](https://github.com/cmdrvl/.github/blob/main/profile/AGENT_PROMPT.md).

Both `rvl` and [`shape`](https://github.com/cmdrvl/shape) are designed to be consumed by agents and pipelines, not just humans.

### Agent workflow: shape → rvl

```bash
# 1. Structural gate (is comparison even valid?)
shape old.csv new.csv --key id --json > shape.json
if [ $? -ne 0 ]; then
  # INCOMPATIBLE or REFUSAL — read .reasons or .refusal for why
  jq '.reasons // .refusal' shape.json
  exit 1
fi

# 2. Numeric explanation (only if structurally compatible)
# (default output is redacted: contributors carry share only; add --explicit for old/new/delta)
rvl old.csv new.csv --key id --json > rvl.json

# 3. Agent extracts the verdict
outcome=$(jq -r '.outcome' rvl.json)
if [ "$outcome" = "REAL_CHANGE" ]; then
  jq '.contributors[] | "\(.row_id).\(.column): \(.share)"' rvl.json
fi
```

### What makes this agent-friendly

- **Exit codes** — `0`/`1`/`2` map directly to pass/fail/error branching
- **`--json`** — structured output an agent can parse without regex
- **Refusals have next steps** — an agent can read `.refusal.code` and decide whether to retry with different flags or escalate
- **`rvl doctor triage --json`** — one-call read-only health report (`cmdrvl.doctor.v1`, exit `0` healthy / `1` unhealthy) with `next_actions`; `rvl --robot-triage` and `rvl doctor --robot-triage` are deprecated aliases that emit the same report
- **`rvl capabilities --json`** — prints the machine-readable `operator.v1` contract (identical to `--describe`): options, exit codes, refusals, env vars, side effects, agent surfaces
- **`rvl robot-docs guide`** — prints paste-ready operating notes without reading input files or writing witness records
- **`rvl --describe`** — prints the tool's `operator.json` contract so an agent can discover invocation, flags, and exit codes without reading docs

### Agent discovery commands

These commands are read-only. They do not parse CSVs, write witness ledgers, create capsules, or touch the network.

```bash
rvl capabilities --json
rvl robot-docs guide
rvl doctor --json                # cmdrvl.doctor.v1, mode health
rvl doctor triage --json         # mode triage (alias: rvl --robot-triage)
rvl doctor capabilities --json   # mode capabilities, embeds the operator.v1 contract
rvl doctor --fix  # exits 2 with safe read-only alternatives
```

### Capsule replay workflow (agent swarms)

Use capsules when you need a deterministic handoff between agents, CI jobs, or debugging sessions:

```bash
# 1. Produce the normal verdict and write a replay capsule sidecar
rvl old.csv new.csv --key id --json --capsule-dir ./capsules > run.json

# 2. Inspect generated capsule
ls ./capsules/capsule-*/
# manifest.json old.csv new.csv output.txt replay.sh [profile.yaml]

# 3. Re-run exactly from the capsule payload
cd ./capsules/capsule-<id>
./replay.sh > replay.json
```

`manifest.json` includes:
- original invocation args (`key`, `threshold`, `tolerance`, `delimiter`, `json`)
- outcome and refusal code (if any)
- contributor summary for REAL_CHANGE
- replay command plus artifact hashes for integrity checks

When `--profile` or `--profile-id` is active, capsules also include a local `profile.yaml` artifact and `replay.sh` uses it, so replay does not depend on the original working directory or `~/.cmdrvl/config/profile/profiles`. If that profile uses `column_registry`, the capsule also carries a local copy of the registry files and rewrites `profile.yaml` to point at that copy.

For troubleshooting, compare `run.json` vs `replay.json` outcome/refusal code first; if they differ, the environment or binary changed.

---

## Scripting Examples

Check if files changed (exit code only):

```bash
rvl old.csv new.csv > /dev/null 2>&1
echo $?  # 0 = no change, 1 = changed, 2 = refused
```

Extract top contributor from JSON:

```bash
rvl old.csv new.csv --json | jq '.contributors[0]'
```

Get total change magnitude:

```bash
rvl old.csv new.csv --json | jq '.metrics.total_change'
```

Handle refusals programmatically:

```bash
rvl old.csv new.csv --json | jq 'select(.outcome == "REFUSAL") | .refusal'
```

Force a tab-delimited comparison with relaxed threshold:

```bash
rvl old.tsv new.tsv --delimiter tab --key account_id --threshold 0.80
```

Gate a pipeline (shape before rvl):

```bash
shape old.csv new.csv --key loan_id --json > shape.json \
  && rvl old.csv new.csv --key loan_id --json > rvl.json
```

---

## Refusal Codes

Every refusal includes the error code, first concrete example, and a `Next:` remediation step.

| Code | Meaning | Next Step |
|------|---------|-----------|
| `E_IO` | File read error | Check file path and permissions |
| `E_ENCODING` | Unsupported encoding (UTF-16/32 BOM or NUL bytes) | Convert/re-export as UTF-8 |
| `E_CSV_PARSE` | CSV parse failure (invalid quoting/escaping) | Re-export as standard RFC4180 CSV |
| `E_HEADERS` | Missing header, duplicate headers, or rows wider than header | Fix headers or re-export |
| `E_DIALECT` | Delimiter ambiguous or undetectable | Use `--delimiter <delim>` or add `sep=<char>` to file |
| `E_NO_KEY` | `--key` column not found in one or both files | Use a column name that exists in both files |
| `E_KEY_EMPTY` | Empty key value in a non-blank row | Choose a key column with no empty values, or fill missing keys |
| `E_KEY_DUP` | Duplicate key values within a file | Choose a unique key column or dedupe the data |
| `E_KEY_MISMATCH` | Key sets differ between files (missing/extra keys) | Export comparable scopes or fix the join key |
| `E_ROWCOUNT` | Row count mismatch (row-order mode) | Use `--key <column>` for a missing/extra-keys report |
| `E_NEED_KEY` | Detected row reorder without `--key` | Use `--key <suggested>` (rvl prints candidates) |
| `E_PROFILE_REGISTRY` | Profile `column_registry` is missing, unreadable, or malformed | Fix the profile's registry path or files |
| `E_MIXED_TYPES` | Column has both numeric and non-numeric values | Normalize column values to numeric or exclude the column |
| `E_NO_NUMERIC` | No numeric columns in common | Ensure both files share at least one numeric column |
| `E_MISSINGNESS` | Numeric value vs. missing token in aligned cell | Fill missing values or exclude the column |
| `E_DIFFUSE` | Top 25 contributors can't reach threshold | Use `--threshold 0.80` (or lower) to accept less coverage |
| `E_AUDIT_LIMIT` | `--exhaustive` found more changed cells than `--max-audit-changes` | Rerun with a higher audit limit |
| `E_AUDIT_FIELDS_REQUIRES_EXHAUSTIVE` | `--audit-fields` was used without `--exhaustive` | Add `--exhaustive` |
| `E_AUDIT_FIELDS_REQUIRES_PROFILE` | `--audit-fields` was used without an active profile | Rerun with `--profile <path>` or `--profile-id <id>` |
| `E_INPUT_NOT_LOCKED` | `--lock` was given but an input matches no lockfile member | Add the file to the lock (`vacuum --json <dir> \| hashbytes \| lock --dataset-id <id> --output <lockfile>`) or pass the right lockfile |
| `E_INPUT_DRIFT` | An input's bytes differ from the hash pinned in the lockfile | Use the locked file, or re-lock if the change is expected. `next_command` is a runnable `lock verify <lockfile> --root <dir> --json` |

---

## Troubleshooting

### "E_NEED_KEY" even though rows look the same

Your rows are in a different order between files. rvl detected this and refuses rather than silently comparing wrong row pairs. Use the `--key` it suggests:

```bash
rvl old.csv new.csv --key loan_id
```

### "E_DIFFUSE" — can't reach threshold

Changes are spread across too many cells for the top 25 to explain 95%. This usually means a broad recalculation (e.g., FX revaluation). Lower the threshold:

```bash
rvl old.csv new.csv --threshold 0.80
```

### "E_MIXED_TYPES" on a column that looks numeric

A cell in that column has a value rvl can't parse as a number (check for stray text, #N/A variants not in the missing list, or locale-specific formatting). The error message shows the first offending cell.

### "E_DIALECT" — delimiter detection failed

Your file uses an uncommon delimiter or has inconsistent field counts. Force the delimiter:

```bash
rvl old.csv new.csv --delimiter pipe      # for |
rvl old.csv new.csv --delimiter 0x09      # for tab
rvl old.csv new.csv --delimiter semicolon # for ;
```

### Large files are slow

rvl loads both files into memory. For very large files (millions of rows), ensure sufficient RAM. There is no streaming mode in v0.

---

## Limitations

| Limitation | Detail |
|------------|--------|
| **Numeric columns only** | rvl compares numbers. Text column changes are ignored — use `diff` or `shape` for structural checks. |
| **Absolute tolerance only** | No relative/percentage tolerance in v0. A $0.01 delta on a $1M balance and a $0.01 balance are treated identically. |
| **MAX_CONTRIBUTORS = 25** | Hard cap, not configurable in v0. If change is spread across >25 cells, rvl refuses (`E_DIFFUSE`). |
| **In-memory** | Both files are loaded fully into memory. No streaming mode yet. |
| **Two files only** | No multi-file or directory comparison. |
| **No column filtering** | All common numeric columns are compared. You can't exclude specific columns in v0. |

---

## FAQ

### Why "rvl"?

Short for *reveal*. The tool reveals what actually changed, cutting through the noise.

### Is this just `diff` for CSVs?

No. `diff` shows you every line that's different. `rvl` tells you *which numeric changes matter* — the smallest set that explains the change. It's an explanation, not a diff.

### What if my files have different columns?

rvl compares only columns present in both files. Extra columns on either side are reported in the header but don't affect the verdict.

### Can I use this in CI/CD?

Yes. Exit codes (0/1/2) and `--json` output are designed for automation. Gate on exit code, or parse the JSON for richer assertions.

### What about non-US number formats (e.g., `1.234,56`)?

Not supported in v0. rvl assumes US-style formatting (comma as thousands separator, period as decimal).

### How does rvl relate to shape?

[`shape`](https://github.com/cmdrvl/shape) checks structural compatibility (do columns match? is the key valid?). `rvl` checks numeric content (what changed and by how much?). Run `shape` first to validate structure, then `rvl` to explain changes.

---

<details>
<summary><strong>JSON Output Reference</strong></summary>

A single JSON object on stdout. If the process fails before domain evaluation (e.g., invalid CLI args), JSON may not be emitted.

```jsonc
{
  "version": "rvl.v0",
  "outcome": "REAL_CHANGE",            // "REAL_CHANGE" | "NO_REAL_CHANGE" | "REFUSAL"
  "files": {
    "old": "old.csv",
    "new": "new.csv"
  },
  "alignment": {
    "mode": "key",                      // "key" | "row_order"
    "key_column": "u8:id",             // encoded display label, or null
    "key_columns": ["u8:id"]            // authoritative ordered key components
  },
  "dialect": {
    "old": { "delimiter": ",", "quote": "\"", "escape": null },
    "new": { "delimiter": ",", "quote": "\"", "escape": null }
  },
  "threshold": 0.95,
  "tolerance": 1e-9,
  "counts": {
    "rows_old": 1003,
    "rows_new": 1003,
    "rows_aligned": 1003,
    "columns_old": 3,
    "columns_new": 3,
    "columns_common": 3,
    "columns_old_only": 0,
    "columns_new_only": 0,
    "numeric_columns": 3,
    "numeric_cells_checked": 3009,
    "numeric_cells_changed": 15
  },
  "metrics": {
    "total_change": 2000000.0,          // L1 distance (sum of abs deltas above tolerance)
    "max_abs_delta": 1120000.0,         // largest abs(delta) observed (pre-zeroing)
    "top_k_coverage": 1.0               // coverage of top MAX_CONTRIBUTORS
  },
  "limits": {
    "max_contributors": 25
  },
  "contributors": [                     // empty unless REAL_CHANGE
    {
      "row_id": "u8:NVDA",
      "row_key": ["u8:NVDA"],           // present in key mode; composite values remain separate
      "column": "u8:market_value_usd",
      // old/new/delta/contribution appear ONLY with --explicit (default output is redacted)
      "old": 4250000.0,
      "new": 5370000.0,
      "delta": 1120000.0,
      "contribution": 1120000.0,
      "share": 0.56,                    // contribution / total_change
      "cumulative_share": 0.56
    }
    // ... more contributors, ranked by contribution desc
  ],
  "refusal": null                       // null unless REFUSAL
  // When REFUSAL:
  // "refusal": {
  //   "code": "E_KEY_DUP",
  //   "message": "duplicate key values",
  //   "detail": { "file": "old.csv", "key_samples": ["A123"], ... }
  // }
}
```

### Identifier Encoding (JSON)

Row IDs and column names in JSON use unambiguous encoding:
- `u8:<string>` — valid UTF-8 with no ASCII control bytes (e.g., `u8:NVDA`, `u8:market_value`)
- `hex:<hex-bytes>` — anything else (e.g., `hex:ff00ab`)

Copy the encoded identifier directly into `--key` to avoid ambiguity.

### Nullable Fields

On REFUSAL, `counts` and `metrics` fields may be `null` if they couldn't be computed (e.g., `rows_aligned` is `null` for `E_ROWCOUNT`; all `metrics` are `null` for `E_NEED_KEY`).

</details>

---

## Spec

The full specification is `docs/PLAN_RVL.md`. This README covers everything needed to use the tool; the spec adds implementation details, edge-case definitions, and testing requirements.

## Development

Agent operating instructions live in [`AGENTS.md`](./AGENTS.md). Harness-specific notes are intentionally short and point back to the root policy:

- [`CLAUDE.md`](./CLAUDE.md)
- [`GEMINI.md`](./GEMINI.md)
- [`CODEX.md`](./CODEX.md)

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

---

## Part of the CMD+RVL Open-Source Suite

- **Interactive offline demo & Claude Artifact prompt: [cmdrvl.com/tools/rvl/](https://cmdrvl.com/tools/rvl/)**
- **`shape`** ([demo](https://cmdrvl.com/tools/shape/) · [GitHub](https://github.com/cmdrvl/shape)) — check schema, key, granularity, and type comparability before diffing
- **`profile`** ([demo](https://cmdrvl.com/tools/profile/) · [GitHub](https://github.com/cmdrvl/profile)) — freeze header-row and column scopes into an immutable SHA-256 config
- **`canon`** ([demo](https://cmdrvl.com/tools/canon/) · [GitHub](https://github.com/cmdrvl/canon)) — resolve messy identifiers and entities against versioned local registries
- **`verify`** ([demo](https://cmdrvl.com/tools/verify/) · [GitHub](https://github.com/cmdrvl/verify)) — evaluate declared constraints and ground quotes against pinned sources
- **`pack`** ([demo](https://cmdrvl.com/tools/pack/) · [GitHub](https://github.com/cmdrvl/pack)) — seal locks, reports, and profiles into an offline-verifiable evidence pack

**Pairing with hosted data & MCPs:** `rvl` ranks numeric drivers across local files. When reconciling against warehouse tables or public CMBS filings, pair it with [**Data MCP**](https://cmdrvl.com/tools/data/) (keyed guarded read-only SQL), [**Reveal MCP**](https://cmdrvl.com/tools/reveal/) (keyed table-grain catalog), or free [**Receipts MCP**](https://cmdrvl.com/tools/receipts/) (CMBS ABS-EE/10-D claim checks).

Browse all 17 interactive CLI demos at **[cmdrvl.com/tools/](https://cmdrvl.com/tools/)**, embed browser verification with **[`@cmdrvl/web`](https://github.com/cmdrvl/web)**, or inspect the full open-source suite at **[github.com/cmdrvl](https://github.com/cmdrvl)**.

---

*`rvl` is part of the open-source toolchain from [CMD+RVL](https://cmdrvl.com) ([CLI demos](https://cmdrvl.com/tools/) · [MCP servers](https://cmdrvl.com/mcp-servers/) · [workshops & engagements](https://cmdrvl.com/packages/)). MIT-licensed. Contributions welcome from any practice or stack.*
