# rvl 0.11.0 (draft)

## What changes for users

- JSONL numeric values keep their source decimal semantics through comparison. In a
  focused case, the released binary called `985085759598861.85` versus
  `985085759598861.96` unchanged at tolerance `0.1` after f64 rounding; 0.11.0
  reports `REAL_CHANGE` and exit 1. The equivalent CSV case remains `REAL_CHANGE`,
  while its displayed exact change is `0.11` instead of the released `0.125`.
  High-precision values whose exact change is still within tolerance remain
  `NO_REAL_CHANGE`.
- `5` versus `1e400` is now answered as `REAL_CHANGE` with exact output instead of
  the released `E_NO_NUMERIC` refusal. The exact decimal is retained in JSON and
  human output.
- `E_NUMERIC_OVERFLOW` remains a typed exit-2 refusal for the bounded exact-decimal
  contract. The remaining quantities are an input token, one-cell `delta`, or the
  running `total_change`; the focused `1e1025` input still refuses with
  `E_NUMERIC_OVERFLOW`.
- Equal numeric key spellings remain equal (`1` and `1.0` produced
  `NO_REAL_CHANGE`). Distinct high-precision JSONL keys no longer collide: the
  released binary refused `9007199254740992.1` and `.2` as `E_KEY_DUP`, while
  0.11.0 kept both keys and produced `NO_REAL_CHANGE`.
- The `cmdrvl-tabular` pin now preserves JSONL number tokens with bounded exact
  decimals. Its verified rollout also changes the boundary contract: six inputs
  that were accepted are now typed refusals, two formerly refused inputs are
  accepted, three inputs refuse with a different reason, and six non-number cases
  have different refusal details. The exercised cross-format comparison matrix
  produced the same outcomes across CSV, TSV, Parquet and XLSX.
- The filesystem-free library API is available through `compare_bytes`, with the
  public `CompareOptions`, `CompareResult`, `KeyMode` and `Outcome` types. Native
  builds can decode the five supported formats; the `--no-default-features`
  library remains CSV/TSV-only so it can be checked for wasm32. The API does not
  read files, environment variables, clocks, witness ledgers, lockfiles, profiles
  or capsules.
- The API addition is additive for the default CLI feature set. Consumers using a
  custom `--no-default-features` build now get the fs-free API and must not rely
  on CLI-only modules (`cli`, `doctor`, or `run`); a refusal is represented by
  `Outcome::Refusal` in `CompareResult` rather than filesystem-side effects.

## Output and compatibility

- Exact numeric values can change explicit JSON/human digits. In the five-format
  matrix, 300 successful real-change cases were run: all 150 redacted cases were
  byte-identical to 0.10.0; the 150 explicit cases changed only the printed
  `max_abs_delta` value for the rate column, with exits and verdicts unchanged.
- For the exercised CSV capsule case, default redaction kept the capsule id and
  output hash unchanged. The explicit report changed the capsule id from
  `8ccd3aa0c6bccef80a9109442e8c851f5d2475e4dab35f307fd87db90141d6a1` to
  `fb14dcb7a20349ef14f2e1e56b1b055c8aea67d4589fa084ae5df43fb0ad3230`, and its
  output hash changed from `blake3:a8cbd174f390f13d413e9bd76e0fc6502601a5a012451b403459de6c6bbf59a6`
  to `blake3:162a6af778469c1dd1b2417a0c739bd8ea4bb2f6b8d18442f231138a43db125d`.
  Witness bytes differed in both modes; the default witness difference also
  includes the binary identity, while the explicit witness includes the changed
  output hash.
- The public operator manifest changes the `E_NUMERIC_OVERFLOW` refusal text to
  describe bounded exact-decimal input and operation limits. The refusal code and
  exit code remain unchanged.

## Validation run for this draft

- The released Intel macOS 0.10.0 archive was checked against `SHA256SUMS`; the
  archive digest was `e139b30409f494f5f86ff77f6f0121f5bb8d66bb6c038835b3ba5ea9c2afe44c`.
- Against a local build of the release candidate, 300 five-format real-change
  cases were compared in JSON and human modes with default and explicit output;
  300 five-format no-change cases additionally covered keyed redaction, and 32
  refusal cases covered keyed and explicit variants. All no-change/refusal exits
  and bytes matched; the real-change differences are listed above.
- Profile and lock runs over the CSV fixture, the witness query/count/last
  commands, doctor and robot documentation surfaces, `--describe`, `--schema`,
  capabilities and bare invocation were exercised. The bare invocation returned
  promptly with exit 2.

This is a draft prepared from a local commit. Cross-platform release artifacts,
CI, and the actual GitHub release/tap update are not claims of this document.
