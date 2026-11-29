use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_SCRATCH: AtomicU64 = AtomicU64::new(0);

fn run_pair(old: &str, new: &str, extra: &[&str]) -> std::process::Output {
    run_named_pair("old.csv", "new.csv", old, new, extra)
}

fn run_named_pair(
    old_name: &str,
    new_name: &str,
    old: &str,
    new: &str,
    extra: &[&str],
) -> std::process::Output {
    let nonce = NEXT_SCRATCH.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!("rvl_exact_decimal_{nonce}"));
    std::fs::create_dir_all(&root).expect("scratch directory");
    let old_path = root.join(old_name);
    let new_path = root.join(new_name);
    std::fs::write(&old_path, old).expect("old input");
    std::fs::write(&new_path, new).expect("new input");
    Command::new(env!("CARGO_BIN_EXE_rvl"))
        .arg(&old_path)
        .arg(&new_path)
        .args(extra)
        .output()
        .expect("rvl child")
}

fn run_in_root(
    root: &Path,
    old_name: &str,
    new_name: &str,
    old: &str,
    new: &str,
    extra: &[&str],
) -> std::process::Output {
    std::fs::create_dir_all(root).expect("scratch directory");
    std::fs::write(root.join(old_name), old).expect("old input");
    std::fs::write(root.join(new_name), new).expect("new input");
    Command::new(env!("CARGO_BIN_EXE_rvl"))
        .arg(root.join(old_name))
        .arg(root.join(new_name))
        .args(extra)
        .output()
        .expect("rvl child")
}

#[test]
fn distinct_high_precision_values_are_not_collapsed_by_f64() {
    let output = run_pair(
        "id,value\n1,9007199254740992.1\n",
        "id,value\n1,9007199254740992.2\n",
        &[
            "--json",
            "--no-witness",
            "--explicit",
            "--tolerance",
            "0.05",
        ],
    );
    assert_eq!(output.status.code(), Some(1), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("JSON output");
    assert!(report.contains("\"outcome\":\"REAL_CHANGE\""));
    assert!(report.contains("\"numeric_cells_changed\":1"));
}

#[test]
fn mathematically_equal_numeric_key_spellings_join() {
    let output = run_pair(
        "id,value\n1.0,4.0\n",
        "id,value\n1.00,4.0\n",
        &["--key", "id", "--json", "--no-witness", "--explicit"],
    );
    assert_eq!(output.status.code(), Some(0), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("JSON output");
    assert!(report.contains("\"outcome\":\"NO_REAL_CHANGE\""));
}

#[test]
fn bounded_extreme_exponents_are_compared_exactly() {
    let output = run_pair(
        "id,value\n1,1e1024\n",
        "id,value\n1,1e1023\n",
        &["--json", "--no-witness", "--explicit"],
    );
    assert_eq!(output.status.code(), Some(1), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("JSON output");
    assert!(report.contains("\"outcome\":\"REAL_CHANGE\""), "{report}");
}

#[test]
fn extreme_scale_difference_is_a_typed_refusal_not_a_f64_fallback() {
    let output = run_pair(
        "id,value\n1,1e1024\n",
        "id,value\n1,1e-1024\n",
        &["--json", "--no-witness", "--explicit"],
    );
    assert_eq!(output.status.code(), Some(2), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("JSON output");
    assert!(report.contains("\"code\":\"E_NUMERIC_OVERFLOW\""));
}

#[test]
fn json_strings_do_not_become_numeric_keys() {
    let output = run_named_pair(
        "old.jsonl",
        "new.jsonl",
        "{\"id\":\"1\",\"value\":4}\n",
        "{\"id\":1,\"value\":4}\n",
        &["--key", "id", "--json", "--no-witness", "--explicit"],
    );
    assert_eq!(output.status.code(), Some(2), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("JSON output");
    assert!(report.contains("\"code\":\"E_KEY_MISMATCH\""));
}

#[test]
fn original_decimal_tolerance_token_controls_verdict() {
    let output = run_pair(
        "id,value\n1,0\n",
        "id,value\n1,1.1000000000000000001\n",
        &["--json", "--no-witness", "--explicit", "--tolerance", "1.1"],
    );
    assert_eq!(output.status.code(), Some(1), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("JSON output");
    assert!(report.contains("\"outcome\":\"REAL_CHANGE\""));
}

#[test]
fn json_numeric_spellings_use_exact_semantics_for_keys() {
    let output = run_named_pair(
        "old.jsonl",
        "new.jsonl",
        "{\"id\":1e0,\"value\":4}\n",
        "{\"id\":1.00,\"value\":4}\n",
        &["--key", "id", "--json", "--no-witness", "--explicit"],
    );
    assert_eq!(output.status.code(), Some(0), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("JSON output");
    assert!(report.contains("\"outcome\":\"NO_REAL_CHANGE\""));
}

#[test]
fn explicit_json_preserves_exact_decimal_values_and_metrics() {
    let output = run_pair(
        "id,value\n1,9007199254740992.1\n",
        "id,value\n1,9007199254740992.2\n",
        &[
            "--json",
            "--no-witness",
            "--explicit",
            "--tolerance",
            "0.05",
        ],
    );
    assert_eq!(output.status.code(), Some(1), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("JSON output");
    assert!(report.contains("\"old\":9007199254740992.1"), "{report}");
    assert!(report.contains("\"new\":9007199254740992.2"), "{report}");
    assert!(report.contains("\"delta\":0.1"), "{report}");
    assert!(report.contains("\"contribution\":0.1"), "{report}");
    assert!(report.contains("\"total_change\":0.1"), "{report}");
    assert!(report.contains("\"max_abs_delta\":0.1"), "{report}");
    assert!(!report.contains("9007199254740992.0"), "{report}");
}

#[test]
fn human_explicit_preserves_exact_decimal_values() {
    let output = run_pair(
        "id,value\n1,985085759598861.85\n",
        "id,value\n1,985085759598861.95\n",
        &["--no-witness", "--explicit", "--tolerance", "0.05"],
    );
    assert_eq!(output.status.code(), Some(1), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("human output");
    assert!(report.contains("985085759598861.85"), "{report}");
    assert!(report.contains("985,085,759,598,861.95"), "{report}");
    assert!(!report.contains("(985085759598861.9 -> 862"), "{report}");
}

#[test]
fn human_exact_values_match_released_format_when_digits_are_exact() {
    let output = run_pair(
        "id,k4.a\n1,-896.5\n",
        "id,k4.a\n1,-4982.5\n",
        &["--no-witness", "--explicit"],
    );
    assert_eq!(output.status.code(), Some(1), "stderr: {:?}", output.stderr);
    let actual = String::from_utf8(output.stdout).expect("human output");
    let expected =
        include_str!("fixtures/regression/released_exact_human.txt").trim_end_matches('\n');
    assert_eq!(
        actual, expected,
        "human output drifted from released formatting"
    );
}

#[test]
fn tolerance_text_is_exact_in_json_and_human_output() {
    let json = run_pair(
        "id,value\n1,1\n",
        "id,value\n1,1.05\n",
        &[
            "--json",
            "--no-witness",
            "--tolerance",
            "0.0500000000000000001",
        ],
    );
    assert_eq!(json.status.code(), Some(0), "stderr: {:?}", json.stderr);
    let json = String::from_utf8(json.stdout).expect("JSON output");
    assert!(
        json.contains("\"tolerance\":0.0500000000000000001"),
        "{json}"
    );

    let human = run_pair(
        "id,value\n1,1\n",
        "id,value\n1,1.05\n",
        &["--no-witness", "--tolerance", "0.0500000000000000001"],
    );
    assert_eq!(human.status.code(), Some(0), "stderr: {:?}", human.stderr);
    let human = String::from_utf8(human.stdout).expect("human output");
    assert!(human.contains("tolerance=0.0500000000000000001"), "{human}");
}

#[test]
fn representable_large_decimal_is_answered_not_refused_for_f64_output() {
    let output = run_pair(
        "id,value\n1,5\n",
        "id,value\n1,1e400\n",
        &["--json", "--no-witness", "--explicit"],
    );
    assert_eq!(output.status.code(), Some(1), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("JSON output");
    assert!(report.contains("\"outcome\":\"REAL_CHANGE\""), "{report}");
    assert!(report.contains("\"new\":1e+400"), "{report}");
    let expected_delta = format!("9.{}5e+399", "9".repeat(398));
    assert!(
        report.contains(&format!("\"total_change\":{expected_delta}")),
        "{report}"
    );
    assert!(!report.contains("E_NUMERIC_OVERFLOW"), "{report}");
}

#[test]
fn human_output_answers_a_decimal_beyond_f64_without_rounding() {
    let output = run_pair(
        "id,value\n1,5\n",
        "id,value\n1,1e400\n",
        &["--no-witness", "--explicit"],
    );
    assert_eq!(output.status.code(), Some(1), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("human output");
    assert!(report.contains("1e+400"), "{report}");
    assert!(report.contains("e+399"), "{report}");
    assert!(!report.contains("E_NUMERIC_OVERFLOW"), "{report}");
}

#[test]
fn explicit_capsule_preserves_exact_decimal_report_values() {
    let nonce = NEXT_SCRATCH.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!("rvl_exact_capsule_{nonce}"));
    let capsules = root.join("capsules");
    let output = run_in_root(
        &root,
        "old.csv",
        "new.csv",
        "id,value\n1,9007199254740992.1\n",
        "id,value\n1,9007199254740992.2\n",
        &[
            "--json",
            "--no-witness",
            "--explicit",
            "--tolerance",
            "0.05",
            "--capsule-dir",
            capsules.to_str().expect("capsule path"),
        ],
    );
    assert_eq!(output.status.code(), Some(1), "stderr: {:?}", output.stderr);
    let capsule = std::fs::read_dir(&capsules)
        .expect("capsule directory")
        .next()
        .expect("one capsule")
        .expect("capsule entry")
        .path();
    let manifest = std::fs::read_to_string(capsule.join("manifest.json")).expect("manifest");
    let capsule_output = std::fs::read_to_string(capsule.join("output.txt")).expect("output");
    assert!(manifest.contains("\"threshold\": 0.95"), "{manifest}");
    assert!(manifest.contains("\"tolerance\": 0.05"), "{manifest}");
    assert!(manifest.contains("\"delta\": 0.1"), "{manifest}");
    assert!(manifest.contains("\"contribution\": 0.1"), "{manifest}");
    assert!(!manifest.contains("9007199254740992.0"), "{manifest}");
    assert!(
        capsule_output.contains("9007199254740992.1"),
        "{capsule_output}"
    );
    assert!(
        capsule_output.contains("9007199254740992.2"),
        "{capsule_output}"
    );
}

#[test]
fn witness_ledger_preserves_exact_tolerance_token() {
    let nonce = NEXT_SCRATCH.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!("rvl_exact_witness_{nonce}"));
    let ledger = root.join("witness.jsonl");
    std::fs::create_dir_all(&root).expect("scratch directory");
    std::fs::write(root.join("old.csv"), "id,value\n1,1\n").expect("old input");
    std::fs::write(root.join("new.csv"), "id,value\n1,1.1\n").expect("new input");
    let output = Command::new(env!("CARGO_BIN_EXE_rvl"))
        .arg(root.join("old.csv"))
        .arg(root.join("new.csv"))
        .args([
            "--json",
            "--explicit",
            "--tolerance",
            "0.0500000000000000001",
        ])
        .env("EPISTEMIC_WITNESS", &ledger)
        .output()
        .expect("rvl witness child");
    assert_eq!(output.status.code(), Some(1), "stderr: {:?}", output.stderr);
    let ledger_json = std::fs::read_to_string(&ledger).expect("witness ledger");
    assert!(
        ledger_json.contains("\"tolerance\":0.0500000000000000001"),
        "{ledger_json}"
    );
}
