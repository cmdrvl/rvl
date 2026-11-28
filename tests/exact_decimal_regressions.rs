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
    assert_eq!(output.status.code(), Some(2), "stderr: {:?}", output.stderr);
    let report = String::from_utf8(output.stdout).expect("JSON output");
    assert!(report.contains("\"code\":\"E_NUMERIC_OVERFLOW\""));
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
