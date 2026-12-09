use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use rvl::cli::args::Args;
use rvl::orchestrator;
use rvl::witness::record::WitnessRecord;

fn temp_dir() -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id: u64 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("rvl_test_profile_integration_{id}_{seq}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn write_file(dir: &Path, name: &str, content: &str) -> PathBuf {
    let path = dir.join(name);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(&path, content).unwrap();
    path
}

fn write_column_registry(dir: &Path) {
    write_file(
        dir,
        "registries/annex_columns_v0/registry.json",
        r#"{"id":"annex-columns-v0","version":"1.0.0"}"#,
    );
    write_file(
        dir,
        "registries/annex_columns_v0/aliases.json",
        r#"[
  {"input":"Loan Number","canonical_id":"loan_id_number","canonical_type":"column_name","rule_id":"alias"},
  {"input":"Loan ID Number","canonical_id":"loan_id_number","canonical_type":"column_name","rule_id":"alias"},
  {"input":"Current Balance","canonical_id":"current_balance","canonical_type":"column_name","rule_id":"alias"},
  {"input":"Note Rate","canonical_id":"note_rate","canonical_type":"column_name","rule_id":"alias"},
  {"input":"Property Type","canonical_id":"property_type","canonical_type":"column_name","rule_id":"alias"}
]"#,
    );
}

fn run(args: &Args) -> orchestrator::PipelineResult {
    orchestrator::run(args).expect("orchestrator run should succeed")
}

fn run_json(args: &Args) -> serde_json::Value {
    let result = run(args);
    serde_json::from_str(&result.output).expect("json output should parse")
}

fn make_args(old: &Path, new: &Path) -> Args {
    Args {
        old: Some(old.to_path_buf()),
        new: Some(new.to_path_buf()),
        sheet: None,
        old_sheet: None,
        new_sheet: None,
        key: None,
        key_mode: Default::default(),
        missing_policy: Default::default(),
        threshold: 0.95,
        tolerance: 1e-9,
        delimiter: None,
        exhaustive: false,
        audit_fields: false,
        non_numeric: false,
        max_audit_changes: 10_000,
        profile: None,
        profile_id: None,
        capsule_out: None,
        exit_zero_on_change: false,
        lock: Vec::new(),
        json: true,
        no_witness: true,
        describe: false,
        explicit: false,
        schema: false,
        version: false,
        robot_triage: false,
        command: None,
    }
}

fn cleanup(dir: &Path) {
    std::fs::remove_dir_all(dir).ok();
}

#[test]
fn profile_key_derivation_and_column_scoping_apply() {
    let dir = temp_dir();
    let old = write_file(
        &dir,
        "old.csv",
        "loan_id,balance,rate,ltv,dscr,state\nA,100,5.0,80,1.2,CA\nB,200,6.0,75,1.1,NY\n",
    );
    let new = write_file(
        &dir,
        "new.csv",
        "loan_id,balance,rate,ltv,dscr,state\nA,110,5.0,80,1.2,CA\nB,200,6.1,75,1.1,NY\n",
    );
    let profile = write_file(
        &dir,
        "profile.yaml",
        "include_columns: [loan_id, balance, rate, ltv, dscr]\nkey: [loan_id]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile);
    let json = run_json(&args);

    assert_eq!(json["outcome"], "REAL_CHANGE");
    assert_eq!(json["alignment"]["mode"], "key");
    assert_eq!(json["alignment"]["key_column"], "u8:loan_id");
    assert_eq!(json["counts"]["columns_old"], 4);
    assert_eq!(json["counts"]["columns_new"], 4);
    assert_eq!(json["counts"]["columns_common"], 4);
    assert_eq!(json["counts"]["numeric_columns"], 4);
    assert!(json["profile_id"].is_null());
    assert!(json["profile_sha256"].is_null());

    cleanup(&dir);
}

#[test]
fn profile_composite_key_aligns_reordered_rows_and_excludes_every_key_column() {
    let dir = temp_dir();
    let old = write_file(
        &dir,
        "old.csv",
        "unit_id,building,amount\nA,East,100\nA,West,200\n",
    );
    let new = write_file(
        &dir,
        "new.csv",
        "unit_id,building,amount\nA,West,250\nA,East,100\n",
    );
    let profile = write_file(
        &dir,
        "profile.yaml",
        "include_columns: [unit_id, building, amount]\nkey: [unit_id, building]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile);
    // bd-u7n: raw contributor row_id, row_key and column need --explicit.
    args.explicit = true;
    let json = run_json(&args);

    assert_eq!(json["outcome"], "REAL_CHANGE");
    assert_eq!(json["alignment"]["key_column"], "u8:unit_id + u8:building");
    assert_eq!(
        json["alignment"]["key_columns"],
        serde_json::json!(["u8:unit_id", "u8:building"])
    );
    assert_eq!(json["counts"]["columns_common"], 1);
    assert_eq!(json["counts"]["numeric_columns"], 1);
    assert_eq!(json["contributors"][0]["row_id"], "u8:A + u8:West");
    assert_eq!(
        json["contributors"][0]["row_key"],
        serde_json::json!(["u8:A", "u8:West"])
    );
    assert_eq!(json["contributors"][0]["column"], "u8:amount");

    let schema_output = Command::new(env!("CARGO_BIN_EXE_rvl"))
        .arg("--schema")
        .output()
        .expect("schema command should run");
    assert!(schema_output.status.success());
    let schema: serde_json::Value =
        serde_json::from_slice(&schema_output.stdout).expect("schema should be JSON");
    let validator = jsonschema::validator_for(&schema).expect("schema should compile");
    let errors: Vec<String> = validator
        .iter_errors(&json)
        .map(|error| error.to_string())
        .collect();
    assert!(
        errors.is_empty(),
        "composite-key output must validate against --schema: {errors:?}"
    );

    cleanup(&dir);
}

#[test]
fn profile_composite_key_refusals_identify_components_and_tuple_values() {
    let dir = temp_dir();
    let old = write_file(
        &dir,
        "old.csv",
        "unit_id,building,amount\nA,East,100\nA,East,200\n",
    );
    let new = write_file(
        &dir,
        "new.csv",
        "unit_id,building,amount\nA,East,100\nA,West,200\n",
    );
    let profile = write_file(
        &dir,
        "profile.yaml",
        "include_columns: [unit_id, building, amount]\nkey: [unit_id, building]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile.clone());
    args.explicit = true; // asserts the exact failing key values; default output is redacted (bd-ez4)
    let duplicate = run_json(&args);
    assert_eq!(duplicate["refusal"]["code"], "E_KEY_DUP");
    assert_eq!(duplicate["refusal"]["detail"]["key"], "u8:A + u8:East");
    assert_eq!(
        duplicate["refusal"]["detail"]["key_values"],
        serde_json::json!(["u8:A", "u8:East"])
    );

    let empty_old = write_file(&dir, "empty_old.csv", "unit_id,building,amount\nA,,100\n");
    let empty_new = write_file(
        &dir,
        "empty_new.csv",
        "unit_id,building,amount\nA,East,100\n",
    );
    args.old = Some(empty_old);
    args.new = Some(empty_new);
    let empty = run_json(&args);
    assert_eq!(empty["refusal"]["code"], "E_KEY_EMPTY");
    assert_eq!(empty["refusal"]["detail"]["column"], "u8:building");

    let mismatch_old = write_file(
        &dir,
        "mismatch_old.csv",
        "unit_id,building,amount\nA,East,100\n",
    );
    let mismatch_new = write_file(
        &dir,
        "mismatch_new.csv",
        "unit_id,building,amount\nA,West,100\n",
    );
    args.old = Some(mismatch_old);
    args.new = Some(mismatch_new);
    let mismatch = run_json(&args);
    assert_eq!(mismatch["refusal"]["code"], "E_KEY_MISMATCH");
    assert_eq!(
        mismatch["refusal"]["detail"]["missing_key_samples"],
        serde_json::json!([["u8:A", "u8:East"]])
    );
    assert_eq!(
        mismatch["refusal"]["detail"]["extra_key_samples"],
        serde_json::json!([["u8:A", "u8:West"]])
    );

    let missingness_old = write_file(
        &dir,
        "missingness_old.csv",
        "unit_id,building,amount\nA,East,100\n",
    );
    let missingness_new = write_file(
        &dir,
        "missingness_new.csv",
        "unit_id,building,amount\nA,East,\n",
    );
    args.old = Some(missingness_old);
    args.new = Some(missingness_new);
    let missingness = run_json(&args);
    assert_eq!(missingness["refusal"]["code"], "E_MISSINGNESS");
    assert_eq!(
        missingness["refusal"]["detail"]["key_values"],
        serde_json::json!(["u8:A", "u8:East"])
    );

    cleanup(&dir);
}

#[test]
fn profile_column_registry_canonicalizes_headers_before_key_scope_and_output() {
    let dir = temp_dir();
    write_column_registry(&dir);
    let old = write_file(
        &dir,
        "old.csv",
        "Loan Number,Current Balance,Note Rate,Unscoped Text\nA,100,5.0,Retail\nB,200,6.0,Office\n",
    );
    let new = write_file(
        &dir,
        "new.csv",
        "Loan ID Number,Current Balance,Note Rate,Unscoped Text\nA,125,5.0,Retail\nB,200,6.5,Office\n",
    );
    let profile = write_file(
        &dir,
        "profile.yaml",
        "column_registry: registries/annex_columns_v0\ninclude_columns: [loan_id_number, current_balance, note_rate]\nkey: [loan_id_number]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile);
    args.explicit = true; // bd-u7n: raw contributor column names need --explicit
    let result = run(&args);
    let json: serde_json::Value = serde_json::from_str(&result.output).unwrap();

    assert_eq!(json["outcome"], "REAL_CHANGE");
    assert_eq!(json["alignment"]["mode"], "key");
    assert_eq!(json["alignment"]["key_column"], "u8:loan_id_number");
    assert_eq!(json["counts"]["columns_old"], 2);
    assert_eq!(json["counts"]["columns_new"], 2);
    assert_eq!(json["counts"]["columns_common"], 2);
    assert_eq!(json["counts"]["numeric_columns"], 2);
    assert_eq!(json["contributors"][0]["column"], "u8:current_balance");

    let witness = WitnessRecord::from_run(
        &args,
        &result,
        b"Loan Number,Current Balance,Note Rate,Unscoped Text\nA,100,5.0,Retail\nB,200,6.0,Office\n",
        b"Loan ID Number,Current Balance,Note Rate,Unscoped Text\nA,125,5.0,Retail\nB,200,6.5,Office\n",
        "old.csv",
        "new.csv",
    );
    assert_eq!(witness.params["column_registry_active"], true);
    assert_eq!(
        witness.params["column_registry"],
        "registries/annex_columns_v0"
    );
    assert!(
        witness.params["column_registry_hash"]
            .as_str()
            .unwrap_or("")
            .starts_with("blake3:")
    );

    cleanup(&dir);
}

#[test]
fn profile_with_columns_not_in_dataset_is_ignored() {
    let dir = temp_dir();
    let old = write_file(&dir, "old.csv", "loan_id,balance\nA,100\nB,200\n");
    let new = write_file(&dir, "new.csv", "loan_id,balance\nA,101\nB,200\n");
    let profile = write_file(
        &dir,
        "profile.yaml",
        "include_columns: [loan_id, balance, missing_one, missing_two]\nkey: [loan_id]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile);
    let json = run_json(&args);
    assert_eq!(json["outcome"], "REAL_CHANGE");
    assert_eq!(json["counts"]["columns_common"], 1);
    assert_eq!(json["counts"]["numeric_columns"], 1);

    cleanup(&dir);
}

#[test]
fn profile_column_registry_duplicate_canonical_headers_refuse_as_headers() {
    let dir = temp_dir();
    write_column_registry(&dir);
    let old = write_file(
        &dir,
        "old.csv",
        "Loan Number,Loan ID Number,Current Balance\nA,A,100\n",
    );
    let new = write_file(&dir, "new.csv", "Loan Number,Current Balance\nA,100\n");
    let profile = write_file(
        &dir,
        "profile.yaml",
        "column_registry: registries/annex_columns_v0\ninclude_columns: [loan_id_number, current_balance]\nkey: [loan_id_number]\n",
    );

    let mut args = make_args(&old, &new);
    args.explicit = true; // asserts the exact duplicate header name; default output is redacted (bd-ez4)
    args.profile = Some(profile);
    let json = run_json(&args);

    assert_eq!(json["outcome"], "REFUSAL");
    assert_eq!(json["refusal"]["code"], "E_HEADERS");
    assert_eq!(json["refusal"]["detail"]["file"], "old");
    assert_eq!(json["refusal"]["detail"]["name"], "u8:loan_id_number");

    cleanup(&dir);
}

#[test]
fn missing_profile_column_registry_refuses_with_profile_registry() {
    let dir = temp_dir();
    let old = write_file(&dir, "old.csv", "Loan Number,Current Balance\nA,100\n");
    let new = write_file(&dir, "new.csv", "Loan Number,Current Balance\nA,100\n");
    let profile = write_file(
        &dir,
        "profile.yaml",
        "column_registry: registries/missing\ninclude_columns: [loan_id_number, current_balance]\nkey: [loan_id_number]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile.clone());
    let json = run_json(&args);

    assert_eq!(json["outcome"], "REFUSAL");
    assert_eq!(json["refusal"]["code"], "E_PROFILE_REGISTRY");
    assert_eq!(
        json["refusal"]["detail"]["profile"],
        profile.to_string_lossy().to_string()
    );
    assert_eq!(
        json["refusal"]["detail"]["column_registry"],
        "registries/missing"
    );
    assert!(json["refusal"]["detail"]["file"].is_null());

    cleanup(&dir);
}

#[test]
fn malformed_profile_column_registry_mapping_refuses_with_file_detail() {
    let dir = temp_dir();
    write_file(
        &dir,
        "registries/bad/registry.json",
        r#"{"id":"bad","version":"1.0.0"}"#,
    );
    write_file(&dir, "registries/bad/aliases.json", r#"{"not":"an array"}"#);
    let old = write_file(&dir, "old.csv", "Loan Number,Current Balance\nA,100\n");
    let new = write_file(&dir, "new.csv", "Loan Number,Current Balance\nA,100\n");
    let profile = write_file(
        &dir,
        "profile.yaml",
        "column_registry: registries/bad\ninclude_columns: [loan_id_number, current_balance]\nkey: [loan_id_number]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile);
    let json = run_json(&args);

    assert_eq!(json["outcome"], "REFUSAL");
    assert_eq!(json["refusal"]["code"], "E_PROFILE_REGISTRY");
    assert_eq!(json["refusal"]["detail"]["file"], "aliases.json");

    cleanup(&dir);
}

#[test]
fn non_column_registry_entries_are_ignored_for_header_resolution() {
    let dir = temp_dir();
    write_file(
        &dir,
        "registries/mixed/registry.json",
        r#"{"id":"mixed","version":"1.0.0"}"#,
    );
    write_file(
        &dir,
        "registries/mixed/aliases.json",
        r#"[
  {"input":"Loan Number","canonical_id":"loan_id_number","canonical_type":"column_name","rule_id":"alias"},
  {"input":"Current Balance","canonical_id":"current_balance","canonical_type":"value","rule_id":"not_column"}
]"#,
    );
    let old = write_file(&dir, "old.csv", "Loan Number,Current Balance\nA,100\n");
    let new = write_file(&dir, "new.csv", "Loan Number,Current Balance\nA,110\n");
    let profile = write_file(
        &dir,
        "profile.yaml",
        "column_registry: registries/mixed\ninclude_columns: [loan_id_number, current_balance]\nkey: [loan_id_number]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile);
    let json = run_json(&args);

    assert_eq!(json["outcome"], "REFUSAL");
    assert_eq!(json["refusal"]["code"], "E_NO_NUMERIC");

    cleanup(&dir);
}

#[test]
fn key_conflict_refuses_when_key_flag_and_profile_key_are_both_set() {
    let dir = temp_dir();
    let old = write_file(&dir, "old.csv", "loan_id,balance\nA,100\n");
    let new = write_file(&dir, "new.csv", "loan_id,balance\nA,100\n");
    let profile = write_file(
        &dir,
        "profile.yaml",
        "include_columns: [loan_id, balance]\nkey: [loan_id]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile);
    args.key = Some("loan_id".to_string());
    let json = run_json(&args);

    assert_eq!(json["outcome"], "REFUSAL");
    assert_eq!(json["refusal"]["code"], "E_KEY_CONFLICT");
    assert_eq!(json["refusal"]["detail"]["key_flag"], "loan_id");
    assert_eq!(json["refusal"]["detail"]["profile_key"][0], "loan_id");

    cleanup(&dir);
}

#[test]
fn ambiguous_profile_selectors_refuse_as_domain_error() {
    let dir = temp_dir();
    let old = write_file(&dir, "old.csv", "id,value\nA,1\n");
    let new = write_file(&dir, "new.csv", "id,value\nA,1\n");
    let profile = write_file(
        &dir,
        "profile.yaml",
        "include_columns: [id, value]\nkey: [id]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile.clone());
    args.profile_id = Some("csv.demo.v0".to_string());
    let json = run_json(&args);

    assert_eq!(json["outcome"], "REFUSAL");
    assert_eq!(json["refusal"]["code"], "E_AMBIGUOUS_PROFILE");
    assert_eq!(
        json["refusal"]["detail"]["profile_path"],
        profile.to_string_lossy().to_string()
    );
    assert_eq!(json["refusal"]["detail"]["profile_id"], "csv.demo.v0");

    cleanup(&dir);
}

#[test]
fn profile_id_not_found_refuses_with_profile_not_found() {
    let dir = temp_dir();
    let old = write_file(&dir, "old.csv", "id,value\nA,1\n");
    let new = write_file(&dir, "new.csv", "id,value\nA,1\n");
    let home = dir.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let wanted = format!(
        "csv.never.exists.{}.v0",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let output = Command::new(env!("CARGO_BIN_EXE_rvl"))
        .arg(old)
        .arg(new)
        .arg("--json")
        .arg("--no-witness")
        .arg("--profile-id")
        .arg(&wanted)
        .env("HOME", &home)
        .output()
        .expect("rvl should run");
    let json: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("json output should parse");

    assert_eq!(json["outcome"], "REFUSAL");
    assert_eq!(json["refusal"]["code"], "E_PROFILE_NOT_FOUND");
    assert_eq!(json["refusal"]["detail"]["profile_id"], wanted);

    cleanup(&dir);
}

#[test]
fn frozen_profile_populates_json_and_witness_metadata() {
    let dir = temp_dir();
    let old = write_file(&dir, "old.csv", "loan_id,balance\nA,100\n");
    let new = write_file(&dir, "new.csv", "loan_id,balance\nA,110\n");
    let profile = write_file(
        &dir,
        "frozen.yaml",
        "profile_id: csv.loan_tape.core.v0\nprofile_sha256: sha256:c9d594a1\ninclude_columns: [loan_id, balance]\nkey: [loan_id]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile);
    let result = run(&args);
    let json: serde_json::Value = serde_json::from_str(&result.output).unwrap();

    assert_eq!(json["profile_id"], "csv.loan_tape.core.v0");
    assert_eq!(json["profile_sha256"], "sha256:c9d594a1");

    let mut witness = WitnessRecord::from_run(
        &args,
        &result,
        b"loan_id,balance\nA,100\n",
        b"loan_id,balance\nA,110\n",
        "old.csv",
        "new.csv",
    );
    witness.compute_id();
    assert_eq!(witness.params["profile_id"], "csv.loan_tape.core.v0");
    assert_eq!(witness.params["profile_sha256"], "sha256:c9d594a1");

    cleanup(&dir);
}

#[test]
fn profile_id_can_resolve_from_existing_path_selector() {
    let dir = temp_dir();
    let old = write_file(&dir, "old.csv", "loan_id,balance\nA,100\n");
    let new = write_file(&dir, "new.csv", "loan_id,balance\nA,110\n");
    let profile = write_file(
        &dir,
        "frozen.yaml",
        "profile_id: csv.loan_tape.core.v0\nprofile_sha256: sha256:abcd\ninclude_columns: [loan_id, balance]\nkey: [loan_id]\n",
    );

    let mut args = make_args(&old, &new);
    args.profile_id = Some(profile.to_string_lossy().to_string());
    let json = run_json(&args);

    assert_eq!(json["outcome"], "REAL_CHANGE");
    assert_eq!(json["alignment"]["mode"], "key");
    assert_eq!(json["profile_id"], "csv.loan_tape.core.v0");
    assert_eq!(json["profile_sha256"], "sha256:abcd");

    cleanup(&dir);
}

#[test]
fn draft_profile_renders_human_profile_line() {
    let dir = temp_dir();
    let old = write_file(&dir, "old.csv", "id,value\nA,1\n");
    let new = write_file(&dir, "new.csv", "id,value\nA,1\n");
    let profile = write_file(
        &dir,
        "draft.yaml",
        "include_columns: [id, value]\nkey: []\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile);
    args.json = false;
    let result = run(&args);

    assert!(result.output.contains("Profile: (draft, no ID)"));

    cleanup(&dir);
}

#[test]
fn profile_with_empty_key_allows_key_flag() {
    let dir = temp_dir();
    let old = write_file(&dir, "old.csv", "loan_id,balance\nA,100\nB,200\n");
    let new = write_file(&dir, "new.csv", "loan_id,balance\nA,100\nB,220\n");
    let profile = write_file(
        &dir,
        "profile.yaml",
        "include_columns: [loan_id, balance]\nkey: []\n",
    );

    let mut args = make_args(&old, &new);
    args.profile = Some(profile);
    args.key = Some("loan_id".to_string());
    let json = run_json(&args);

    assert_eq!(json["outcome"], "REAL_CHANGE");
    assert_eq!(json["alignment"]["mode"], "key");

    cleanup(&dir);
}
