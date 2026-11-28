//! The truncated-profile guard of the CI job `test-all-features` (faberline/lumen#549).
//!
//! `scripts/ci/profraw_prune.py` removes `.profraw` files whose header is not
//! valid, the files that a killed test child left truncated. These tests pin
//! its output and exit codes, and the order of the coverage steps in
//! `.github/workflows/ci.yml`.

use serde_yaml::Value as Yaml;
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

/// The 8 bytes of `INSTR_PROF_RAW_MAGIC_64`, little endian.
const MAGIC: &[u8] = b"\x81rforpl\xff";

fn root() -> PathBuf {
    PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
}

/// A profile file that the header check accepts.
fn valid_profile() -> Vec<u8> {
    let mut bytes = MAGIC.to_vec();
    bytes.extend(std::iter::repeat_n(0u8, 120));
    bytes
}

struct Run {
    code: i32,
    stdout: String,
    stderr: String,
}

/// Runs `scripts/ci/profraw_prune.py --dir <dir>`.
fn prune(dir: &Path) -> Run {
    let output = Command::new("python3")
        .arg(root().join("scripts/ci/profraw_prune.py"))
        .arg("--dir")
        .arg(dir)
        .output()
        .expect("python3 runs");
    Run {
        code: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

fn write(dir: &Path, name: &str, bytes: &[u8]) {
    fs::write(dir.join(name), bytes).expect("fixture is written");
}

#[test]
fn prune_keeps_a_valid_file_and_removes_an_empty_one() {
    let dir = tempfile::tempdir().expect("temp dir");
    write(dir.path(), "a-1-2_0.profraw", &valid_profile());
    write(dir.path(), "b-3-4_0.profraw", b"");

    let run = prune(dir.path());

    assert_eq!(run.code, 0, "stderr: {}", run.stderr);
    assert!(dir.path().join("a-1-2_0.profraw").exists());
    assert!(!dir.path().join("b-3-4_0.profraw").exists());
    assert!(
        run.stdout.contains("1 valid, 1 removed"),
        "stdout: {}",
        run.stdout
    );
    assert!(
        run.stdout
            .contains("::warning::profraw_prune: removed b-3-4_0.profraw (empty)"),
        "stdout: {}",
        run.stdout
    );
}

#[test]
fn prune_removes_a_file_shorter_than_the_header() {
    let dir = tempfile::tempdir().expect("temp dir");
    write(dir.path(), "a-1-2_0.profraw", &valid_profile());
    let mut short = MAGIC.to_vec();
    short.extend([0u8, 0u8]);
    assert_eq!(short.len(), 10);
    write(dir.path(), "c-5-6_0.profraw", &short);

    let run = prune(dir.path());

    assert_eq!(run.code, 0, "stderr: {}", run.stderr);
    assert!(!dir.path().join("c-5-6_0.profraw").exists());
    assert!(
        run.stdout.contains("(shorter than the header (10 bytes))"),
        "stdout: {}",
        run.stdout
    );
}

#[test]
fn prune_removes_a_file_with_the_wrong_magic() {
    let dir = tempfile::tempdir().expect("temp dir");
    write(dir.path(), "a-1-2_0.profraw", &valid_profile());
    write(dir.path(), "d-7-8_0.profraw", &[b'x'; 200]);

    let run = prune(dir.path());

    assert_eq!(run.code, 0, "stderr: {}", run.stderr);
    assert!(!dir.path().join("d-7-8_0.profraw").exists());
    assert!(
        run.stdout.contains("(wrong magic)"),
        "stdout: {}",
        run.stdout
    );
}

/// Negative test: with no valid profile left the step must fail, so a run
/// with no coverage data cannot pass.
#[test]
fn prune_fails_when_no_valid_file_is_left() {
    let dir = tempfile::tempdir().expect("temp dir");
    write(dir.path(), "b-3-4_0.profraw", b"");

    let run = prune(dir.path());

    assert_eq!(run.code, 1, "stdout: {}", run.stdout);
    assert!(
        run.stderr.contains("no valid profile file"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn prune_ignores_files_that_are_not_profraw() {
    let dir = tempfile::tempdir().expect("temp dir");
    write(dir.path(), "a-1-2_0.profraw", &valid_profile());
    write(dir.path(), "notes.txt", b"");

    let run = prune(dir.path());

    assert_eq!(run.code, 0, "stderr: {}", run.stderr);
    assert!(dir.path().join("notes.txt").exists());
}

#[test]
fn prune_fails_for_a_missing_directory() {
    let dir = tempfile::tempdir().expect("temp dir");
    let missing = dir.path().join("not-there");

    let run = prune(&missing);

    assert_eq!(run.code, 1);
    assert!(
        run.stderr.contains("no such directory"),
        "stderr: {}",
        run.stderr
    );
}

/// The run strings of the job `test-all-features`, in step order.
fn job_runs(source: &str) -> Vec<String> {
    let workflow: Yaml = serde_yaml::from_str(source).expect("ci.yml parses");
    workflow["jobs"]["test-all-features"]["steps"]
        .as_sequence()
        .expect("the job has steps")
        .iter()
        .filter_map(|step| step["run"].as_str().map(str::to_owned))
        .collect()
}

#[test]
fn ci_runs_the_tests_then_prunes_then_reports() {
    let source = fs::read_to_string(root().join(".github/workflows/ci.yml")).expect("ci.yml");
    let runs = job_runs(&source);

    let find = |needle: &str| {
        runs.iter()
            .position(|run| run.contains(needle))
            .unwrap_or_else(|| panic!("no step runs `{needle}`"))
    };
    let tests = find("cargo llvm-cov --workspace --all-features --locked --no-report");
    let prune = find("python3 scripts/ci/profraw_prune.py --dir target/llvm-cov-target");
    let report =
        find("cargo llvm-cov report --json --summary-only --output-path target/coverage.json");
    assert!(tests < prune, "the prune step runs before the tests");
    assert!(prune < report, "the report runs before the prune step");

    // The old single step (tests and report in one run) must be gone.
    assert!(
        !runs.iter().any(|run| run.contains("--workspace")
            && run.contains("--summary-only --output-path target/coverage.json")),
        "the job still runs the tests and the report in one step"
    );
}
