//! The truncated-profile guard of the CI job `test-all-features` (faberline/lumen#549).
//!
//! `scripts/ci/profraw_prune.py` removes `.profraw` files that a killed test
//! child left truncated. With `--profdata`, `llvm-profdata` judges each file
//! that passes the fast checks. These tests pin its output and exit codes, and
//! the order of the coverage steps in `.github/workflows/ci.yml`.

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

/// Runs `scripts/ci/profraw_prune.py --dir <dir>`, plus `--profdata <path>`
/// when `profdata` is `Some`.
fn prune_with(dir: &Path, profdata: Option<&Path>) -> Run {
    let mut command = Command::new("python3");
    command
        .arg(root().join("scripts/ci/profraw_prune.py"))
        .arg("--dir")
        .arg(dir);
    if let Some(profdata) = profdata {
        command.arg("--profdata").arg(profdata);
    }
    let output = command.output().expect("python3 runs");
    Run {
        code: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

fn prune(dir: &Path) -> Run {
    prune_with(dir, None)
}

/// A stand-in for `llvm-profdata merge -sparse -o /dev/null <file>`. It takes
/// the last argument, the file. A file whose name contains `bad` gets the
/// corrupt-header error of the logged run; a file whose name contains `other`
/// gets an error that is not a corruption text.
fn stub_profdata(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let script = r#"#!/bin/sh
for a; do f="$a"; done
case "$f" in
  *bad*)
    echo "warning: $f: invalid instrumentation profile data (file header is corrupt)" >&2
    echo "error: no profile can be merged" >&2
    exit 1 ;;
  *other*)
    echo "error: something else broke" >&2
    exit 1 ;;
esac
exit 0
"#;
    let path = dir.join("llvm-profdata-stub.sh");
    fs::write(&path, script).expect("stub is written");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("stub is executable");
    path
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

/// Negative test for the logged case: the right magic and a body cut short
/// pass the fast checks, and only `llvm-profdata` rejects the file.
#[test]
fn prune_removes_a_profile_cut_after_its_header() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tools = tempfile::tempdir().expect("temp dir");
    let stub = stub_profdata(tools.path());
    write(dir.path(), "a-1-2_0.profraw", &valid_profile());
    let mut cut = MAGIC.to_vec();
    cut.extend(std::iter::repeat_n(0u8, 192));
    assert_eq!(cut.len(), 200);
    write(dir.path(), "bad-9-9_0.profraw", &cut);

    let run = prune_with(dir.path(), Some(&stub));

    assert_eq!(run.code, 0, "stderr: {}", run.stderr);
    assert!(dir.path().join("a-1-2_0.profraw").exists());
    assert!(!dir.path().join("bad-9-9_0.profraw").exists());
    assert!(
        run.stdout.contains(
            "::warning::profraw_prune: removed bad-9-9_0.profraw (file header is corrupt)"
        ),
        "stdout: {}",
        run.stdout
    );
    assert!(
        run.stdout.contains("1 valid, 1 removed"),
        "stdout: {}",
        run.stdout
    );
}

/// Without `--profdata` the fast checks alone decide, so the cut file is kept.
#[test]
fn prune_keeps_the_cut_profile_without_profdata() {
    let dir = tempfile::tempdir().expect("temp dir");
    write(dir.path(), "a-1-2_0.profraw", &valid_profile());
    let mut cut = MAGIC.to_vec();
    cut.extend(std::iter::repeat_n(0u8, 192));
    write(dir.path(), "bad-9-9_0.profraw", &cut);

    let run = prune(dir.path());

    assert_eq!(run.code, 0, "stderr: {}", run.stderr);
    assert!(dir.path().join("bad-9-9_0.profraw").exists());
    assert!(
        run.stdout.contains("2 valid, 0 removed"),
        "stdout: {}",
        run.stdout
    );
}

/// Any `llvm-profdata` failure without a corruption text fails the step.
#[test]
fn prune_fails_when_profdata_fails_for_another_reason() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tools = tempfile::tempdir().expect("temp dir");
    let stub = stub_profdata(tools.path());
    write(dir.path(), "a-1-2_0.profraw", &valid_profile());
    write(dir.path(), "other-1-1_0.profraw", &valid_profile());

    let run = prune_with(dir.path(), Some(&stub));

    assert_eq!(run.code, 1, "stdout: {}", run.stdout);
    assert!(dir.path().join("other-1-1_0.profraw").exists());
    assert!(
        run.stderr
            .contains("llvm-profdata failed for other-1-1_0.profraw"),
        "stderr: {}",
        run.stderr
    );
    assert!(
        run.stderr.contains("something else broke"),
        "stderr: {}",
        run.stderr
    );
}

/// A missing `llvm-profdata` binary fails the step; nothing is removed.
#[test]
fn prune_fails_when_profdata_cannot_run() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tools = tempfile::tempdir().expect("temp dir");
    let missing = tools.path().join("no-such-profdata");
    write(dir.path(), "a-1-2_0.profraw", &valid_profile());

    let run = prune_with(dir.path(), Some(&missing));

    assert_eq!(run.code, 1, "stdout: {}", run.stdout);
    assert!(dir.path().join("a-1-2_0.profraw").exists());
    assert!(run.stderr.contains("cannot run"), "stderr: {}", run.stderr);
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
    assert!(tests < prune, "the tests must run before the prune step");
    assert!(prune < report, "the prune step must run before the report");
    assert!(
        runs[prune].contains("--profdata") && runs[prune].contains("llvm-profdata"),
        "the prune step must pass --profdata to llvm-profdata"
    );

    // The old single step (tests and report in one run) must be gone.
    assert!(
        !runs.iter().any(|run| run.contains("--workspace")
            && run.contains("--summary-only --output-path target/coverage.json")),
        "the job still runs the tests and the report in one step"
    );
}
