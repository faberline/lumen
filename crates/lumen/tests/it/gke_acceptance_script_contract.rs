//! The GKE acceptance controller script keeps its guaranteed destroy, its digest-only image and its dry run (#573).
//! No test here runs a cloud command: the tests read the script and run only `bash`.

use std::path::{Path, PathBuf};
use std::process::Command;

use sha2::{Digest, Sha256};

const SCRIPT: &str = "scripts/gke-acceptance.sh";
const RUN_ID: &str = "run1";
const DIGEST_IMAGE: &str = "ghcr.io/faberline/lumen@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const COMMIT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn repo_path(relative: &str) -> PathBuf {
    Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../")).join(relative)
}

fn repo_file(relative: &str) -> String {
    let path = repo_path(relative);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

/// The cluster name the script computes for a run id: `lumen-ac-` plus the
/// first 10 hex digits of the SHA-256 of the run id.
fn cluster_name(run_id: &str) -> String {
    let hex = format!("{:x}", Sha256::digest(run_id.as_bytes()));
    format!("lumen-ac-{}", &hex[..10])
}

/// Runs the script with the valid flags of the dry run, `image` and `evidence`
/// as given, and `confirm` used for both confirm flags.
fn run_script(
    extra: &[&str],
    image: &str,
    evidence: &Path,
    confirm: &str,
) -> (Option<i32>, String, String) {
    let output = Command::new("bash")
        .arg(repo_path(SCRIPT))
        .arg("--dry-run")
        .args(["--project-id", "p", "--region", "r", "--gke-zone", "r-a"])
        .args(["--run-id", RUN_ID, "--image", image, "--commit", COMMIT])
        .arg("--evidence-dir")
        .arg(evidence)
        .args(["--confirm-create", confirm, "--confirm-destroy", confirm])
        .args(extra)
        .current_dir(repo_path(""))
        .output()
        .expect("bash runs");
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn script_has_destroy_trap_and_pinned_flags() {
    let text = repo_file(SCRIPT);
    for needle in [
        "trap",
        "trap cleanup EXIT",
        "terraform",
        "destroy",
        "--confirm-create",
        "--confirm-destroy",
        "@sha256:",
        "--cpu-limit 2.5",
        "--memory-limit 16GiB",
        "timeout 2400",
    ] {
        assert!(text.contains(needle), "{SCRIPT} must contain `{needle}`");
    }
    for needle in ["docker build", "docker push", "docker tag"] {
        assert!(
            !text.contains(needle),
            "{SCRIPT} must not contain `{needle}`"
        );
    }
}

#[test]
fn script_passes_bash_syntax_check() {
    let status = Command::new("bash")
        .arg("-n")
        .arg(repo_path(SCRIPT))
        .status()
        .expect("bash runs");
    assert!(status.success(), "bash -n {SCRIPT} must pass");

    // Negative control: the syntax check must really reject broken shell.
    let bad = std::env::temp_dir().join("gke_acceptance_bad.sh");
    std::fs::write(&bad, "if then\n").expect("write bad script");
    let bad_status = Command::new("bash")
        .arg("-n")
        .arg(&bad)
        .status()
        .expect("bash runs");
    let _ = std::fs::remove_file(&bad);
    assert!(!bad_status.success(), "bash -n must reject `if then`");
}

#[test]
fn dry_run_prints_phases_and_exits_zero() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let evidence = tmp.path().join("ev");
    let name = cluster_name(RUN_ID);
    let (code, stdout, stderr) = run_script(&[], DIGEST_IMAGE, &evidence, &name);
    assert_eq!(code, Some(0), "dry run must exit 0; stderr: {stderr}");
    for needle in [
        "plan 1 provision",
        "plan 8 destroy",
        "no cloud command was run",
    ] {
        assert!(
            stdout.contains(needle),
            "dry run stdout must contain `{needle}`; got: {stdout}"
        );
    }
    let evidence_pos = stdout.find("plan 7 evidence");
    let destroy_pos = stdout.find("plan 8 destroy");
    assert!(
        evidence_pos.is_some() && evidence_pos < destroy_pos,
        "plan 7 evidence must come before plan 8 destroy"
    );
    assert!(
        !evidence.exists(),
        "a dry run must not create the evidence dir"
    );
}

#[test]
fn tag_image_is_refused() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let evidence = tmp.path().join("ev");
    let name = cluster_name(RUN_ID);
    let (code, stdout, _stderr) =
        run_script(&[], "ghcr.io/faberline/lumen:0.7.0", &evidence, &name);
    assert_ne!(code, Some(0), "a tag image must exit non-zero");
    assert!(
        !stdout.contains("plan 1 provision"),
        "a tag image must not print the phase plan"
    );
}

#[test]
fn mismatched_confirm_is_refused() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let evidence = tmp.path().join("ev");
    let expected = cluster_name(RUN_ID);
    let (code, _stdout, stderr) = run_script(
        &["--confirm-destroy", "lumen-ac-0000000000"],
        DIGEST_IMAGE,
        &evidence,
        &expected,
    );
    assert_ne!(code, Some(0), "a mismatched confirm must exit non-zero");
    assert!(
        stderr.contains(&expected),
        "stderr must name the expected cluster `{expected}`; got: {stderr}"
    );
}
