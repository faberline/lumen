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
        "plan 9 inventory",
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

// ---- Report script (#574): classify and inventory, with a stub gcloud ----

const REPORT_SCRIPT: &str = "scripts/gke-acceptance-report.sh";

/// Writes an executable `gcloud` stub into a new temp dir and returns the dir.
/// `empty`: every list is `[]`. `disk`: the disk list has one leftover.
/// `fail`: every call fails. `record`: every call is logged to `calls.txt`.
fn stub_gcloud(mode: &str) -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    let body = match mode {
        "empty" => "echo '[]'\n",
        "disk" => {
            "case \"$*\" in *'disks list'*) echo '[{\"name\":\"lumen-ac-disk-1\"}]';; *) echo '[]';; esac\n"
        }
        "fail" => "exit 1\n",
        "record" => "echo \"$*\" >> \"$(dirname \"$0\")/calls.txt\"\necho '[]'\n",
        other => panic!("unknown gcloud stub mode {other}"),
    };
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("gcloud");
    std::fs::write(&path, format!("#!/usr/bin/env bash\n{body}")).expect("write gcloud stub");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).expect("chmod stub");
    dir
}

/// Runs `inventory` for RUN_ID with the stub dir first on PATH.
fn run_inventory(stub: &Path) -> (Option<i32>, String, String) {
    let path = format!(
        "{}:{}",
        stub.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let output = Command::new("bash")
        .arg(repo_path(REPORT_SCRIPT))
        .args(["inventory", "proj", RUN_ID])
        .env("PATH", path)
        .output()
        .expect("bash runs");
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn last_line(text: &str) -> &str {
    text.lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("")
}

fn write_file(path: &Path, text: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create dir");
    }
    std::fs::write(path, text).expect("write file");
}

/// The nine phases of the controller, in order: (number, name).
const PHASES: [(u8, &str); 9] = [
    (1, "provision"),
    (2, "credentials"),
    (3, "deploy"),
    (4, "identity"),
    (5, "functional"),
    (6, "performance"),
    (7, "evidence"),
    (8, "destroy"),
    (9, "inventory"),
];

/// An evidence dir of a run that passed in every phase and has a clean inventory.
fn passing_dir(tmp: &Path) -> PathBuf {
    let ev = tmp.join("ev");
    for (n, name) in PHASES {
        write_file(
            &ev.join(format!("phase-{n}-{name}.log")),
            &format!("working\nphase {name} ok\n"),
        );
    }
    write_file(
        &ev.join("run.env"),
        "RUN_ID=run1\nIMAGE_DIGEST=sha256:aaaa\nCOMMIT=bbbb\n",
    );
    write_file(&ev.join("inventory.txt"), "clean\n");
    write_file(
        &ev.join("functional/report.json"),
        r#"{"failing_phase":null,"load_achieved":0.0}"#,
    );
    write_file(
        &ev.join("performance/report.json"),
        r#"{"failing_phase":null,"load_achieved":1200.0}"#,
    );
    write_file(&ev.join("functional/exit-code"), "0\n");
    write_file(&ev.join("performance/exit-code"), "0\n");
    for file in ["events.txt", "lumen.log", "metrics.txt"] {
        write_file(&ev.join("evidence").join(file), "x\n");
    }
    ev
}

/// Runs `classify` on the dir and parses the report it writes.
fn classify(dir: &Path) -> serde_json::Value {
    let output = Command::new("bash")
        .arg(repo_path(REPORT_SCRIPT))
        .arg("classify")
        .arg(dir)
        .output()
        .expect("bash runs");
    assert_eq!(
        output.status.code(),
        Some(0),
        "classify must exit 0; stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = std::fs::read_to_string(dir.join("report.json")).expect("report.json is written");
    serde_json::from_str(&text).expect("report.json is JSON")
}

#[test]
fn inventory_clean_when_every_list_is_empty() {
    let stub = stub_gcloud("empty");
    let (code, stdout, stderr) = run_inventory(stub.path());
    assert_eq!(code, Some(0), "empty lists must exit 0; stderr: {stderr}");
    assert_eq!(last_line(&stdout), "clean", "stdout: {stdout}");
}

#[test]
fn inventory_names_a_leftover_disk() {
    let stub = stub_gcloud("disk");
    let (code, stdout, _stderr) = run_inventory(stub.path());
    assert_ne!(code, Some(0), "a leftover must exit non-zero");
    assert!(
        stdout.contains("leftover disk lumen-ac-disk-1"),
        "stdout must name the leftover disk; got: {stdout}"
    );
    assert!(
        !stdout.contains("clean"),
        "a leftover must never print clean; got: {stdout}"
    );
}

#[test]
fn inventory_is_uncertain_when_gcloud_fails() {
    let stub = stub_gcloud("fail");
    let (code, stdout, _stderr) = run_inventory(stub.path());
    assert_ne!(code, Some(0), "a failing gcloud must exit non-zero");
    assert_eq!(last_line(&stdout), "uncertain", "stdout: {stdout}");
    assert!(
        !stdout.contains("clean"),
        "a failing gcloud must never print clean; got: {stdout}"
    );
}

#[test]
fn inventory_passes_the_owner_label_filter() {
    let stub = stub_gcloud("record");
    let (code, _stdout, stderr) = run_inventory(stub.path());
    assert_eq!(
        code,
        Some(0),
        "all-empty lists must exit 0; stderr: {stderr}"
    );
    let calls = std::fs::read_to_string(stub.path().join("calls.txt")).expect("calls.txt");
    let lines: Vec<&str> = calls.lines().collect();
    assert_eq!(lines.len(), 5, "five list calls expected; got: {calls}");
    let hash = &cluster_name(RUN_ID)["lumen-ac-".len()..];
    let owner = format!("--filter labels.lumen-owner=lumen-acceptance-{hash}");
    let kinds = [
        "container clusters list",
        "compute disks list",
        "compute addresses list",
        "compute forwarding-rules list",
        "compute instances list",
    ];
    for (line, kind) in lines.iter().zip(kinds) {
        assert!(line.contains(kind), "call must be `{kind}`; got: {line}");
        assert!(
            line.contains(&owner),
            "call must filter by `{owner}`; got: {line}"
        );
        assert!(
            line.contains("--format json"),
            "call must use --format json; got: {line}"
        );
    }
}

#[test]
fn classify_distinguishes_the_five_failure_classes() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let report = classify(&passing_dir(tmp.path()));
    assert!(report["failure_class"].is_null(), "passing run: {report}");
    assert_eq!(report["result"], "passed", "passing run: {report}");
    assert!(report["failing_phase"].is_null(), "passing run: {report}");
    assert_eq!(report["run_id"], "run1");

    // (case, change to the passing dir, failure_class, failing_phase)
    type Case = (&'static str, fn(&Path), &'static str, &'static str);
    let cases: [Case; 6] = [
        (
            "terraform",
            |ev| {
                write_file(
                    &ev.join("phase-1-provision.log"),
                    "working\nphase provision failed\n",
                );
            },
            "terraform",
            "provision",
        ),
        (
            "product",
            |ev| {
                write_file(
                    &ev.join("performance/report.json"),
                    r#"{"failing_phase":"restart_persistence","load_achieved":1200.0}"#,
                );
            },
            "product",
            "restart_persistence",
        ),
        (
            "load_generator exit",
            |ev| {
                std::fs::remove_file(ev.join("performance/report.json")).expect("remove report");
                write_file(&ev.join("performance/exit-code"), "1\n");
            },
            "load_generator",
            "performance",
        ),
        (
            "load_generator zero",
            |ev| {
                write_file(
                    &ev.join("performance/report.json"),
                    r#"{"failing_phase":null,"load_achieved":0.0}"#,
                );
            },
            "load_generator",
            "performance",
        ),
        (
            "evidence",
            |ev| {
                std::fs::remove_file(ev.join("evidence/metrics.txt")).expect("remove metrics");
            },
            "evidence",
            "evidence",
        ),
        (
            "cleanup",
            |ev| {
                write_file(
                    &ev.join("inventory.txt"),
                    "leftover disk lumen-ac-disk-1\nuncertain\n",
                );
            },
            "cleanup",
            "inventory",
        ),
    ];
    for (name, change, class, phase) in cases {
        let tmp = tempfile::tempdir().expect("temp dir");
        let ev = passing_dir(tmp.path());
        change(&ev);
        let report = classify(&ev);
        assert_eq!(report["failure_class"], class, "{name}: {report}");
        assert_eq!(report["failing_phase"], phase, "{name}: {report}");
        assert_eq!(report["result"], "failed", "{name}: {report}");
    }
}

#[test]
fn classify_fails_the_run_when_inventory_is_uncertain_but_phases_passed() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let ev = passing_dir(tmp.path());
    write_file(&ev.join("inventory.txt"), "uncertain\n");
    let report = classify(&ev);
    assert_eq!(report["result"], "failed", "{report}");
    assert_eq!(report["failure_class"], "cleanup", "{report}");
}

#[test]
fn classify_orders_terraform_before_cleanup() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let ev = passing_dir(tmp.path());
    write_file(
        &ev.join("phase-8-destroy.log"),
        "working\nphase destroy failed\n",
    );
    write_file(&ev.join("inventory.txt"), "uncertain\n");
    let report = classify(&ev);
    assert_eq!(report["failure_class"], "terraform", "{report}");
}

#[test]
fn classify_exits_two_for_a_missing_dir() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let missing = tmp.path().join("no-such-dir");
    let output = Command::new("bash")
        .arg(repo_path(REPORT_SCRIPT))
        .arg("classify")
        .arg(&missing)
        .output()
        .expect("bash runs");
    assert_eq!(output.status.code(), Some(2), "a missing dir must exit 2");
}

#[test]
fn report_script_passes_bash_syntax_check() {
    let status = Command::new("bash")
        .arg("-n")
        .arg(repo_path(REPORT_SCRIPT))
        .status()
        .expect("bash runs");
    assert!(status.success(), "bash -n {REPORT_SCRIPT} must pass");
}

#[test]
fn controller_runs_inventory_and_classify_after_destroy() {
    let text = repo_file(SCRIPT);
    for needle in [
        "gke-acceptance-report.sh",
        "inventory",
        "classify",
        "run.env",
        "exit-code",
        "evidence:",
    ] {
        assert!(text.contains(needle), "{SCRIPT} must contain `{needle}`");
    }
    let destroy_pos = text.find(r#"do_destroy >"$CURRENT_LOG""#);
    let inventory_pos = text.find(r#"do_inventory >"$CURRENT_LOG""#);
    match (destroy_pos, inventory_pos) {
        (Some(d), Some(i)) => assert!(d < i, "inventory must run after destroy"),
        _ => panic!("{SCRIPT} must call do_destroy and do_inventory from cleanup"),
    }
}

#[test]
fn controller_prints_phase_lines_only_in_the_summary() {
    let text = repo_file(SCRIPT);
    assert!(
        !text.contains(r#"| tee -a "$CURRENT_LOG""#),
        "{SCRIPT} must not print phase lines with `tee -a`; the summary prints them"
    );
    assert!(
        text.contains(r#"tail -n 1 "$log""#),
        "{SCRIPT} must print the last line of each phase log in the summary"
    );
    assert!(
        text.contains(r#"echo "evidence: $EVIDENCE""#),
        "{SCRIPT} must print the evidence path line"
    );
}
