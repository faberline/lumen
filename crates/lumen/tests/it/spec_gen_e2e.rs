// HANDWRITE-BEGIN gap="missing-generator:unit-test:dc8df8ae" tracker="standardize-gap-projects-lumen-tests-spec-gen-e2e-rs" reason="lumen spec gen e2e: drives the CLI to emit typed clients from lumen's own OpenAPI offline (py pydantic + sync/async h2c runtime, --lang emitter selection) plus plain `spec` OpenAPI passthrough. Not yet captured as unit-test units in lumen-tests.md; aw claim_code/fillback adoption hangs."
//! `lumen spec gen` — generate a typed client (ts/py/rust) from lumen's own
//! OpenAPI document, offline.
//!

use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::Duration;

fn lumen() -> Command {
    Command::new(env!("CARGO_BIN_EXE_lumen"))
}

fn run_generator(command: &mut Command) -> std::process::Output {
    // Child output must not enter the parent's libtest progress row.
    // Callers retain the exit check and include both streams on failure.
    command.output().expect("capture generated client command")
}

pub(super) fn run_generated_python(
    manifest_or_dir: &Path,
    python_args: &[&str],
    uv_bin: Option<&Path>,
    envs: &[(&str, &str)],
) -> Result<std::process::Output, String> {
    let manifest_path = if manifest_or_dir.is_file() {
        manifest_or_dir.to_path_buf()
    } else {
        manifest_or_dir.join(".openapi-codegen.json")
    };

    let manifest_raw = std::fs::read_to_string(&manifest_path).map_err(|err| {
        format!(
            "generated Python toolchain: failed to read manifest at {}: {err}",
            manifest_path.display()
        )
    })?;

    let manifest: serde_json::Value = serde_json::from_str(&manifest_raw).map_err(|err| {
        format!(
            "generated Python toolchain: failed to parse manifest at {}: {err}",
            manifest_path.display()
        )
    })?;

    let target = manifest
        .get("target")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "generated Python toolchain: manifest missing 'target'".to_string())?;

    let language = manifest
        .get("language")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            format!("generated Python toolchain ({target}): manifest missing 'language'")
        })?;

    let compiler = manifest
        .get("compiler")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            format!("generated Python toolchain ({target}): manifest missing 'compiler'")
        })?;

    let minimum_version = manifest
        .get("minimum_version")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            format!("generated Python toolchain ({target}): manifest missing 'minimum_version'")
        })?;

    let language_standard = manifest
        .get("language_standard")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            format!("generated Python toolchain ({target}): manifest missing 'language_standard'")
        })?;

    let runtime_dependencies = manifest
        .get("runtime_dependencies")
        .and_then(|v| v.as_array())
        .ok_or_else(|| {
            format!(
                "generated Python toolchain ({target}): manifest missing 'runtime_dependencies'"
            )
        })?;

    if language != "python" {
        return Err(format!(
            "generated Python toolchain ({target}): invalid manifest language {language:?}"
        ));
    }
    if compiler != "python" {
        return Err(format!(
            "generated Python toolchain ({target}): invalid manifest compiler {compiler:?}"
        ));
    }
    let expected_target = format!("python-{minimum_version}");
    if target != expected_target {
        return Err(format!(
            "generated Python toolchain ({target}): manifest target does not match minimum_version {minimum_version:?}"
        ));
    }
    if language_standard != minimum_version {
        return Err(format!(
            "generated Python toolchain ({target}): manifest language_standard {language_standard:?} does not match minimum_version {minimum_version:?}"
        ));
    }

    let mut runtime_deps = Vec::new();
    for dep in runtime_dependencies {
        let dep_str = dep.as_str().ok_or_else(|| {
            format!(
                "generated Python toolchain ({target}): non-string runtime dependency in manifest: {dep:?}"
            )
        })?;
        runtime_deps.push(dep_str);
    }
    if runtime_deps.as_slice() != ["pydantic>=2"] {
        return Err(format!(
            "generated Python toolchain ({target}): unexpected runtime_dependencies {runtime_deps:?}"
        ));
    }

    let uv = uv_bin.unwrap_or_else(|| Path::new("uv"));
    let mut cmd = Command::new(uv);
    cmd.arg("run")
        .arg("--python")
        .arg(minimum_version)
        .arg("--no-project");

    for dep in &runtime_deps {
        cmd.arg("--with");
        cmd.arg(dep);
    }

    cmd.arg("python");
    for arg in python_args {
        cmd.arg(arg);
    }

    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.env("UV_MANAGED_PYTHON", "1");

    let output = match cmd.output() {
        Ok(output) => output,
        Err(err) => {
            return Err(format!(
                "generated Python toolchain ({target}): failed to start uv: {err}"
            ));
        }
    };

    if !output.status.success() {
        return Err(format!(
            "generated Python toolchain ({target}) failed with status: {}\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ));
    }

    Ok(output)
}

/// R1: `spec gen --lang py` writes pydantic + generated sync/async HTTP/2 runtime.
#[test]
fn gen_py_writes_pydantic_h2c_client() {
    let dir = tempfile::tempdir().unwrap();
    let status = run_generator(
        lumen()
            .args(["spec", "gen", "--lang", "py", "--out"])
            .arg(dir.path()),
    );
    assert!(
        status.status.success(),
        "spec gen --lang py failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&status.stdout),
        String::from_utf8_lossy(&status.stderr)
    );

    for f in [
        "models.py",
        "h2c_runtime.py",
        "client.py",
        "__init__.py",
        ".openapi-codegen.json",
    ] {
        assert!(dir.path().join(f).exists(), "missing {f}");
    }
    let manifest: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join(".openapi-codegen.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(manifest["target"], "python-3.14");
    assert_eq!(manifest["language"], "python");
    assert_eq!(manifest["minimum_version"], "3.14");
    let models = std::fs::read_to_string(dir.path().join("models.py")).unwrap();
    assert!(models.contains("BaseModel"), "models.py not pydantic");
    assert!(
        models.contains("RootModel"),
        "models.py missing pydantic RootModel for oneOf component unions"
    );
    assert!(models.contains("class "), "models.py has no model class");
    assert!(
        models.contains("class QueryNodeAnd(BaseModel):"),
        "QueryNode oneOf variants are not pydantic models"
    );
    assert!(
        models.contains("and_: list[QueryNode] = Field(alias=\"and\")"),
        "QueryNode keyword variant alias was not preserved"
    );
    let search_request_pos = models
        .find("class SearchRequest(BaseModel):")
        .expect("models.py missing SearchRequest");
    let batch_search_item_pos = models
        .find("BatchSearchItem = SearchRequest")
        .expect("models.py missing BatchSearchItem reference alias");
    assert!(
        search_request_pos < batch_search_item_pos,
        "reference alias must be emitted after its concrete model"
    );
    let model_path = dir.path().join("models.py");
    let model_path_str = model_path.to_str().unwrap();
    run_generated_python(
        dir.path(),
        &[
            "-c",
            "import pathlib, sys, pydantic; assert sys.version_info[:2] == (3, 14), f'expected Python 3.14, got {sys.version_info}'; assert int(pydantic.__version__.split('.')[0]) >= 2; path = pathlib.Path(sys.argv[1]); exec(compile(path.read_text(), str(path), 'exec'))",
            model_path_str,
        ],
        None,
        &[],
    )
    .expect("generated models.py failed execution under pinned Python toolchain");
    let runtime = std::fs::read_to_string(dir.path().join("h2c_runtime.py")).unwrap();
    assert!(
        runtime.contains("class H2CClient"),
        "runtime missing H2CClient"
    );
    assert!(
        runtime.contains("class H2CConnection"),
        "runtime missing connection/session layer"
    );
    assert!(
        runtime.contains("class AsyncH2CClient"),
        "runtime missing async client"
    );
    assert!(runtime.contains("TLS ALPN h2"), "runtime missing ALPN path");
    assert!(
        runtime.contains("def stream("),
        "runtime missing bidi stream surface"
    );
    let client = std::fs::read_to_string(dir.path().join("client.py")).unwrap();
    assert!(
        client.contains("H2CClient"),
        "client.py not wired to generated HTTP/2 runtime"
    );
    assert!(
        client.contains("class AsyncClient"),
        "client.py missing async typed client"
    );
    assert!(
        client.contains("class SupportsRequest"),
        "client.py missing httpx-compatible injection protocol"
    );
}

/// R2: `--lang` selects the emitter (ts → .ts set, rust → .rs set).
#[test]
fn gen_lang_selects_emitter() {
    for (lang, marker) in [("ts", "client.ts"), ("rust", "client.rs")] {
        let dir = tempfile::tempdir().unwrap();
        let status = run_generator(
            lumen()
                .args(["spec", "gen", "--lang", lang, "--out"])
                .arg(dir.path()),
        );
        assert!(
            status.status.success(),
            "spec gen --lang {lang} failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&status.stdout),
            String::from_utf8_lossy(&status.stderr)
        );
        assert!(dir.path().join(marker).exists(), "{lang}: missing {marker}");
    }
}

#[test]
fn gen_all_languages_opt_into_the_default_ksa_token_per_request() {
    for (lang, runtime, needles) in [
        (
            "ts",
            "runtime.ts",
            &[
                "node:fs/promises",
                "attachFileBearer",
                "unavailable in this runtime",
            ][..],
        ),
        (
            "py",
            "client.py",
            &[
                "Path(_FILE_BEARER_TOKEN_PATH).read_text",
                "_file_bearer_headers",
            ][..],
        ),
        (
            "rust",
            "client.rs",
            &["attach_file_bearer", "with_default_header"][..],
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let output = run_generator(
            lumen()
                .args(["spec", "gen", "--lang", lang, "--out"])
                .arg(dir.path()),
        );
        assert!(
            output.status.success(),
            "spec gen --lang {lang} failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(dir.path().join(".openapi-codegen.json").is_file());
        let source = std::fs::read_to_string(dir.path().join(runtime)).unwrap();
        assert!(
            source.contains("/var/run/secrets/kubernetes.io/serviceaccount/token"),
            "{lang} did not embed the Kubernetes default token path"
        );
        assert!(
            source.contains(".svc.cluster.local"),
            "{lang} did not bind automatic auth to cluster Service DNS"
        );
        assert!(
            !source.contains("/var/run/secrets/lumen.axiom.dev/token"),
            "{lang} mixed the Managed private-audience token contract into Standalone"
        );
        for needle in needles {
            assert!(source.contains(needle), "{lang} runtime missing {needle:?}");
        }
    }
}

/// An explicit target remains an auditable override of the project policy.
#[test]
fn gen_target_override_writes_the_requested_contract() {
    let dir = tempfile::tempdir().unwrap();
    let status = run_generator(
        lumen()
            .args([
                "spec",
                "gen",
                "--lang",
                "py",
                "--target",
                "python-3.11",
                "--out",
            ])
            .arg(dir.path()),
    );
    assert!(
        status.status.success(),
        "spec gen target override failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&status.stdout),
        String::from_utf8_lossy(&status.stderr)
    );

    let manifest: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join(".openapi-codegen.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(manifest["target"], "python-3.11");
    assert_eq!(manifest["minimum_version"], "3.11");
}

fn read_manifest(dir: &Path) -> serde_json::Value {
    serde_json::from_str(&std::fs::read_to_string(dir.join(".openapi-codegen.json")).unwrap())
        .unwrap()
}

fn spec_gen_into(lang: &str, dir: &Path) {
    let out = run_generator(
        lumen()
            .args(["spec", "gen", "--lang", lang, "--out"])
            .arg(dir),
    );
    assert!(
        out.status.success(),
        "spec gen --lang {lang} failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The manifest records the OpenAPI SHA, generator, target, Lumen version and dependencies.
#[test]
fn gen_manifest_records_sha_generator_target_and_compatibility() {
    use sha2::{Digest, Sha256};
    let expected_sha = format!(
        "{:x}",
        Sha256::digest(lumen::spec::openapi_json().as_bytes())
    );
    let expected_compat = format!("lumen {}", env!("CARGO_PKG_VERSION"));
    for (lang, target) in [
        ("ts", "typescript-5.0"),
        ("py", "python-3.14"),
        ("rust", "rust-2024"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        spec_gen_into(lang, dir.path());
        let manifest = read_manifest(dir.path());
        assert_eq!(manifest["openapi_sha256"], expected_sha.as_str(), "{lang}");
        assert!(
            manifest["generator_version"]
                .as_str()
                .is_some_and(|v| !v.is_empty()),
            "{lang}: generator_version"
        );
        assert_eq!(
            manifest["service_compatibility"],
            expected_compat.as_str(),
            "{lang}"
        );
        assert_eq!(manifest["target"], target, "{lang}");
        assert!(
            manifest["runtime_dependencies"]
                .as_array()
                .is_some_and(|a| !a.is_empty()),
            "{lang}: runtime_dependencies"
        );
    }
}

/// A client generated from an older OpenAPI document has another SHA than the current one.
#[test]
fn gen_manifest_sha_detects_a_stale_openapi_document() {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    spec_gen_into("rust", dir.path());
    let recorded = read_manifest(dir.path())["openapi_sha256"]
        .as_str()
        .unwrap()
        .to_string();
    let current = format!(
        "{:x}",
        Sha256::digest(lumen::spec::openapi_json().as_bytes())
    );
    assert_eq!(recorded, current);
    // Negative control: one extra trailing space is a changed document.
    let stale = format!(
        "{:x}",
        Sha256::digest(format!("{} ", lumen::spec::openapi_json()).as_bytes())
    );
    assert_ne!(recorded, stale, "a changed document must have another SHA");
}

/// Every generated import has a matching runtime dependency in the manifest.
#[test]
fn gen_manifest_runtime_dependencies_cover_the_generated_imports() {
    let rust_dir = tempfile::tempdir().unwrap();
    spec_gen_into("rust", rust_dir.path());
    let deps: Vec<String> = read_manifest(rust_dir.path())["runtime_dependencies"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d.as_str().unwrap().to_string())
        .collect();
    for dep in ["reqwest", "serde", "serde_json"] {
        assert!(deps.iter().any(|d| d == dep), "missing {dep}: {deps:?}");
    }
    let models = std::fs::read_to_string(rust_dir.path().join("models.rs")).unwrap();
    assert!(models.contains("use serde::{Deserialize, Serialize};"));
    let client = std::fs::read_to_string(rust_dir.path().join("client.rs")).unwrap();
    assert!(client.contains("serde_json::"));

    let py_dir = tempfile::tempdir().unwrap();
    spec_gen_into("py", py_dir.path());
    let py_deps: Vec<String> = read_manifest(py_dir.path())["runtime_dependencies"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d.as_str().unwrap().to_string())
        .collect();
    assert!(
        py_deps.iter().any(|d| d == "pydantic>=2"),
        "missing pydantic>=2: {py_deps:?}"
    );
    let models_py = std::fs::read_to_string(py_dir.path().join("models.py")).unwrap();
    assert!(models_py.contains("from pydantic import"));
}

/// R3: `lumen spec` (no subcommand) still prints the OpenAPI document unchanged.
#[test]
fn plain_spec_still_prints_openapi() {
    let out = lumen().arg("spec").output().unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert_eq!(stdout, lumen::spec::openapi_json());
}

/// Every operation of the generated OpenAPI document with its
/// `x-retry-class` (`None` when absent). A QUERY operation sits under the
/// `"query"` key of its path item (RFC 10008); the others sit under their
/// HTTP method.
fn retry_class_of_each_operation() -> Vec<(String, String, Option<String>)> {
    let doc: serde_json::Value =
        serde_json::from_str(&lumen::spec::openapi_json()).expect("openapi is valid JSON");
    const METHODS: [&str; 9] = [
        "get", "put", "post", "delete", "patch", "head", "options", "trace", "query",
    ];
    let mut out = Vec::new();
    for (path, item) in doc["paths"].as_object().expect("paths is an object") {
        for method in METHODS {
            if let Some(op) = item.get(method) {
                let class = op
                    .get("x-retry-class")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                out.push((method.to_uppercase(), path.clone(), class));
            }
        }
    }
    out
}

#[test]
fn retry_class_is_set_on_every_operation() {
    let ops = retry_class_of_each_operation();
    assert!(
        ops.len() >= 35,
        "expected at least 35 operations, got {}",
        ops.len()
    );
    for (method, path, class) in &ops {
        let class = class
            .as_deref()
            .unwrap_or_else(|| panic!("{method} {path} has no x-retry-class"));
        assert!(
            matches!(class, "safe-read" | "idempotency-key" | "non-retryable"),
            "{method} {path} has unknown x-retry-class {class}"
        );
    }
}

#[test]
fn retry_class_get_and_query_are_safe_read_and_writes_are_non_retryable() {
    let ops = retry_class_of_each_operation();
    for (method, path, class) in &ops {
        let class = class.as_deref().unwrap_or("");
        match method.as_str() {
            "GET" | "QUERY" => assert_eq!(class, "safe-read", "{method} {path}"),
            "POST" | "PUT" | "DELETE" if path != "/collections/{collection_id}/index" => {
                assert_eq!(class, "non-retryable", "{method} {path}")
            }
            _ => {}
        }
    }
    // Negative control: the QUERY twins are cloned from their POST operations.
    // They must carry their own class, not the POST value they were cloned from.
    let safe = Some("safe-read".to_string());
    let non = Some("non-retryable".to_string());
    assert!(ops.contains(&("QUERY".into(), "/collections".into(), safe.clone())));
    assert!(ops.contains(&("QUERY".into(), "/collections/{collection_id}".into(), safe)));
    assert!(ops.contains(&("POST".into(), "/collections:search".into(), non.clone())));
    assert!(ops.contains(&(
        "POST".into(),
        "/collections/{collection_id}/search".into(),
        non
    )));
}

#[test]
fn retry_class_marks_only_the_index_route_idempotency_key() {
    let ops = retry_class_of_each_operation();
    const INDEX_PATH: &str = "/collections/{collection_id}/index";
    for (method, path, class) in &ops {
        let class = class.as_deref().unwrap_or("");
        assert!(
            !(method == "POST" && class == "safe-read"),
            "POST {path} must never be safe-read: a write is not safe by its method"
        );
        if method == "POST" && path == INDEX_PATH {
            assert_eq!(class, "idempotency-key", "{method} {path}");
        } else {
            assert_ne!(
                class, "idempotency-key",
                "{method} {path}: only the index route reads the Idempotency-Key header (#537)"
            );
        }
    }
    assert!(
        ops.contains(&(
            "POST".into(),
            INDEX_PATH.into(),
            Some("idempotency-key".to_string())
        )),
        "POST {INDEX_PATH} must be idempotency-key"
    );
}

#[test]
fn retry_class_snapshot_in_clients_openapi_matches() {
    let committed: serde_json::Value =
        serde_json::from_str(include_str!("../../../../clients/openapi.json"))
            .expect("clients/openapi.json is valid JSON");
    assert_eq!(
        committed["paths"]["/collections/{collection_id}"]["put"]["x-retry-class"],
        "non-retryable"
    );
    assert_eq!(
        committed["paths"]["/collections/{collection_id}/stats"]["get"]["x-retry-class"],
        "safe-read"
    );
    assert_eq!(
        committed["paths"]["/collections/{collection_id}/index"]["post"]["x-retry-class"],
        "idempotency-key"
    );
}

/// R4: generated Python h2c client drives a live Lumen public API journey.
#[test]
#[ignore = "AW EC gate: opens a local h2c listener; run explicitly with --ignored"]
fn generated_client_live_h2c_public_api_journey() {
    let dir = tempfile::tempdir().unwrap();
    let package_dir = dir.path().join("lumen_client");
    std::fs::create_dir(&package_dir).unwrap();

    let status = run_generator(
        lumen()
            .args(["spec", "gen", "--lang", "py", "--out"])
            .arg(&package_dir),
    );
    assert!(
        status.status.success(),
        "spec gen --lang py failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&status.stdout),
        String::from_utf8_lossy(&status.stderr)
    );

    let port = free_local_port();
    let mut child = ChildGuard::spawn(port);

    let script = dir.path().join("generated_client_live_smoke.py");
    std::fs::write(&script, GENERATED_CLIENT_LIVE_SMOKE).unwrap();
    let endpoint = format!("http://127.0.0.1:{port}");
    let python_dir_str = dir.path().to_str().unwrap();
    let script_str = script.to_str().unwrap();

    let result = run_generated_python(
        &package_dir,
        &[script_str, &endpoint],
        None,
        &[("PYTHONPATH", python_dir_str)],
    );

    child.stop();
    result.expect("generated Python client live smoke failed");
}

#[test]
fn generated_python_toolchain_ignores_ambient_python3() {
    let dir = tempfile::tempdir().unwrap();
    let status = run_generator(
        lumen()
            .args(["spec", "gen", "--lang", "py", "--out"])
            .arg(dir.path()),
    );
    assert!(
        status.status.success(),
        "spec gen --lang py failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&status.stdout),
        String::from_utf8_lossy(&status.stderr)
    );

    let fake_bin_dir = tempfile::tempdir().unwrap();
    let sentinel = dir.path().join("ambient_python3_sentinel.txt");
    let fake_content = format!(
        "#!/bin/sh\necho ambient-python-invoked > \"{}\"\nexit 1\n",
        sentinel.display()
    );
    for name in ["python", "python3"] {
        let fake_python = fake_bin_dir.path().join(name);
        std::fs::write(&fake_python, &fake_content).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&fake_python).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&fake_python, perms).unwrap();
        }
    }

    let ambient_path = std::env::var("PATH").unwrap_or_default();
    let overridden_path = format!("{}:{}", fake_bin_dir.path().display(), ambient_path);

    let res = run_generated_python(
        dir.path(),
        &[
            "-c",
            "import sys, pydantic; assert sys.version_info[:2] == (3, 14)",
        ],
        None,
        &[("PATH", &overridden_path), ("UV_MANAGED_PYTHON", "0")],
    );

    assert!(
        res.is_ok(),
        "manifest-derived Python execution failed: {:?}",
        res.err()
    );
    assert!(
        !sentinel.exists(),
        "ambient python3 sentinel was created; ambient interpreter was executed instead of uv-managed Python"
    );
}

#[test]
fn generated_python_toolchain_reports_missing_uv() {
    let dir = tempfile::tempdir().unwrap();
    let status = run_generator(
        lumen()
            .args(["spec", "gen", "--lang", "py", "--out"])
            .arg(dir.path()),
    );
    assert!(
        status.status.success(),
        "spec gen --lang py failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&status.stdout),
        String::from_utf8_lossy(&status.stderr)
    );

    let nonexistent_uv = Path::new("/nonexistent/uv_binary_for_lumen_negative_test");
    let res = run_generated_python(
        dir.path(),
        &["-c", "print('hello')"],
        Some(nonexistent_uv),
        &[],
    );

    let err = res.expect_err("missing uv must report toolchain failure, not success");
    assert!(
        err.contains("failed to start uv"),
        "error missing 'failed to start uv': {err}"
    );
    assert!(
        err.contains("python-3.14"),
        "error missing target 'python-3.14': {err}"
    );
    assert!(
        err.contains("generated Python toolchain"),
        "error missing 'generated Python toolchain': {err}"
    );
}

#[test]
fn generated_python_toolchain_reports_missing_interpreter() {
    let dir = tempfile::tempdir().unwrap();
    let manifest_json = r#"{
  "schema_version": 1,
  "generator": "openapi-codegen",
  "compiler": "python",
  "target": "python-3.99",
  "language": "python",
  "minimum_version": "3.99",
  "language_standard": "3.99",
  "module_system": null,
  "module_resolution": null,
  "strict": null,
  "transport": "generated-h2c-and-tls-alpn-h2",
  "runtime_dependencies": [
    "pydantic>=2"
  ]
}"#;
    std::fs::write(dir.path().join(".openapi-codegen.json"), manifest_json).unwrap();

    let res = run_generated_python(
        dir.path(),
        &["-c", "print('hello')"],
        None,
        &[("UV_PYTHON_DOWNLOADS", "never")],
    );

    let err = res.expect_err("missing interpreter 3.99 must report toolchain failure, not success");
    assert!(
        err.contains("3.99"),
        "error diagnostic missing version '3.99': {err}"
    );
    assert!(
        err.contains("No interpreter found for Python 3.99"),
        "error diagnostic does not prove the selected interpreter is missing: {err}"
    );
    assert!(
        err.contains("generated Python toolchain"),
        "error diagnostic missing 'generated Python toolchain': {err}"
    );
    assert!(
        err.contains("status"),
        "error diagnostic missing exit status: {err}"
    );
    assert!(
        err.contains("stderr:"),
        "error diagnostic missing captured stderr block: {err}"
    );
    assert!(
        !err.contains("SyntaxError"),
        "missing interpreter failure must not report SyntaxError: {err}"
    );
}

fn free_local_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct ChildGuard {
    child: Child,
}

impl ChildGuard {
    fn spawn(port: u16) -> Self {
        let child = lumen()
            .args([
                "serve",
                "--host",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--wal",
                "embedded",
                "--log-level",
                "warn",
            ])
            .env("LUMEN_AUTH", "off")
            .env("LUMEN_LOG_FORMAT", "json")
            .env(
                "TOKIO_WORKER_THREADS",
                crate::support::test_load::SERVE_WORKER_THREADS,
            )
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        thread::sleep(Duration::from_millis(100));
        Self { child }
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

const GENERATED_CLIENT_LIVE_SMOKE: &str = r#"
import sys
import time

from lumen_client import (
    Client,
    CreateCollectionRequest,
    DuplicatesRequest,
    FieldSpec,
    IndexItem,
    IndexRequest,
    QueryNode,
    SearchRequest,
)


def wait_ready(client: Client) -> None:
    last = None
    for _ in range(80):
        try:
            client.healthz()
            client.readyz()
            return
        except Exception as exc:
            last = exc
            time.sleep(0.1)
    raise RuntimeError(f"lumen did not become ready: {last!r}")


base_url = sys.argv[1]
collection_id = "generated_client_smoke"

with Client(base_url) as client:
    wait_ready(client)
    assert client.version() is not None
    client.metrics()

    try:
        client.drop_collection(collection_id=collection_id, force=True)
    except Exception:
        pass

    created = client.create_collection(
        collection_id=collection_id,
        body=CreateCollectionRequest(
            fields={
                "body": FieldSpec(type="text"),
                "email": FieldSpec(type="keyword"),
            }
        ),
    )
    assert created.collection_id == collection_id

    indexed = client.index(
        collection_id=collection_id,
        body=IndexRequest(
            items=[
                IndexItem(external_id="u1", field="body", value="blue search one"),
                IndexItem(external_id="u1", field="email", value="dup@example.test"),
                IndexItem(external_id="u2", field="body", value="green search two"),
                IndexItem(external_id="u2", field="email", value="dup@example.test"),
            ]
        ),
    )
    assert indexed.indexed == 4

    query = QueryNode.model_validate({"match": {"field": "body", "text": "blue", "op": "or"}})
    search = client.search(
        collection_id=collection_id,
        body=SearchRequest(query=query, limit=10, track_total={"mode": "exact"}),
    )
    assert [hit.external_id for hit in search.hits] == ["u1"], search

    dupes = client.duplicates(
        collection_id=collection_id,
        body=DuplicatesRequest(field="email", min_group_size=2),
    )
    assert dupes.groups and dupes.groups[0].external_ids == ["u1", "u2"], dupes

    stats = client.stats(collection_id=collection_id)
    assert stats.fields["body"].type == "text"

    client.drop_collection(collection_id=collection_id, force=True)
"#;

const LUMEN_TOKEN_PATH: &str = "/var/run/secrets/lumen.axiom.dev/token";
const K8S_TOKEN_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
const TEST_CA_PATH: &str = "/tmp/lumen-test-ca.pem";

#[test]
fn gen_managed_ksa_embeds_the_lumen_token_path_and_ca_path() {
    for (lang, runtime, needles) in [
        (
            "ts",
            "runtime.ts",
            &["const MANAGED_CA_PATH = \"/tmp/lumen-test-ca.pem\";"][..],
        ),
        (
            "py",
            "client.py",
            &[
                "_MANAGED_TOKEN_PATH = \"/var/run/secrets/lumen.axiom.dev/token\"",
                "_MANAGED_CA_PATH = \"/tmp/lumen-test-ca.pem\"",
            ][..],
        ),
        (
            "rust",
            "client.rs",
            &[
                "const MANAGED_TOKEN_PATH: &str = \"/var/run/secrets/lumen.axiom.dev/token\";",
                "const MANAGED_CA_PATH: &str = \"/tmp/lumen-test-ca.pem\";",
            ][..],
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let output = run_generator(
            lumen()
                .args(["spec", "gen", "--lang", lang, "--managed-ksa", "--ca-path"])
                .arg(TEST_CA_PATH)
                .arg("--out")
                .arg(dir.path()),
        );
        assert!(
            output.status.success(),
            "spec gen --lang {lang} --managed-ksa failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(dir.path().join(".openapi-codegen.json").is_file());
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.lines().any(|line| line.starts_with("target:")),
            "{lang}: stdout has no target line\n{stdout}"
        );
        let source = std::fs::read_to_string(dir.path().join(runtime)).unwrap();
        assert!(
            source.contains(LUMEN_TOKEN_PATH),
            "{lang} did not embed the lumen token path"
        );
        assert!(
            source.contains(TEST_CA_PATH),
            "{lang} did not embed the CA path"
        );
        assert!(
            !source.contains(K8S_TOKEN_PATH),
            "{lang} still embeds the Kubernetes service-account token path"
        );
        for needle in needles {
            assert!(source.contains(needle), "{lang}: missing {needle:?}");
        }
    }
}

#[test]
fn gen_managed_ksa_requires_ca_path() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_generator(
        lumen()
            .args(["spec", "gen", "--lang", "py", "--managed-ksa", "--out"])
            .arg(dir.path()),
    );
    assert!(
        !output.status.success(),
        "--managed-ksa without --ca-path must be refused"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("--ca-path"),
        "stderr does not name --ca-path:\n{stderr}"
    );
    assert!(
        !dir.path().join(".openapi-codegen.json").exists(),
        "a refused --managed-ksa run must write no output"
    );

    let dir = tempfile::tempdir().unwrap();
    let output = run_generator(
        lumen()
            .args(["spec", "gen", "--lang", "py", "--ca-path"])
            .arg(TEST_CA_PATH)
            .arg("--out")
            .arg(dir.path()),
    );
    assert!(
        !output.status.success(),
        "--ca-path without --managed-ksa must be refused"
    );
}

#[test]
fn gen_without_managed_ksa_keeps_the_standalone_token_path() {
    for (lang, runtime) in [
        ("ts", "runtime.ts"),
        ("py", "client.py"),
        ("rust", "client.rs"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let output = run_generator(
            lumen()
                .args(["spec", "gen", "--lang", lang, "--out"])
                .arg(dir.path()),
        );
        assert!(
            output.status.success(),
            "spec gen --lang {lang} failed\nstderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let source = std::fs::read_to_string(dir.path().join(runtime)).unwrap();
        assert!(
            source.contains(K8S_TOKEN_PATH),
            "{lang} default output lost the Kubernetes token path"
        );
        assert!(
            !source.contains(LUMEN_TOKEN_PATH),
            "{lang} default output leaked the lumen token path"
        );
    }
}

#[test]
fn gen_managed_ksa_runtime_refuses_http_and_downgrade_in_source() {
    for (lang, runtime, needle) in [
        (
            "py",
            "client.py",
            "_managed_read(_MANAGED_TOKEN_PATH, \"token\")",
        ),
        (
            "rust",
            "client.rs",
            "managed_read(std::path::Path::new(MANAGED_TOKEN_PATH), \"token\")?",
        ),
        ("ts", "runtime.ts", "https:"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let output = run_generator(
            lumen()
                .args(["spec", "gen", "--lang", lang, "--managed-ksa", "--ca-path"])
                .arg(TEST_CA_PATH)
                .arg("--out")
                .arg(dir.path()),
        );
        assert!(
            output.status.success(),
            "spec gen --lang {lang} --managed-ksa failed\nstderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let source = std::fs::read_to_string(dir.path().join(runtime)).unwrap();
        assert!(
            source.contains(needle),
            "{lang}: generated source lacks {needle:?}"
        );
    }
}
// HANDWRITE-END
