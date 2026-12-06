// CODEGEN-BEGIN
// @contract spec-gen-generated-clients-public-api-journey
//! Generated-client delivery gate for Lumen itself.
//!
//! This is intentionally under `tests/`, not only `examples/`:
//! Lumen's own test surface is the release guarantee that generated Python,
//! TypeScript, and Rust clients can drive the public API happy path against a
//! real Lumen server.
//!
//! ## Contracts inherited from the retired EC shells
//!
//! This sentence was the whole of the `// Contract:` comment in an AW-EC shell under
//! `e2e/`, which ran `cargo test -p lumen --test generated_clients_crud_e2e`
//! in a subprocess and asserted the child's exit status. `cargo test -p lumen` already
//! runs this target directly, so the shell added a second, nested run and nothing else.
//! It was deleted on 2026-08-20 with the EC machinery it belonged to, and the sentence
//! is the only thing it held that nothing else did. The line below is prefixed with the
//! EC id the shell was filed under.
//!
//! - `lumen-cli-interface-generated-clients` — lumen spec gen emits Python, TypeScript,
//!   and Rust clients from the offline OpenAPI document.

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use openapi_codegen::{generate, generate_for_target, GenOptions, HttpClient, Lang, TargetProfile};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct LumenServer {
    base_url: String,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<()>,
}

impl LumenServer {
    async fn start() -> Self {
        let engine = Arc::new(lumen::storage::Engine::new());
        let app = lumen::api::router(lumen::api::AppState::open(engine));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind generated-client e2e lumen server");
        let addr: SocketAddr = listener.local_addr().expect("local addr");
        let (tx, rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            service_http::serve(listener, app, async {
                let _ = rx.await;
            })
            .await;
        });
        let server = Self {
            base_url: format!("http://{addr}"),
            shutdown: Some(tx),
            handle,
        };
        server.wait_ready().await;
        server
    }

    async fn wait_ready(&self) {
        let client = reqwest::Client::new();
        let url = format!("{}/collections", self.base_url);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(resp) = client.get(&url).send().await {
                if resp.status().is_success() {
                    return;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "generated-client e2e lumen server did not become ready at {url}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(6), self.handle).await;
    }
}

fn opts(lang: Lang) -> GenOptions {
    GenOptions::new(lang, "", "", "createLumenClient").with_http_client(HttpClient::Fetch)
}

fn unique_temp_dir(label: &str) -> PathBuf {
    let serial = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "lumen-generated-client-crud-{label}-{}-{nanos}-{serial}",
        std::process::id()
    ))
}

fn write_output(dir: &Path, lang: Lang) {
    write_output_for_spec(dir, lang, &lumen::spec::openapi_json());
}

fn write_output_for_spec(dir: &Path, lang: Lang, spec: &str) {
    let options = opts(lang);
    let legacy = generate(spec, &options).expect("original generated client");
    let target = TargetProfile::from_id(match lang {
        Lang::Py => "python-3.11",
        Lang::Ts => "typescript-5.0",
        Lang::Rust => "rust-2021",
    })
    .expect("existing legacy generation target");
    let output = generate_for_target(spec, &options, target)
        .expect("same client with an explicit requirements manifest");
    // Continue testing the original untargeted clients. The explicit target
    // supplies a separately emitted toolchain contract, not replacement code.
    assert_eq!(
        legacy
            .files
            .iter()
            .map(|file| &file.rel_path)
            .collect::<Vec<_>>(),
        output
            .files
            .iter()
            .map(|file| &file.rel_path)
            .collect::<Vec<_>>(),
        "toolchain reference must describe the same generated language files"
    );
    legacy
        .write_to_dir(dir)
        .expect("write original client bytes");
    output
        .write_to_dir(&dir.join(".toolchain"))
        .expect("write separate explicit target toolchain reference");
    for file in &legacy.files {
        assert_eq!(
            fs::read(dir.join(&file.rel_path)).unwrap(),
            file.contents.as_bytes(),
            "toolchain materialization must not overwrite the original client"
        );
    }
}

#[test]
fn explicit_toolchain_reference_preserves_untargeted_fixture_bytes() {
    let spec = r#"{"openapi":"3.0.3","info":{"title":"isolated fixture","version":"1.0.0"},"paths":{},"components":{"schemas":{"Entry":{"type":"object","properties":{"name":{"type":"string"}}}}}}"#;
    for (lang, target) in [
        (Lang::Py, "python-3.11"),
        (Lang::Ts, "typescript-5.0"),
        (Lang::Rust, "rust-2021"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        write_output_for_spec(dir.path(), lang, spec);
        assert!(
            !dir.path().join(".openapi-codegen.json").exists(),
            "legacy output must remain untargeted"
        );
        let manifest: serde_json::Value = serde_json::from_slice(
            &fs::read(dir.path().join(".toolchain/.openapi-codegen.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(manifest["target"], target);
        let original = generate(spec, &opts(lang)).unwrap();
        for file in original.files {
            assert_eq!(
                fs::read(dir.path().join(file.rel_path)).unwrap(),
                file.contents.as_bytes()
            );
        }
    }
}

fn require_command(binary: &str) {
    let output = Command::new(binary)
        .arg("--version")
        .output()
        .unwrap_or_else(|error| panic!("required generated-client tool {binary}: {error}"));
    assert!(
        output.status.success(),
        "required generated-client tool {binary} failed"
    );
}

fn client_receipt(language: &str, dir: &Path, output: &std::process::Output) {
    use sha2::{Digest, Sha256};
    assert!(output.status.success());
    let Some(destination) = std::env::var_os("LUMEN_GENERATED_CLIENT_RECEIPTS") else {
        return;
    };
    let manifest: serde_json::Value = serde_json::from_slice(
        &fs::read(dir.join(".toolchain/.openapi-codegen.json"))
            .expect("generated toolchain reference manifest"),
    )
    .expect("valid generated client manifest");
    let receipt = serde_json::json!({
        "schema": "LUMEN_GENERATED_CLIENT_CRUD_V1", "language": language,
        "manifest": manifest, "exit_code": output.status.code(),
        "generation_mode": "legacy_untargeted",
        "requirements_source": "separate_existing_explicit_target_reference",
        "stdout_sha256": format!("{:x}", Sha256::digest(&output.stdout)),
        "stderr_sha256": format!("{:x}", Sha256::digest(&output.stderr)),
        "checks": ["list_empty", "create", "index_three", "search_two_ordered",
            "stats_three", "delete_one", "search_one", "drop", "list_empty_final"],
        "result": "pass"
    });
    let path = PathBuf::from(destination).join(format!("{language}.json"));
    let file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .expect("one fresh receipt per generated language");
    serde_json::to_writer(file, &receipt).expect("persist generated client execution receipt");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_python_typescript_and_rust_clients_run_crud_happypath() {
    let server = LumenServer::start().await;
    generated_python_client_runs_crud_happypath(&server.base_url);
    generated_typescript_client_runs_crud_happypath(&server.base_url);
    generated_rust_client_runs_crud_happypath(&server.base_url);
    server.shutdown().await;
}

fn generated_python_client_runs_crud_happypath(base_url: &str) {
    let dir = unique_temp_dir("py");
    let pkg = dir.join("generated_api");
    write_output(&pkg, Lang::Py);
    let script = format!(
        r#"
import sys
sys.path.insert(0, {dir:?})
from generated_api import (
    Client,
    CreateCollectionRequest,
    FieldSpec,
    IndexItem,
    IndexRequest,
    QueryNode,
    QueryNodeTerm,
    SearchRequest,
    TermQuery,
)
with Client({base_url:?}) as client:
    assert client.list_collections() == []
    created = client.create_collection(
        collection_id="users",
        body=CreateCollectionRequest(fields={{"email": FieldSpec(type="keyword")}}),
    )
    assert created.collection_id == "users", created
    indexed = client.index(
        collection_id="users",
        body=IndexRequest(items=[
            IndexItem(external_id="u1", field="email", value="a@x.com"),
            IndexItem(external_id="u2", field="email", value="a@x.com"),
            IndexItem(external_id="u3", field="email", value="b@y.com"),
        ]),
    )
    assert indexed.indexed == 3, indexed
    query = QueryNode(root=QueryNodeTerm(term=TermQuery(field="email", value="a@x.com")))
    found = client.search(collection_id="users", body=SearchRequest(query=query, limit=10))
    assert found.total == 2, found
    assert [hit.external_id for hit in found.hits] == ["u1", "u2"], found.hits
    stats = client.stats(collection_id="users")
    assert stats.documents_indexed == 3, stats
    client.delete_external_id(collection_id="users", external_id="u1", field="email")
    after_delete = client.search(collection_id="users", body=SearchRequest(query=query, limit=10))
    assert after_delete.total == 1, after_delete
    assert [hit.external_id for hit in after_delete.hits] == ["u2"], after_delete.hits
    client.drop_collection(collection_id="users", force=True)
    assert client.list_collections() == []
"#,
        dir = dir.display().to_string(),
        base_url = base_url,
    );
    let output = super::spec_gen_e2e::run_generated_python(
        &pkg.join(".toolchain"),
        &["-c", &script],
        None,
        &[],
    )
    .expect("run generated Python client CRUD e2e");
    assert!(
        output.status.success(),
        "generated Python client CRUD e2e failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    client_receipt("python", &pkg, &output);
    let _ = fs::remove_dir_all(&dir);
}

fn generated_typescript_client_runs_crud_happypath(base_url: &str) {
    require_command("node");
    require_command("tsc");

    let dir = unique_temp_dir("ts");
    write_output(&dir, Lang::Ts);
    fs::write(
        dir.join("smoke.ts"),
        format!(
            r#"
declare const process: {{ argv: string[]; exit(code?: number): never }};
import {{ createLumenClient }} from "./client";

async function main() {{
  const client = createLumenClient({{
    baseUrl: {base_url:?},
    transport: {{ targetConcurrency: 128, maxInFlightPerOrigin: 128, poolTimeoutMs: 5000 }},
  }});
  const initial = await client.listCollections();
  if (!Array.isArray(initial) || initial.length !== 0) {{
    throw new Error(`unexpected initial collections payload: ${{JSON.stringify(initial)}}`);
  }}
  const created = await client.createCollection({{
    path: {{ collection_id: "users" }},
    body: {{ fields: {{ email: {{ type: "keyword" }} }} }},
  }});
  if (created.collection_id !== "users") {{
    throw new Error(`unexpected create response: ${{JSON.stringify(created)}}`);
  }}
  const indexed = await client.index({{
    path: {{ collection_id: "users" }},
    body: {{
      items: [
        {{ external_id: "u1", field: "email", value: "a@x.com" }},
        {{ external_id: "u2", field: "email", value: "a@x.com" }},
        {{ external_id: "u3", field: "email", value: "b@y.com" }},
      ],
    }},
  }});
  if (indexed.indexed !== 3) {{
    throw new Error(`unexpected index response: ${{JSON.stringify(indexed)}}`);
  }}
  const query = {{ term: {{ field: "email", value: "a@x.com" }} }};
  const found = await client.search({{
    path: {{ collection_id: "users" }},
    body: {{ query, limit: 10 }},
  }});
  if (found.total !== 2 || found.hits.map((hit) => hit.external_id).join(",") !== "u1,u2") {{
    throw new Error(`unexpected search response: ${{JSON.stringify(found)}}`);
  }}
  const stats = await client.stats({{ path: {{ collection_id: "users" }} }});
  if (stats.documents_indexed !== 3) {{
    throw new Error(`unexpected stats response: ${{JSON.stringify(stats)}}`);
  }}
  await client.deleteExternalId({{
    path: {{ collection_id: "users", external_id: "u1" }},
    query: {{ field: "email" }},
  }});
  const afterDelete = await client.search({{
    path: {{ collection_id: "users" }},
    body: {{ query, limit: 10 }},
  }});
  if (afterDelete.total !== 1 || afterDelete.hits.map((hit) => hit.external_id).join(",") !== "u2") {{
    throw new Error(`unexpected search-after-delete response: ${{JSON.stringify(afterDelete)}}`);
  }}
  await client.dropCollection({{
    path: {{ collection_id: "users" }},
    query: {{ force: true }},
  }});
  const finalCollections = await client.listCollections();
  if (finalCollections.length !== 0) {{
    throw new Error(`unexpected final collections payload: ${{JSON.stringify(finalCollections)}}`);
  }}
}}

main().catch((err) => {{
  console.error(err);
  process.exit(1);
}});
"#,
            base_url = base_url,
        ),
    )
    .expect("write TypeScript CRUD e2e");
    let dist = dir.join("dist");
    let tsc = Command::new("tsc")
        .current_dir(&dir)
        .args([
            "--target",
            "ES2022",
            "--module",
            "commonjs",
            "--lib",
            "ES2022,DOM",
            "--skipLibCheck",
            "--outDir",
            dist.to_str().unwrap(),
            "runtime.ts",
            "types.ts",
            "client.ts",
            "smoke.ts",
        ])
        .output()
        .expect("run tsc for generated TypeScript client CRUD e2e");
    assert!(
        tsc.status.success(),
        "generated TypeScript compile failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&tsc.stdout),
        String::from_utf8_lossy(&tsc.stderr)
    );
    let node = Command::new("node")
        .arg(dist.join("smoke.js"))
        .output()
        .expect("run generated TypeScript client CRUD e2e");
    assert!(
        node.status.success(),
        "generated TypeScript client CRUD e2e failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&node.stdout),
        String::from_utf8_lossy(&node.stderr)
    );
    client_receipt("typescript", &dir, &node);
    let _ = fs::remove_dir_all(&dir);
}

fn generated_rust_client_runs_crud_happypath(base_url: &str) {
    require_command("cargo");

    let dir = unique_temp_dir("rs");
    let src = dir.join("src");
    write_output(&src, Lang::Rust);
    fs::write(
        dir.join("Cargo.toml"),
        r#"[package]
name = "generated-lumen-rust-client-smoke"
version = "0.0.0"
edition = "2021"

[dependencies]
reqwest = { version = "0.12", default-features = false, features = ["blocking", "json", "rustls-tls-native-roots"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
"#,
    )
    .expect("write generated Rust CRUD e2e Cargo.toml");
    fs::write(
        src.join("main.rs"),
        format!(
            r#"
mod client;
mod models;

use std::collections::HashMap;

fn main() -> Result<(), Box<dyn std::error::Error>> {{
    let client = client::Client::new({base_url:?});
    assert!(client.list_collections()?.is_empty());

    let mut fields = HashMap::new();
    fields.insert(
        "email".to_string(),
        models::FieldSpec {{
            analyzer: None,
            backend: None,
            dim: None,
            facetable: Some(false),
            metric: None,
            multi: None,
            precision: None,
            quantize: None,
            scale: None,
            type_: models::FieldType::Keyword,
        }},
    );
    let created = client.create_collection(
        "users".to_string(),
        models::CreateCollectionRequest {{ fields }},
    )?;
    assert_eq!(created.collection_id, "users");

    let indexed = client.index(
        "users".to_string(),
        models::IndexRequest {{
            items: vec![
                models::IndexItem {{ external_id: "u1".to_string(), field: "email".to_string(), value: serde_json::json!("a@x.com"), version: None }},
                models::IndexItem {{ external_id: "u2".to_string(), field: "email".to_string(), value: serde_json::json!("a@x.com"), version: None }},
                models::IndexItem {{ external_id: "u3".to_string(), field: "email".to_string(), value: serde_json::json!("b@y.com"), version: None }},
            ],
            request_id: None,
        }},
    )?;
    assert_eq!(indexed.indexed, 3);

    let query: models::QueryNode = serde_json::from_value(serde_json::json!({{"term": {{"field": "email", "value": "a@x.com"}}}}))?;
    let found = client.search(
        "users".to_string(),
        models::SearchRequest {{
            collapse: None,
            offset: Some(0),
            cursor: None,
            limit: Some(10),
            query: Some(query.clone()),
            routing_key: None,
            scoring: None,
            filter: None,
            sort: None,
            track_total: None,
        }},
    )?;
    assert_eq!(found.total, 2);
    assert_eq!(
        found.hits.iter().map(|hit| hit.external_id.as_str()).collect::<Vec<_>>(),
        vec!["u1", "u2"]
    );

    let stats = client.stats("users".to_string())?;
    assert_eq!(stats.documents_indexed, 3);

    client.delete_external_id("users".to_string(), "u1".to_string(), Some("email".to_string()))?;
    let after_delete = client.search(
        "users".to_string(),
        models::SearchRequest {{
            collapse: None,
            offset: Some(0),
            cursor: None,
            limit: Some(10),
            query: Some(query),
            routing_key: None,
            scoring: None,
            filter: None,
            sort: None,
            track_total: None,
        }},
    )?;
    assert_eq!(after_delete.total, 1);
    assert_eq!(
        after_delete.hits.iter().map(|hit| hit.external_id.as_str()).collect::<Vec<_>>(),
        vec!["u2"]
    );

    client.drop_collection("users".to_string(), Some(true))?;
    assert!(client.list_collections()?.is_empty());
    Ok(())
}}
"#,
            base_url = base_url,
        ),
    )
    .expect("write generated Rust CRUD e2e main");
    let output = Command::new("cargo")
        .arg("run")
        .arg("--quiet")
        .current_dir(&dir)
        .output()
        .expect("run generated Rust client CRUD e2e");
    assert!(
        output.status.success(),
        "generated Rust client CRUD e2e failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    client_receipt("rust", &src, &output);
    let _ = fs::remove_dir_all(&dir);
}
// CODEGEN-END

/// The gate fails, instead of returning, when a generated-client toolchain is missing.
#[test]
#[should_panic(expected = "required generated-client tool")]
fn require_command_fails_when_a_tool_is_missing() {
    require_command("lumen-no-such-tool-xyz");
}

// Retry class gate (faberline/lumen#533). The generated clients must carry the
// `x-retry-class` of every operation and apply it: a safe read is retried, a
// write is retried only with an `Idempotency-Key`, a non-retryable call is sent once.

/// One operation per retry class. The generators read it; no network is used.
const RETRY_FIXTURE_SPEC: &str = r#"{"openapi":"3.1.0","info":{"title":"retry","version":"1"},"paths":{"/read":{"get":{"operationId":"readThing","x-retry-class":"safe-read","responses":{"200":{"description":"ok","content":{"application/json":{"schema":{"type":"boolean"}}}}}}},"/write":{"post":{"operationId":"writeThing","x-retry-class":"idempotency-key","responses":{"200":{"description":"ok","content":{"application/json":{"schema":{"type":"boolean"}}}}}}},"/mutate":{"delete":{"operationId":"mutateThing","x-retry-class":"non-retryable","responses":{"200":{"description":"ok","content":{"application/json":{"schema":{"type":"boolean"}}}}}}}}}"#;

/// Counts the `x-retry-class` values of the Lumen OpenAPI document: (safe-read, idempotency-key, non-retryable).
fn retry_class_counts() -> (usize, usize, usize) {
    let doc: serde_json::Value =
        serde_json::from_str(&lumen::spec::openapi_json()).expect("parse Lumen OpenAPI document");
    let (mut safe, mut key, mut non) = (0usize, 0usize, 0usize);
    for item in doc["paths"].as_object().expect("paths object").values() {
        for op in item.as_object().expect("path item object").values() {
            match op.get("x-retry-class").and_then(|class| class.as_str()) {
                Some("safe-read") => safe += 1,
                Some("idempotency-key") => key += 1,
                Some("non-retryable") => non += 1,
                Some(other) => panic!("unknown x-retry-class {other}"),
                None => {}
            }
        }
    }
    assert!(
        safe + key + non >= 35,
        "expected 35 or more classified operations, found {}",
        safe + key + non
    );
    assert!(
        safe > 0 && non > 0,
        "the count must not pass on an empty classification"
    );
    (safe, key, non)
}

/// All generated files of one language, joined.
fn generated_text(lang: Lang, spec: &str) -> String {
    generate(spec, &opts(lang))
        .expect("generate client")
        .files
        .iter()
        .map(|file| file.contents.to_string())
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn generated_clients_expose_the_retry_class_of_every_operation() {
    let spec = lumen::spec::openapi_json();
    let (safe, key, non) = retry_class_counts();

    let ts = generated_text(Lang::Ts, &spec);
    assert_eq!(
        ts.matches(r#"retryClass: "safe-read""#).count(),
        safe,
        "TypeScript safe-read"
    );
    assert_eq!(
        ts.matches(r#"retryClass: "idempotency-key""#).count(),
        key,
        "TypeScript idempotency-key"
    );
    assert_eq!(
        ts.matches(r#"retryClass: "non-retryable""#).count(),
        non,
        "TypeScript non-retryable"
    );

    // Two generated clients (Client and AsyncClient), so each operation appears twice.
    let py = generated_text(Lang::Py, &spec);
    assert_eq!(
        py.matches(r#"_retry_attempts(self._retry, "safe-read""#)
            .count(),
        2 * safe,
        "Python safe-read"
    );
    assert_eq!(
        py.matches(r#"_retry_attempts(self._retry, "idempotency-key""#)
            .count(),
        2 * key,
        "Python idempotency-key"
    );
    assert_eq!(
        py.matches(r#"_retry_attempts(self._retry, "non-retryable""#)
            .count(),
        2 * non,
        "Python non-retryable"
    );

    let rs = generated_text(Lang::Rust, &spec);
    assert_eq!(
        rs.matches("_RETRY_CLASS: RetryClass = RetryClass::SafeRead;")
            .count(),
        safe,
        "Rust SafeRead"
    );
    assert_eq!(
        rs.matches("_RETRY_CLASS: RetryClass = RetryClass::IdempotencyKey;")
            .count(),
        key,
        "Rust IdempotencyKey"
    );
    assert_eq!(
        rs.matches("_RETRY_CLASS: RetryClass = RetryClass::NonRetryable;")
            .count(),
        non,
        "Rust NonRetryable"
    );

    // Negative control: reclassify every safe read as non-retryable. The TypeScript
    // output must follow the spec, so the test reads the class and not a constant.
    let changed = spec.replace(
        "\"x-retry-class\": \"safe-read\"",
        "\"x-retry-class\": \"non-retryable\"",
    );
    let ts_changed = generated_text(Lang::Ts, &changed);
    assert_eq!(
        ts_changed.matches(r#"retryClass: "safe-read""#).count(),
        0,
        "negative control: no safe-read left"
    );
    assert_eq!(
        ts_changed.matches(r#"retryClass: "non-retryable""#).count(),
        safe + non,
        "negative control: reclassified reads must be non-retryable"
    );
}

/// A mock that answers the scripted status for each hit, then 200.
struct RetryMockState {
    hits: std::sync::atomic::AtomicUsize,
    keyed: std::sync::atomic::AtomicUsize,
    script: Vec<u16>,
}

async fn retry_mock_answer(
    axum::extract::State(state): axum::extract::State<Arc<RetryMockState>>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let n = state.hits.fetch_add(1, Ordering::SeqCst);
    if headers
        .get("idempotency-key")
        .is_some_and(|value| !value.is_empty())
    {
        state.keyed.fetch_add(1, Ordering::SeqCst);
    }
    let status = axum::http::StatusCode::from_u16(state.script.get(n).copied().unwrap_or(200))
        .expect("valid scripted status");
    let body = if status.is_success() {
        "true"
    } else {
        r#"{"error":"unavailable","message":"scripted"}"#
    };
    (
        status,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

struct RetryMock {
    base_url: String,
    state: Arc<RetryMockState>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<()>,
}

impl RetryMock {
    async fn start(script: Vec<u16>) -> Self {
        let state = Arc::new(RetryMockState {
            hits: std::sync::atomic::AtomicUsize::new(0),
            keyed: std::sync::atomic::AtomicUsize::new(0),
            script,
        });
        let app = axum::Router::new()
            .fallback(retry_mock_answer)
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind retry mock");
        let addr: SocketAddr = listener.local_addr().expect("retry mock address");
        let (tx, rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            service_http::serve(listener, app, async {
                let _ = rx.await;
            })
            .await;
        });
        // A connect does not send HTTP, so no scripted answer is used up.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::net::TcpStream::connect(addr).await.is_err() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "retry mock did not start at {addr}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Self {
            base_url: format!("http://{addr}"),
            state,
            shutdown: Some(tx),
            handle,
        }
    }

    fn hits(&self) -> usize {
        self.state.hits.load(Ordering::SeqCst)
    }

    fn keyed(&self) -> usize {
        self.state.keyed.load(Ordering::SeqCst)
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(6), self.handle).await;
    }
}

struct RetryScenario {
    name: &'static str,
    operation: &'static str,
    script: &'static [u16],
    keyed: bool,
    expect_ok: bool,
    hits: usize,
    keyed_hits: usize,
}

const RETRY_SCENARIOS: [RetryScenario; 5] = [
    RetryScenario {
        name: "read",
        operation: "read",
        script: &[503, 503],
        keyed: false,
        expect_ok: true,
        hits: 3,
        keyed_hits: 0,
    },
    RetryScenario {
        name: "read_exhausted",
        operation: "read",
        script: &[503, 503, 503],
        keyed: false,
        expect_ok: false,
        hits: 3,
        keyed_hits: 0,
    },
    // core v0.6.3 creates a default Idempotency-Key, so the write is retried (lumen#538)
    RetryScenario {
        name: "unkeyed_write",
        operation: "write",
        script: &[503, 503],
        keyed: false,
        expect_ok: true,
        hits: 3,
        keyed_hits: 3,
    },
    RetryScenario {
        name: "keyed_write",
        operation: "write",
        script: &[503, 503],
        keyed: true,
        expect_ok: true,
        hits: 3,
        keyed_hits: 3,
    },
    RetryScenario {
        name: "mutate",
        operation: "mutate",
        script: &[503, 503],
        keyed: true,
        expect_ok: false,
        hits: 1,
        keyed_hits: 1,
    },
];

const RETRY_TS_SMOKE: &str = r#"
declare const process: { argv: string[]; exit(code?: number): never };
import { createLumenClient } from "./client";

async function main() {
  const baseUrl = process.argv[2];
  const scenario = process.argv[3];
  const keyed = scenario === "keyed_write" || scenario === "mutate";
  const expectOk = scenario === "read" || scenario === "unkeyed_write" || scenario === "keyed_write";
  const config: any = { baseUrl, retry: { maxAttempts: 3, delayMs: () => 0 } };
  if (keyed) {
    config.headers = { "Idempotency-Key": "k1" };
  }
  const client = createLumenClient(config);
  const call = scenario.startsWith("read")
    ? () => client.readThing()
    : scenario.endsWith("write")
      ? () => client.writeThing()
      : () => client.mutateThing();
  let ok = false;
  try {
    const value = await call();
    ok = value === true;
  } catch (err) {
    ok = false;
  }
  if (ok !== expectOk) {
    console.error(`scenario ${scenario}: resolved=${ok}, expected ${expectOk}`);
    process.exit(1);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_typescript_client_retries_by_retry_class() {
    require_command("node");
    require_command("tsc");

    let dir = unique_temp_dir("ts-retry");
    write_output_for_spec(&dir, Lang::Ts, RETRY_FIXTURE_SPEC);
    fs::write(dir.join("retry_smoke.ts"), RETRY_TS_SMOKE).expect("write TypeScript retry smoke");
    let dist = dir.join("dist");
    let tsc = Command::new("tsc")
        .current_dir(&dir)
        .args([
            "--target",
            "ES2022",
            "--module",
            "commonjs",
            "--lib",
            "ES2022,DOM",
            "--skipLibCheck",
            "--outDir",
            dist.to_str().unwrap(),
            "runtime.ts",
            "types.ts",
            "client.ts",
            "retry_smoke.ts",
        ])
        .output()
        .expect("run tsc for generated TypeScript retry smoke");
    assert!(
        tsc.status.success(),
        "generated TypeScript retry compile failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&tsc.stdout),
        String::from_utf8_lossy(&tsc.stderr)
    );

    for scenario in &RETRY_SCENARIOS {
        let mock = RetryMock::start(scenario.script.to_vec()).await;
        let node = Command::new("node")
            .arg(dist.join("retry_smoke.js"))
            .arg(&mock.base_url)
            .arg(scenario.name)
            .output()
            .expect("run generated TypeScript retry smoke");
        assert!(
            node.status.success(),
            "TypeScript retry scenario {} failed\nstdout:\n{}\nstderr:\n{}",
            scenario.name,
            String::from_utf8_lossy(&node.stdout),
            String::from_utf8_lossy(&node.stderr)
        );
        assert_eq!(
            mock.hits(),
            scenario.hits,
            "TypeScript {}: hits",
            scenario.name
        );
        assert_eq!(
            mock.keyed(),
            scenario.keyed_hits,
            "TypeScript {}: keyed hits",
            scenario.name
        );
        mock.shutdown().await;
    }
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_python_client_retries_by_retry_class() {
    let dir = unique_temp_dir("py-retry");
    let pkg = dir.join("generated_api");
    write_output_for_spec(&pkg, Lang::Py, RETRY_FIXTURE_SPEC);
    let py_bool = |value: bool| if value { "True" } else { "False" };

    for scenario in &RETRY_SCENARIOS {
        let mock = RetryMock::start(scenario.script.to_vec()).await;
        let method = match scenario.operation {
            "read" => "read_thing",
            "write" => "write_thing",
            _ => "mutate_thing",
        };
        let script = format!(
            r#"
import sys
sys.path.insert(0, {dir:?})
from generated_api import Client
from generated_api.client import RetryPolicy
kwargs = {{}}
if {keyed}:
    kwargs["default_headers"] = {{"Idempotency-Key": "k1"}}
client = Client({base:?}, retry=RetryPolicy(max_attempts=3, delay=lambda attempt: 0.0), **kwargs)
try:
    value = client.{method}()
    ok = value is True
except Exception:
    ok = False
if ok != {expect}:
    raise SystemExit(1)
"#,
            dir = dir.display().to_string(),
            keyed = py_bool(scenario.keyed),
            base = mock.base_url,
            method = method,
            expect = py_bool(scenario.expect_ok),
        );
        let output = super::spec_gen_e2e::run_generated_python(
            &pkg.join(".toolchain"),
            &["-c", &script],
            None,
            &[],
        )
        .expect("run generated Python retry smoke");
        assert!(
            output.status.success(),
            "Python retry scenario {} failed\nstdout:\n{}\nstderr:\n{}",
            scenario.name,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(mock.hits(), scenario.hits, "Python {}: hits", scenario.name);
        assert_eq!(
            mock.keyed(),
            scenario.keyed_hits,
            "Python {}: keyed hits",
            scenario.name
        );
        mock.shutdown().await;
    }
    let _ = fs::remove_dir_all(&dir);
}

const RETRY_RUST_CARGO_TOML: &str = r#"[package]
name = "generated-lumen-rust-retry-smoke"
version = "0.0.0"
edition = "2021"

[dependencies]
reqwest = { version = "0.12", default-features = false, features = ["blocking", "json", "rustls-tls-native-roots"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
"#;

/// The Rust client has no per-call header, so no keyed write is run here (see issue #533).
/// The scenario unkeyed_write runs because core v0.6.3 creates a default key.
const RETRY_RUST_MAIN: &str = r#"
mod client;
mod models;

use std::time::Duration;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let base_url = args[1].clone();
    let scenario = args[2].as_str();
    let policy = client::TransportPolicy {
        retry: Some(client::RetryPolicy {
            max_attempts: 3,
            delay: |_| Duration::ZERO,
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            jitter: 0.0,
            ..client::RetryPolicy::default()
        }),
        ..client::TransportPolicy::default()
    };
    let client = client::Client::with_policy(base_url, policy);
    let ok = match scenario {
        "read" | "read_exhausted" => client.read_thing().is_ok(),
        "unkeyed_write" => client.write_thing().is_ok(),
        "mutate" => client.mutate_thing().is_ok(),
        other => {
            eprintln!("unknown scenario {other}");
            std::process::exit(2);
        }
    };
    let expect_ok = scenario == "read" || scenario == "unkeyed_write";
    if ok != expect_ok {
        eprintln!("scenario {scenario}: ok={ok}, expected {expect_ok}");
        std::process::exit(1);
    }
}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_rust_client_retries_by_retry_class() {
    require_command("cargo");

    let dir = unique_temp_dir("rs-retry");
    let src = dir.join("src");
    write_output_for_spec(&src, Lang::Rust, RETRY_FIXTURE_SPEC);
    fs::write(dir.join("Cargo.toml"), RETRY_RUST_CARGO_TOML).expect("write Rust retry Cargo.toml");
    fs::write(src.join("main.rs"), RETRY_RUST_MAIN).expect("write Rust retry main");
    let build = Command::new("cargo")
        .arg("build")
        .arg("--quiet")
        .current_dir(&dir)
        .output()
        .expect("build generated Rust retry smoke");
    assert!(
        build.status.success(),
        "generated Rust retry build failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&build.stdout),
        String::from_utf8_lossy(&build.stderr)
    );
    let binary = dir.join("target/debug/generated-lumen-rust-retry-smoke");

    for scenario in RETRY_SCENARIOS
        .iter()
        .filter(|scenario| scenario.name != "keyed_write")
    {
        let mock = RetryMock::start(scenario.script.to_vec()).await;
        let run = Command::new(&binary)
            .arg(&mock.base_url)
            .arg(scenario.name)
            .output()
            .expect("run generated Rust retry smoke");
        assert!(
            run.status.success(),
            "Rust retry scenario {} failed\nstdout:\n{}\nstderr:\n{}",
            scenario.name,
            String::from_utf8_lossy(&run.stdout),
            String::from_utf8_lossy(&run.stderr)
        );
        assert_eq!(mock.hits(), scenario.hits, "Rust {}: hits", scenario.name);
        if scenario.name == "unkeyed_write" {
            assert_eq!(
                mock.keyed(),
                scenario.keyed_hits,
                "Rust unkeyed_write: keyed hits"
            );
        }
        mock.shutdown().await;
    }
    let _ = fs::remove_dir_all(&dir);
}

/// A TCP server that accepts connections and never answers. Every call against it
/// can only end by a deadline or a cancel. `closed` counts sockets the client closed.
struct StallServer {
    addr: SocketAddr,
    closed: Arc<std::sync::atomic::AtomicUsize>,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
    handle: tokio::task::JoinHandle<()>,
}

impl StallServer {
    async fn start() -> Self {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stall server");
        let addr = listener.local_addr().expect("stall server address");
        let closed = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let (closed_in, accepted_in) = (closed.clone(), accepted.clone());
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                accepted_in.fetch_add(1, Ordering::SeqCst);
                let closed = closed_in.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => {
                                closed.fetch_add(1, Ordering::SeqCst);
                                return;
                            }
                            Ok(_) => {}
                        }
                    }
                });
            }
        });
        Self {
            addr,
            closed,
            accepted,
            handle,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn wait_closed(&self, n: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let closed = self.closed.load(Ordering::SeqCst);
            if closed >= n {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "stall server saw {closed} closed socket(s), expected {n}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn shutdown(self) {
        self.handle.abort();
    }
}

/// Polls the stall server while a child run is still going. Returns true only when the
/// child closed `expected` more sockets while it was still running. A socket that
/// closes at process exit does not count: the finished check is read first.
fn wait_closed_while_running<T>(
    stall: &StallServer,
    runner: &std::thread::JoinHandle<T>,
    before: usize,
    expected: usize,
) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(300);
    loop {
        let finished = runner.is_finished();
        if stall.closed.load(Ordering::SeqCst) >= before + expected {
            return !finished;
        }
        if finished || std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn generated_python_deadline_and_cancel(stall: &StallServer) {
    let dir = unique_temp_dir("py-cancel");
    let pkg = dir.join("generated_api");
    write_output(&pkg, Lang::Py);
    let script = format!(
        r#"
import asyncio
import signal
import sys
import time
sys.path.insert(0, {dir:?})
from generated_api import Client, AsyncClient
from generated_api.client import DeadlineExceededError, CancelledError

signal.alarm(60)
BASE = {base:?}

def fail(message):
    print(message, file=sys.stderr)
    sys.exit(1)

def check_sync_deadline():
    client = Client(BASE)
    started = time.monotonic()
    try:
        client.list_collections(timeout=0.3)
        fail("python sync deadline: call returned without an error")
    except DeadlineExceededError as error:
        if error.timeout != 0.3:
            fail("python sync deadline: timeout is " + str(error.timeout))
    if time.monotonic() - started >= 3:
        fail("python sync deadline: returned after 3 s")

async def check_async():
    async with AsyncClient(BASE) as c:
        started = time.monotonic()
        try:
            await c.list_collections(timeout=0.3)
            fail("python async deadline: call returned without an error")
        except DeadlineExceededError:
            pass
        if time.monotonic() - started >= 3:
            fail("python async deadline: returned after 3 s")

        loop = asyncio.get_running_loop()
        event = asyncio.Event()
        loop.call_later(0.3, event.set)
        started = time.monotonic()
        try:
            await c.list_collections(cancel_event=event)
            fail("python async cancel: call returned without an error")
        except CancelledError:
            pass
        if time.monotonic() - started >= 3:
            fail("python async cancel: returned after 3 s")

        preset = asyncio.Event()
        preset.set()
        try:
            await c.list_collections(cancel_event=preset)
            fail("python pre-set cancel: call returned without an error")
        except CancelledError:
            pass

async def main():
    check_sync_deadline()
    await check_async()

asyncio.run(main())
time.sleep(2)
print("python deadline and cancel ok")
"#,
        dir = dir.display().to_string(),
        base = stall.base_url(),
    );
    let before = stall.closed.load(Ordering::SeqCst);
    let toolchain = pkg.join(".toolchain");
    let runner = std::thread::spawn(move || {
        super::spec_gen_e2e::run_generated_python(&toolchain, &["-c", &script], None, &[])
    });
    // Two sockets are closed by the client while it runs: the sync deadline and the
    // async deadline. The stall server accepted two connections for the three Python calls.
    let alive = wait_closed_while_running(stall, &runner, before, 2);
    let output = runner
        .join()
        .expect("python runner thread")
        .expect("run generated Python deadline and cancel e2e");
    assert!(
        output.status.success(),
        "generated Python deadline and cancel e2e failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        alive,
        "python deadline and cancel: fewer than 3 sockets closed while the client was still running; the stall server saw {} accepted",
        stall.accepted.load(Ordering::SeqCst)
    );
    let _ = fs::remove_dir_all(&dir);
}

fn generated_typescript_deadline_and_cancel(stall: &StallServer) {
    require_command("node");
    require_command("tsc");

    let dir = unique_temp_dir("ts-cancel");
    write_output(&dir, Lang::Ts);
    fs::write(
        dir.join("smoke_cancel.ts"),
        r##"
declare const process: { env: Record<string, string | undefined>; exit(code?: number): never };
import { createLumenClient } from "./client";
import { CancelledError, DeadlineExceededError } from "./runtime";

function fail(message: string): never {
  console.error(message);
  process.exit(1);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main() {
  const baseUrl = process.env.STALL_BASE_URL;
  if (!baseUrl) fail("STALL_BASE_URL is not set");
  const client = createLumenClient({
    baseUrl,
    transport: { targetConcurrency: 8, maxInFlightPerOrigin: 8, poolTimeoutMs: 5000 },
  });

  let started = Date.now();
  try {
    await client.listCollections({ timeoutMs: 300 });
    fail("typescript deadline: call returned without an error");
  } catch (error) {
    if (!(error instanceof DeadlineExceededError)) fail("typescript deadline: unexpected " + String(error));
    if (error.timeoutMs !== 300) fail("typescript deadline: timeoutMs is " + String(error.timeoutMs));
  }
  if (Date.now() - started >= 3000) fail("typescript deadline: returned after 3 s");

  const ac = new AbortController();
  setTimeout(() => ac.abort(), 300);
  started = Date.now();
  try {
    await client.listCollections({ signal: ac.signal });
    fail("typescript abort: call returned without an error");
  } catch (error) {
    if (!(error instanceof CancelledError)) fail("typescript abort: unexpected " + String(error));
  }
  if (Date.now() - started >= 3000) fail("typescript abort: returned after 3 s");

  try {
    await client.listCollections({ signal: AbortSignal.abort() });
    fail("typescript pre-aborted signal: call returned without an error");
  } catch (error) {
    if (!(error instanceof CancelledError)) fail("typescript pre-aborted signal: unexpected " + String(error));
  }

  await sleep(2000);
  console.log("typescript deadline and cancel ok");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
"##,
    )
    .expect("write TypeScript deadline and cancel e2e");
    let dist = dir.join("dist");
    let tsc = Command::new("tsc")
        .current_dir(&dir)
        .args([
            "--target",
            "ES2022",
            "--module",
            "commonjs",
            "--lib",
            "ES2022,DOM",
            "--skipLibCheck",
            "--outDir",
            dist.to_str().unwrap(),
            "runtime.ts",
            "types.ts",
            "client.ts",
            "smoke_cancel.ts",
        ])
        .output()
        .expect("run tsc for generated TypeScript deadline and cancel e2e");
    assert!(
        tsc.status.success(),
        "generated TypeScript compile failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&tsc.stdout),
        String::from_utf8_lossy(&tsc.stderr)
    );
    let before = stall.closed.load(Ordering::SeqCst);
    let base = stall.base_url();
    let script = dist.join("smoke_cancel.js");
    let runner = std::thread::spawn(move || {
        Command::new("node")
            .arg(script)
            .env("STALL_BASE_URL", base)
            .output()
    });
    let alive = wait_closed_while_running(stall, &runner, before, 2);
    let node = runner
        .join()
        .expect("typescript runner thread")
        .expect("run generated TypeScript deadline and cancel e2e");
    assert!(
        node.status.success(),
        "generated TypeScript deadline and cancel e2e failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&node.stdout),
        String::from_utf8_lossy(&node.stderr)
    );
    assert!(
        alive,
        "typescript deadline and cancel: fewer than 2 sockets closed while the client was still running"
    );
    let _ = fs::remove_dir_all(&dir);
}

fn generated_rust_deadline_and_cancel(stall: &StallServer) {
    require_command("cargo");

    let dir = unique_temp_dir("rs-cancel");
    let src = dir.join("src");
    write_output(&src, Lang::Rust);
    fs::write(
        dir.join("Cargo.toml"),
        r#"[package]
name = "generated-lumen-rust-client-deadline-cancel"
version = "0.0.0"
edition = "2021"

[dependencies]
reqwest = { version = "0.12", default-features = false, features = ["blocking", "json", "rustls-tls-native-roots"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
"#,
    )
    .expect("write generated Rust deadline and cancel e2e Cargo.toml");
    fs::write(
        src.join("main.rs"),
        r#"
mod client;
mod models;

use std::time::{Duration, Instant};

fn fail(reason: &str) -> ! {
    eprintln!("{reason}");
    std::process::exit(1);
}

fn main() {
    let base_url = std::env::var("STALL_BASE_URL").expect("STALL_BASE_URL");
    let client = client::Client::new(base_url);

    let started = Instant::now();
    match client.list_collections_with(client::CallOptions {
        deadline: Some(Duration::from_millis(300)),
        cancel: None,
        idempotency_key: None,
    }) {
        Err(client::ClientError::DeadlineExceeded(d)) if d == Duration::from_millis(300) => {}
        other => fail(&format!("rust deadline: unexpected result {:?}", other.err())),
    }
    if started.elapsed() >= Duration::from_secs(3) {
        fail("rust deadline: returned after 3 s");
    }

    let token = client::CancelToken::new();
    let trigger = token.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        trigger.cancel();
    });
    let started = Instant::now();
    match client.list_collections_with(client::CallOptions {
        deadline: Some(Duration::from_secs(30)),
        cancel: Some(token),
        idempotency_key: None,
    }) {
        Err(client::ClientError::Cancelled) => {}
        other => fail(&format!("rust cancel: unexpected result {:?}", other.err())),
    }
    if started.elapsed() >= Duration::from_secs(3) {
        fail("rust cancel: returned after 3 s");
    }

    let preset = client::CancelToken::new();
    preset.cancel();
    match client.list_collections_with(client::CallOptions {
        deadline: None,
        cancel: Some(preset),
        idempotency_key: None,
    }) {
        Err(client::ClientError::Cancelled) => {}
        other => fail(&format!("rust pre-set cancel: unexpected result {:?}", other.err())),
    }

    std::thread::sleep(Duration::from_secs(2));
    println!("rust deadline and cancel ok");
}
"#,
    )
    .expect("write generated Rust deadline and cancel e2e main");
    let before = stall.closed.load(Ordering::SeqCst);
    let base = stall.base_url();
    let run_dir = dir.clone();
    let runner = std::thread::spawn(move || {
        Command::new("cargo")
            .arg("run")
            .arg("--quiet")
            .current_dir(&run_dir)
            .env("STALL_BASE_URL", base)
            .output()
    });
    let alive = wait_closed_while_running(stall, &runner, before, 2);
    let output = runner
        .join()
        .expect("rust runner thread")
        .expect("run generated Rust deadline and cancel e2e");
    assert!(
        output.status.success(),
        "generated Rust deadline and cancel e2e failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        alive,
        "rust deadline and cancel: fewer than 2 sockets closed while the client was still running; the cancelled request keeps its socket open until its own deadline (openapi-codegen v0.6.3 Rust send_with_options)"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_clients_deadline_and_cancel_stop_the_call_with_typed_outcomes() {
    let stall = StallServer::start().await;
    generated_python_deadline_and_cancel(&stall);
    generated_typescript_deadline_and_cancel(&stall);
    generated_rust_deadline_and_cancel(&stall);
    stall.wait_closed(7).await;
    assert!(
        stall.accepted.load(Ordering::SeqCst) >= 7,
        "stall server accepted fewer than 7 connections"
    );
    stall.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_clients_cancel_negative_control_stalls_without_a_deadline() {
    let stall = StallServer::start().await;
    let dir = unique_temp_dir("py-control");
    let pkg = dir.join("generated_api");
    write_output(&pkg, Lang::Py);
    // The alarm ends the child by itself; the call has no deadline and no cancel.
    let script = format!(
        r#"
import signal
import sys
sys.path.insert(0, {dir:?})
from generated_api import Client
signal.alarm(15)
Client({base:?}).list_collections()
"#,
        dir = dir.display().to_string(),
        base = stall.base_url(),
    );
    let toolchain = pkg.join(".toolchain");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result =
            super::spec_gen_e2e::run_generated_python(&toolchain, &["-c", &script], None, &[]);
        let _ = tx.send(result);
    });

    // Wait until the call has reached the stall server, so the check below cannot pass by accident.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while stall.accepted.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "negative control: the call without a deadline never reached the stall server"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        matches!(rx.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)),
        "negative control: the call without a deadline returned"
    );
    assert_eq!(
        stall.closed.load(Ordering::SeqCst),
        0,
        "negative control: a socket closed without a deadline or cancel"
    );

    // The child ends by its alarm, so the call never returned on its own.
    match rx.recv_timeout(Duration::from_secs(120)) {
        Ok(Err(_)) => {}
        Ok(Ok(output)) => panic!(
            "negative control: the call without a deadline returned with status {}",
            output.status
        ),
        Err(error) => panic!("negative control: the child did not end: {error}"),
    }
    let _ = fs::remove_dir_all(&dir);
    stall.shutdown().await;
}
