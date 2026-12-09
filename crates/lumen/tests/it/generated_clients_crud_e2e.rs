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
tokio = { version = "1", features = ["rt", "rt-multi-thread", "time", "macros"] }
futures-util = "0.3"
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
    assert_eq!(key, 1, "only the index route is idempotency-key");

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
    keys: std::sync::Mutex<Vec<Option<String>>>,
    script: Vec<u16>,
}

async fn retry_mock_answer(
    axum::extract::State(state): axum::extract::State<Arc<RetryMockState>>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let n = state.hits.fetch_add(1, Ordering::SeqCst);
    let key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    state.keys.lock().expect("keys lock").push(key);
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
            keys: std::sync::Mutex::new(Vec::new()),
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

    /// The `Idempotency-Key` of each hit, in order: `None` when the header is absent.
    fn keys(&self) -> Vec<Option<String>> {
        self.state.keys.lock().expect("keys lock").clone()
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
tokio = { version = "1", features = ["rt", "rt-multi-thread", "time", "macros"] }
futures-util = "0.3"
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

/// The stable-key check: every attempt of one call carries the same non-empty key.
fn assert_stable_key(keys: &[Option<String>]) {
    assert!(!keys.is_empty(), "no request reached the mock");
    let first = keys[0]
        .as_deref()
        .filter(|key| !key.is_empty())
        .expect("the first attempt carries a non-empty Idempotency-Key");
    for (attempt, key) in keys.iter().enumerate() {
        assert_eq!(
            key.as_deref(),
            Some(first),
            "attempt {attempt} changed the key"
        );
    }
}

struct KeyCase {
    name: &'static str,
    script: &'static [u16],
    hits: usize,
}

const KEY_CASES: [KeyCase; 5] = [
    KeyCase {
        name: "stable",
        script: &[503, 503],
        hits: 3,
    },
    KeyCase {
        name: "two_calls",
        script: &[503, 200, 200],
        hits: 3,
    },
    KeyCase {
        name: "override",
        script: &[503, 200],
        hits: 2,
    },
    KeyCase {
        name: "read",
        script: &[200],
        hits: 1,
    },
    KeyCase {
        name: "failing",
        script: &[503, 503, 503],
        hits: 3,
    },
];

/// The assertions of one case on the keys the mock recorded and the text the client printed.
fn check_key_case(language: &str, case: &KeyCase, keys: &[Option<String>], printed: &str) {
    let label = format!("{language} {}", case.name);
    assert_eq!(keys.len(), case.hits, "{label}: hits, keys {keys:?}");
    match case.name {
        // a, b: one default key on the first attempt, the same key on every retry.
        "stable" => {
            assert_stable_key(keys);
            assert!(printed.trim().starts_with("ok"), "{label}: {printed}");
        }
        // c: the first call retries once (two hits, one key); the second call makes a new key.
        "two_calls" => {
            assert_stable_key(&keys[..2]);
            let second = keys[2].as_deref().filter(|key| !key.is_empty());
            assert!(
                second.is_some(),
                "{label}: second call has no key: {keys:?}"
            );
            assert_ne!(keys[0], keys[2], "{label}: a new call must get a new key");
        }
        // d: the caller key wins on every attempt; no default key is added.
        "override" => {
            for key in keys {
                assert_eq!(key.as_deref(), Some("caller-1"), "{label}: {keys:?}");
            }
        }
        // e: a read sends no key.
        "read" => assert_eq!(keys, &[None::<String>], "{label}"),
        // f: the key is in no error text the client prints.
        "failing" => {
            assert_stable_key(keys);
            assert!(printed.trim().starts_with("err"), "{label}: {printed}");
            let key = keys[0].as_deref().unwrap();
            assert!(
                !printed.contains(key),
                "{label}: the key is in the error text: {printed}"
            );
        }
        other => panic!("unknown key case {other}"),
    }
}

/// Negative control: a client that makes a new key on each retry fails the stable-key check.
#[test]
fn stable_key_check_rejects_a_new_key_on_each_retry() {
    assert_stable_key(&[
        Some("a".to_string()),
        Some("a".to_string()),
        Some("a".to_string()),
    ]);
    assert!(std::panic::catch_unwind(|| assert_stable_key(&[
        Some("a".to_string()),
        Some("b".to_string()),
        Some("c".to_string()),
    ]))
    .is_err());
    assert!(std::panic::catch_unwind(|| assert_stable_key(&[None])).is_err());
    assert!(std::panic::catch_unwind(|| assert_stable_key(&[Some(String::new())])).is_err());
}

const KEY_TS_SMOKE: &str = r#"
declare const process: { argv: string[]; exit(code?: number): never };
import { createLumenClient } from "./client";

async function main() {
  const baseUrl = process.argv[2];
  const scenario = process.argv[3];
  const config: any = { baseUrl, retry: { maxAttempts: 3, delayMs: () => 0 } };
  if (scenario === "override") {
    config.headers = { "Idempotency-Key": "caller-1" };
  }
  const client = createLumenClient(config);
  const out: string[] = [];
  const run = async (call: () => Promise<unknown>) => {
    try {
      await call();
      out.push("ok");
    } catch (err) {
      out.push("err " + String(err) + " " + ((err as any)?.message ?? ""));
    }
  };
  if (scenario === "read") {
    await run(() => client.readThing());
  } else if (scenario === "two_calls") {
    await run(() => client.writeThing());
    await run(() => client.writeThing());
  } else {
    await run(() => client.writeThing());
  }
  console.log(out.join("\n"));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_typescript_client_idempotency_key_contract() {
    require_command("node");
    require_command("tsc");

    let dir = unique_temp_dir("ts-key");
    write_output_for_spec(&dir, Lang::Ts, RETRY_FIXTURE_SPEC);
    fs::write(dir.join("key_smoke.ts"), KEY_TS_SMOKE).expect("write TypeScript key smoke");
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
            "key_smoke.ts",
        ])
        .output()
        .expect("run tsc for generated TypeScript key smoke");
    assert!(
        tsc.status.success(),
        "generated TypeScript key compile failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&tsc.stdout),
        String::from_utf8_lossy(&tsc.stderr)
    );

    for case in &KEY_CASES {
        let mock = RetryMock::start(case.script.to_vec()).await;
        let node = Command::new("node")
            .arg(dist.join("key_smoke.js"))
            .arg(&mock.base_url)
            .arg(case.name)
            .output()
            .expect("run generated TypeScript key smoke");
        assert!(
            node.status.success(),
            "TypeScript key case {} failed\nstdout:\n{}\nstderr:\n{}",
            case.name,
            String::from_utf8_lossy(&node.stdout),
            String::from_utf8_lossy(&node.stderr)
        );
        let printed = String::from_utf8_lossy(&node.stdout).to_string();
        check_key_case("TypeScript", case, &mock.keys(), &printed);
        mock.shutdown().await;
    }
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_python_client_idempotency_key_contract() {
    let dir = unique_temp_dir("py-key");
    let pkg = dir.join("generated_api");
    write_output_for_spec(&pkg, Lang::Py, RETRY_FIXTURE_SPEC);

    for case in &KEY_CASES {
        let mock = RetryMock::start(case.script.to_vec()).await;
        let method = match case.name {
            "read" => "read_thing",
            _ => "write_thing",
        };
        let script = format!(
            r#"
import sys
sys.path.insert(0, {dir:?})
from generated_api import Client
from generated_api.client import RetryPolicy
DIR = {dir:?}
BASE = {base:?}
NAME = {name:?}
kwargs = {{}}
if NAME == "override":
    kwargs["default_headers"] = {{"Idempotency-Key": "caller-1"}}
client = Client(BASE, retry=RetryPolicy(max_attempts=3, delay=lambda attempt: 0.0), **kwargs)
def run(call):
    try:
        call()
        print("ok")
    except Exception as exc:
        print("err", repr(exc), str(exc))
if NAME == "read":
    run(client.{method})
elif NAME == "two_calls":
    run(client.write_thing)
    run(client.write_thing)
else:
    run(client.write_thing)
"#,
            dir = dir.display().to_string(),
            base = mock.base_url,
            name = case.name,
            method = method,
        );
        let output = super::spec_gen_e2e::run_generated_python(
            &pkg.join(".toolchain"),
            &["-c", &script],
            None,
            &[],
        )
        .expect("run generated Python key smoke");
        assert!(
            output.status.success(),
            "Python key case {} failed\nstdout:\n{}\nstderr:\n{}",
            case.name,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let printed = String::from_utf8_lossy(&output.stdout).to_string();
        check_key_case("Python", case, &mock.keys(), &printed);
        mock.shutdown().await;
    }
    let _ = fs::remove_dir_all(&dir);
}

/// The Rust key smoke. `CallOptions` and `write_thing_with` carry the caller key.
const KEY_RUST_MAIN: &str = r#"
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
    let show = |result: client::ClientResult<bool>| match result {
        Ok(_) => println!("ok"),
        Err(err) => println!("err {err:?} {err}"),
    };
    match scenario {
        "read" => show(client.read_thing()),
        "two_calls" => {
            show(client.write_thing());
            show(client.write_thing());
        }
        "override" => show(client.write_thing_with(client::CallOptions {
            idempotency_key: Some("caller-1".to_string()),
            ..Default::default()
        })),
        _ => show(client.write_thing()),
    }
}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_rust_client_idempotency_key_contract() {
    require_command("cargo");

    let dir = unique_temp_dir("rs-key");
    let src = dir.join("src");
    write_output_for_spec(&src, Lang::Rust, RETRY_FIXTURE_SPEC);
    fs::write(dir.join("Cargo.toml"), RETRY_RUST_CARGO_TOML).expect("write Rust key Cargo.toml");
    fs::write(src.join("main.rs"), KEY_RUST_MAIN).expect("write Rust key main");
    let build = Command::new("cargo")
        .arg("build")
        .arg("--quiet")
        .current_dir(&dir)
        .output()
        .expect("build generated Rust key smoke");
    assert!(
        build.status.success(),
        "generated Rust key build failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&build.stdout),
        String::from_utf8_lossy(&build.stderr)
    );
    let binary = dir.join("target/debug/generated-lumen-rust-retry-smoke");

    for case in &KEY_CASES {
        let mock = RetryMock::start(case.script.to_vec()).await;
        let run = Command::new(&binary)
            .arg(&mock.base_url)
            .arg(case.name)
            .output()
            .expect("run generated Rust key smoke");
        assert!(
            run.status.success(),
            "Rust key case {} failed\nstdout:\n{}\nstderr:\n{}",
            case.name,
            String::from_utf8_lossy(&run.stdout),
            String::from_utf8_lossy(&run.stderr)
        );
        let printed = String::from_utf8_lossy(&run.stdout).to_string();
        check_key_case("Rust", case, &mock.keys(), &printed);
        mock.shutdown().await;
    }
    let _ = fs::remove_dir_all(&dir);
}

// Retry-After and capped backoff with injected clocks (issue #78). No test waits:
// each generated client sleeps through a recording sleeper, the random source is
// fixed, and the wall clock is set where a `Retry-After` HTTP date is read.

/// A mock that answers each hit with its scripted status and optional `Retry-After`, then 200.
struct HeaderMockState {
    hits: std::sync::atomic::AtomicUsize,
    script: Vec<(u16, Option<String>)>,
}

async fn header_mock_answer(
    axum::extract::State(state): axum::extract::State<Arc<HeaderMockState>>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let n = state.hits.fetch_add(1, Ordering::SeqCst);
    let (code, retry_after) = state.script.get(n).cloned().unwrap_or((200, None));
    let status = axum::http::StatusCode::from_u16(code).expect("valid scripted status");
    let body = if status.is_success() {
        "true"
    } else {
        r#"{"error":"unavailable","message":"scripted"}"#
    };
    let mut response = (
        status,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response();
    if let Some(value) = retry_after {
        response.headers_mut().insert(
            axum::http::header::RETRY_AFTER,
            axum::http::HeaderValue::from_str(&value).expect("valid Retry-After value"),
        );
    }
    response
}

struct HeaderMock {
    base_url: String,
    state: Arc<HeaderMockState>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<()>,
}

impl HeaderMock {
    async fn start(script: Vec<(u16, Option<String>)>) -> Self {
        let state = Arc::new(HeaderMockState {
            hits: std::sync::atomic::AtomicUsize::new(0),
            script,
        });
        let app = axum::Router::new()
            .fallback(header_mock_answer)
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind header mock");
        let addr: SocketAddr = listener.local_addr().expect("header mock address");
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
                "header mock did not start at {addr}"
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

    async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(6), self.handle).await;
    }
}

struct SleepScenario {
    name: &'static str,
    operation: &'static str,
    script: &'static [(u16, Option<&'static str>)],
    random: f64,
    max_delay_ms: u64,
    deadline_ms: Option<u64>,
    cancel_in_sleep: bool,
    wall_epoch_s: Option<u64>,
    outcome: &'static str,
    hits: usize,
    sleeps_ms: &'static [f64],
}

/// Common policy of every scenario: 4 attempts, base delay 100 ms, jitter 0.2.
/// Row 4 (`no_retry_after_control`) is the negative control: without the header the
/// wait is the jittered backoff, so a client that ignores `Retry-After` fails row 1.
const SLEEP_SCENARIOS: [SleepScenario; 10] = [
    SleepScenario {
        name: "retry_after_seconds",
        operation: "read",
        script: &[(429, Some("2")), (200, None)],
        random: 0.5,
        max_delay_ms: 5000,
        deadline_ms: None,
        cancel_in_sleep: false,
        wall_epoch_s: None,
        outcome: "ok",
        hits: 2,
        sleeps_ms: &[2000.0],
    },
    SleepScenario {
        name: "retry_after_http_date",
        operation: "read",
        script: &[(503, Some("Sun, 06 Nov 1994 08:49:40 GMT")), (200, None)],
        random: 0.5,
        max_delay_ms: 5000,
        deadline_ms: None,
        cancel_in_sleep: false,
        wall_epoch_s: Some(784111777),
        outcome: "ok",
        hits: 2,
        sleeps_ms: &[3000.0],
    },
    SleepScenario {
        name: "retry_after_capped",
        operation: "read",
        script: &[(503, Some("60")), (200, None)],
        random: 0.5,
        max_delay_ms: 5000,
        deadline_ms: None,
        cancel_in_sleep: false,
        wall_epoch_s: None,
        outcome: "ok",
        hits: 2,
        sleeps_ms: &[5000.0],
    },
    SleepScenario {
        name: "no_retry_after_control",
        operation: "read",
        script: &[(429, None), (200, None)],
        random: 0.5,
        max_delay_ms: 5000,
        deadline_ms: None,
        cancel_in_sleep: false,
        wall_epoch_s: None,
        outcome: "ok",
        hits: 2,
        sleeps_ms: &[90.0],
    },
    SleepScenario {
        name: "backoff_cap_jitter_mid",
        operation: "read",
        script: &[(503, None), (503, None), (503, None), (200, None)],
        random: 0.5,
        max_delay_ms: 250,
        deadline_ms: None,
        cancel_in_sleep: false,
        wall_epoch_s: None,
        outcome: "ok",
        hits: 4,
        sleeps_ms: &[90.0, 180.0, 225.0],
    },
    SleepScenario {
        name: "backoff_jitter_low",
        operation: "read",
        script: &[(503, None), (503, None), (503, None), (200, None)],
        random: 0.0,
        max_delay_ms: 250,
        deadline_ms: None,
        cancel_in_sleep: false,
        wall_epoch_s: None,
        outcome: "ok",
        hits: 4,
        sleeps_ms: &[80.0, 160.0, 200.0],
    },
    SleepScenario {
        name: "attempts_exhausted",
        operation: "read",
        script: &[(503, None), (503, None), (503, None), (503, None)],
        random: 0.5,
        max_delay_ms: 5000,
        deadline_ms: None,
        cancel_in_sleep: false,
        wall_epoch_s: None,
        outcome: "failed",
        hits: 4,
        sleeps_ms: &[90.0, 180.0, 360.0],
    },
    SleepScenario {
        name: "deadline_exhausted",
        operation: "read",
        script: &[(503, Some("5")), (200, None)],
        random: 0.5,
        max_delay_ms: 5000,
        deadline_ms: Some(1000),
        cancel_in_sleep: false,
        wall_epoch_s: None,
        outcome: "deadline",
        hits: 1,
        sleeps_ms: &[],
    },
    SleepScenario {
        name: "cancel_during_wait",
        operation: "read",
        script: &[(503, None), (200, None)],
        random: 0.5,
        max_delay_ms: 5000,
        deadline_ms: None,
        cancel_in_sleep: true,
        wall_epoch_s: None,
        outcome: "cancelled",
        hits: 1,
        sleeps_ms: &[90.0],
    },
    SleepScenario {
        name: "non_retryable_once",
        operation: "mutate",
        script: &[(503, Some("1")), (200, None)],
        random: 0.5,
        max_delay_ms: 5000,
        deadline_ms: None,
        cancel_in_sleep: false,
        wall_epoch_s: None,
        outcome: "failed",
        hits: 1,
        sleeps_ms: &[],
    },
];

fn sleep_script(s: &SleepScenario) -> Vec<(u16, Option<String>)> {
    s.script
        .iter()
        .map(|(code, retry_after)| (*code, retry_after.map(str::to_string)))
        .collect()
}

/// The arguments of the client programs: base URL, operation, max delay (ms), random
/// value, deadline (ms or `-`), wall-clock epoch seconds (or `-`), cancel in sleep (0/1).
fn sleep_args(base_url: &str, s: &SleepScenario) -> Vec<String> {
    vec![
        base_url.to_string(),
        s.operation.to_string(),
        s.max_delay_ms.to_string(),
        s.random.to_string(),
        s.deadline_ms.map_or("-".to_string(), |ms| ms.to_string()),
        s.wall_epoch_s
            .map_or("-".to_string(), |secs| secs.to_string()),
        if s.cancel_in_sleep { "1" } else { "0" }.to_string(),
    ]
}

/// Reads the `RESULT <outcome> <sleeps in ms, comma separated>` line of a client program.
fn parse_result(stdout: &str) -> (String, Vec<f64>) {
    let line = stdout
        .lines()
        .find(|line| line.starts_with("RESULT "))
        .unwrap_or_else(|| panic!("no RESULT line in output:\n{stdout}"));
    let mut parts = line.splitn(3, ' ').skip(1);
    let outcome = parts.next().unwrap_or_default().to_string();
    let sleeps = parts
        .next()
        .unwrap_or("")
        .split(',')
        .filter(|part| !part.is_empty())
        .map(|part| {
            part.parse::<f64>()
                .unwrap_or_else(|_| panic!("bad sleep {part:?} in {line:?}"))
        })
        .collect();
    (outcome, sleeps)
}

fn assert_scenario(lang: &str, s: &SleepScenario, stdout: &str, hits: usize) {
    let (outcome, sleeps) = parse_result(stdout);
    assert_eq!(outcome, s.outcome, "{lang} {}: outcome", s.name);
    assert_eq!(hits, s.hits, "{lang} {}: hits", s.name);
    assert_eq!(
        sleeps.len(),
        s.sleeps_ms.len(),
        "{lang} {}: sleeps {sleeps:?}",
        s.name
    );
    for (got, want) in sleeps.iter().zip(s.sleeps_ms) {
        assert!(
            (got - want).abs() < 0.01,
            "{lang} {}: slept {got} ms, expected {want} ms",
            s.name
        );
    }
}

const SLEEP_TS_SMOKE: &str = r#"
declare const process: { argv: string[]; exit(code?: number): never };
import { createLumenClient } from "./client";
import { CancelledError, DeadlineExceededError } from "./runtime";

async function main() {
  const [baseUrl, operation, maxDelay, random, deadline, wall, cancel] = process.argv.slice(2);
  const sleeps: number[] = [];
  const controller = new AbortController();
  const wallSeconds = wall === "-" ? undefined : Number(wall);
  const client = createLumenClient({
    baseUrl,
    retry: {
      maxAttempts: 4,
      baseDelayMs: 100,
      maxDelayMs: Number(maxDelay),
      jitter: 0.2,
      random: () => Number(random),
      now: wallSeconds === undefined ? undefined : () => wallSeconds * 1000,
      sleep: async (ms: number) => {
        sleeps.push(ms);
        if (cancel === "1") controller.abort();
      },
    },
  });
  const options = {
    signal: controller.signal,
    timeoutMs: deadline === "-" ? undefined : Number(deadline),
  };
  let outcome = "ok";
  try {
    if (operation === "mutate") {
      await client.mutateThing(options);
    } else {
      await client.readThing(options);
    }
  } catch (err) {
    if (err instanceof DeadlineExceededError) outcome = "deadline";
    else if (err instanceof CancelledError) outcome = "cancelled";
    else outcome = "failed";
  }
  console.log(`RESULT ${outcome} ${sleeps.join(",")}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_typescript_client_waits_by_retry_after_and_backoff() {
    require_command("node");
    require_command("tsc");

    let dir = unique_temp_dir("ts-sleep");
    write_output_for_spec(&dir, Lang::Ts, RETRY_FIXTURE_SPEC);
    fs::write(dir.join("sleep_smoke.ts"), SLEEP_TS_SMOKE).expect("write TypeScript sleep smoke");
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
            "sleep_smoke.ts",
        ])
        .output()
        .expect("run tsc for generated TypeScript sleep smoke");
    assert!(
        tsc.status.success(),
        "generated TypeScript sleep compile failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&tsc.stdout),
        String::from_utf8_lossy(&tsc.stderr)
    );

    for scenario in &SLEEP_SCENARIOS {
        let mock = HeaderMock::start(sleep_script(scenario)).await;
        let node = Command::new("node")
            .arg(dist.join("sleep_smoke.js"))
            .args(sleep_args(&mock.base_url, scenario))
            .output()
            .expect("run generated TypeScript sleep smoke");
        assert!(
            node.status.success(),
            "TypeScript sleep scenario {} failed\nstdout:\n{}\nstderr:\n{}",
            scenario.name,
            String::from_utf8_lossy(&node.stdout),
            String::from_utf8_lossy(&node.stderr)
        );
        assert_scenario(
            "TypeScript",
            scenario,
            &String::from_utf8_lossy(&node.stdout),
            mock.hits(),
        );
        mock.shutdown().await;
    }
    let _ = fs::remove_dir_all(&dir);
}

/// The Python program of one scenario. The values are written into the script, so the
/// same program text serves the sync client and, for `cancel_in_sleep`, the async client.
fn sleep_python(dir: &Path, base_url: &str, s: &SleepScenario) -> String {
    let deadline = s
        .deadline_ms
        .map_or("None".to_string(), |ms| format!("{:?}", ms as f64 / 1000.0));
    let wall = s
        .wall_epoch_s
        .map_or("None".to_string(), |secs| secs.to_string());
    format!(
        r#"
import asyncio
import sys
sys.path.insert(0, {dir:?})
from generated_api.client import AsyncClient, CancelledError, Client, DeadlineExceededError, RetryPolicy

sleeps = []
operation = {operation:?}
deadline_s = {deadline}
wall = {wall}
cancel_in_sleep = {cancel}

def policy(**extra):
    options = dict(max_attempts=4, base_delay=0.1, max_delay={max_delay:?}, jitter=0.2, random=lambda: {random:?})
    if wall is not None:
        options["wall_clock"] = lambda: float(wall)
    options.update(extra)
    return RetryPolicy(**options)

def outcome_of(exc):
    if isinstance(exc, DeadlineExceededError):
        return "deadline"
    if isinstance(exc, CancelledError):
        return "cancelled"
    return "failed"

def record(seconds):
    sleeps.append(seconds * 1000)

if cancel_in_sleep:
    async def run():
        event = asyncio.Event()

        async def sleeper(seconds):
            record(seconds)
            event.set()

        client = AsyncClient({base:?}, retry=policy(sleep=sleeper))
        try:
            await client.read_thing(timeout=deadline_s, cancel_event=event)
            return "ok"
        except Exception as exc:
            return outcome_of(exc)
        finally:
            await client.aclose()

    outcome = asyncio.run(run())
else:
    client = Client({base:?}, retry=policy(sleep=record))
    call = client.read_thing if operation == "read" else client.mutate_thing
    try:
        call(timeout=deadline_s)
        outcome = "ok"
    except Exception as exc:
        outcome = outcome_of(exc)

print("RESULT " + outcome + " " + ",".join(repr(x) for x in sleeps))
"#,
        dir = dir.display().to_string(),
        operation = s.operation,
        deadline = deadline,
        wall = wall,
        cancel = if s.cancel_in_sleep { "True" } else { "False" },
        max_delay = s.max_delay_ms as f64 / 1000.0,
        random = s.random,
        base = base_url,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_python_client_waits_by_retry_after_and_backoff() {
    let dir = unique_temp_dir("py-sleep");
    let pkg = dir.join("generated_api");
    write_output_for_spec(&pkg, Lang::Py, RETRY_FIXTURE_SPEC);

    for scenario in &SLEEP_SCENARIOS {
        let mock = HeaderMock::start(sleep_script(scenario)).await;
        let script = sleep_python(&dir, &mock.base_url, scenario);
        let output = super::spec_gen_e2e::run_generated_python(
            &pkg.join(".toolchain"),
            &["-c", &script],
            None,
            &[],
        )
        .expect("run generated Python sleep smoke");
        assert!(
            output.status.success(),
            "Python sleep scenario {} failed\nstdout:\n{}\nstderr:\n{}",
            scenario.name,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_scenario(
            "Python",
            scenario,
            &String::from_utf8_lossy(&output.stdout),
            mock.hits(),
        );
        mock.shutdown().await;
    }
    let _ = fs::remove_dir_all(&dir);
}

const SLEEP_RUST_MAIN: &str = r#"
mod client;
mod models;

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Records each wait instead of sleeping. The deadline keeps the real monotonic clock.
struct TestClock {
    sleeps: Mutex<Vec<f64>>,
    random: f64,
    wall: SystemTime,
    cancel: Option<client::CancelToken>,
}

impl fmt::Debug for TestClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TestClock")
    }
}

impl client::RetryClock for TestClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
    fn wall(&self) -> SystemTime {
        self.wall
    }
    fn sleep(&self, duration: Duration) {
        self.sleeps
            .lock()
            .expect("sleeps lock")
            .push(duration.as_secs_f64() * 1000.0);
        if let Some(cancel) = &self.cancel {
            cancel.cancel();
        }
    }
    fn random(&self) -> f64 {
        self.random
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let base_url = args[1].clone();
    let operation = args[2].as_str();
    let max_delay_ms: u64 = args[3].parse().expect("max delay");
    let random: f64 = args[4].parse().expect("random");
    let deadline = (args[5] != "-").then(|| Duration::from_millis(args[5].parse().expect("deadline")));
    let wall = if args[6] == "-" {
        SystemTime::now()
    } else {
        UNIX_EPOCH + Duration::from_secs(args[6].parse().expect("wall epoch"))
    };
    let cancel_in_sleep = args[7] == "1";

    let token = client::CancelToken::new();
    let clock = Arc::new(TestClock {
        sleeps: Mutex::new(Vec::new()),
        random,
        wall,
        cancel: cancel_in_sleep.then(|| token.clone()),
    });
    let policy = client::TransportPolicy {
        retry: Some(client::RetryPolicy {
            max_attempts: 4,
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_millis(max_delay_ms),
            jitter: 0.2,
            clock: clock.clone(),
            ..client::RetryPolicy::default()
        }),
        ..client::TransportPolicy::default()
    };
    let client = client::Client::with_policy(base_url, policy);
    let options = client::CallOptions {
        deadline,
        cancel: cancel_in_sleep.then(|| token.clone()),
        idempotency_key: None,
    };
    let outcome = match operation {
        "mutate" => match client.mutate_thing_with(options) {
            Ok(_) => "ok",
            Err(client::ClientError::DeadlineExceeded(_)) => "deadline",
            Err(client::ClientError::Cancelled) => "cancelled",
            Err(_) => "failed",
        },
        _ => match client.read_thing_with(options) {
            Ok(_) => "ok",
            Err(client::ClientError::DeadlineExceeded(_)) => "deadline",
            Err(client::ClientError::Cancelled) => "cancelled",
            Err(_) => "failed",
        },
    };
    let sleeps = clock.sleeps.lock().expect("sleeps lock").clone();
    let joined: Vec<String> = sleeps.iter().map(|ms| ms.to_string()).collect();
    println!("RESULT {outcome} {}", joined.join(","));
}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_rust_client_waits_by_retry_after_and_backoff() {
    require_command("cargo");

    let dir = unique_temp_dir("rs-sleep");
    let src = dir.join("src");
    write_output_for_spec(&src, Lang::Rust, RETRY_FIXTURE_SPEC);
    fs::write(dir.join("Cargo.toml"), RETRY_RUST_CARGO_TOML).expect("write Rust sleep Cargo.toml");
    fs::write(src.join("main.rs"), SLEEP_RUST_MAIN).expect("write Rust sleep main");
    let build = Command::new("cargo")
        .arg("build")
        .arg("--quiet")
        .current_dir(&dir)
        .output()
        .expect("build generated Rust sleep smoke");
    assert!(
        build.status.success(),
        "generated Rust sleep build failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&build.stdout),
        String::from_utf8_lossy(&build.stderr)
    );
    let binary = dir.join("target/debug/generated-lumen-rust-retry-smoke");

    for scenario in &SLEEP_SCENARIOS {
        let mock = HeaderMock::start(sleep_script(scenario)).await;
        let run = Command::new(&binary)
            .args(sleep_args(&mock.base_url, scenario))
            .output()
            .expect("run generated Rust sleep smoke");
        assert!(
            run.status.success(),
            "Rust sleep scenario {} failed\nstdout:\n{}\nstderr:\n{}",
            scenario.name,
            String::from_utf8_lossy(&run.stdout),
            String::from_utf8_lossy(&run.stderr)
        );
        assert_scenario(
            "Rust",
            scenario,
            &String::from_utf8_lossy(&run.stdout),
            mock.hits(),
        );
        mock.shutdown().await;
    }
    let _ = fs::remove_dir_all(&dir);
}
