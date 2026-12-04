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

// Deadline and cancellation of the generated clients, against a server that
// accepts connections and never answers. Every call can end only by its
// deadline or its cancel, so each typed outcome proves the mechanism. The
// client must also close its socket while its process still runs: the stall
// server counts closed sockets, and each child checks that count before it
// exits, so a close caused by the process exit cannot count.

/// Fills a template with a quoted value. Keeps braces out of `format!`.
fn fill(template: &str, base_url: &str, dir: &Path) -> String {
    template
        .replace("__BASE_URL__", &format!("{base_url:?}"))
        .replace("__DIR__", &format!("{:?}", dir.display().to_string()))
}

/// Fills a deadline and cancel template for one child: the stall server's
/// addresses, and the stopped count before the child starts.
fn fill_case(template: &str, stall: &StallServer, dir: &Path, stopped_before: usize) -> String {
    fill(template, &stall.base_url(), dir)
        .replace("__STATUS_URL__", &format!("{:?}", stall.status_url()))
        .replace("__STOPPED_BEFORE__", &stopped_before.to_string())
}

/// The HTTP/2 client preface. An h2c client (the generated Python client)
/// sends it first; an HTTP/1.1 client does not.
const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// Counts the RST_STREAM frames (frame type 3) in the bytes that a client has
/// sent. A reset stops one HTTP/2 stream without closing the socket. Keeps
/// the bytes of an incomplete frame for the next read.
fn count_resets(pending: &mut Vec<u8>, h2: &mut bool, resets: &std::sync::atomic::AtomicUsize) {
    if !*h2 {
        if !pending.starts_with(H2_PREFACE) {
            return;
        }
        pending.drain(..H2_PREFACE.len());
        *h2 = true;
    }
    while pending.len() >= 9 {
        let len =
            ((pending[0] as usize) << 16) | ((pending[1] as usize) << 8) | pending[2] as usize;
        if pending.len() < 9 + len {
            break;
        }
        if pending[3] == 3 {
            resets.fetch_add(1, Ordering::SeqCst);
        }
        pending.drain(..9 + len);
    }
}

struct StallServer {
    addr: SocketAddr,
    status: SocketAddr,
    closed: Arc<std::sync::atomic::AtomicUsize>,
    reset: Arc<std::sync::atomic::AtomicUsize>,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
    handle: tokio::task::JoinHandle<()>,
    status_handle: tokio::task::JoinHandle<()>,
}

impl StallServer {
    async fn start() -> Self {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stall server");
        let addr = listener.local_addr().expect("stall server address");
        let closed = Arc::new(AtomicUsize::new(0));
        let reset = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let (closed_task, reset_task, accepted_task) =
            (closed.clone(), reset.clone(), accepted.clone());
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                accepted_task.fetch_add(1, Ordering::SeqCst);
                let closed_conn = closed_task.clone();
                let reset_conn = reset_task.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let mut pending = Vec::new();
                    let mut h2 = false;
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => {
                                closed_conn.fetch_add(1, Ordering::SeqCst);
                                return;
                            }
                            Ok(n) => {
                                pending.extend_from_slice(&buf[..n]);
                                count_resets(&mut pending, &mut h2, &reset_conn);
                            }
                        }
                    }
                });
            }
        });
        // A separate listener reports the closed count over HTTP, so that a
        // child can read it while it runs. It never touches the stall sockets.
        let status_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stall status server");
        let status = status_listener
            .local_addr()
            .expect("stall status server address");
        let (closed_reply, reset_reply) = (closed.clone(), reset.clone());
        let status_handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = status_listener.accept().await else {
                    return;
                };
                let (closed_count, reset_count) = (closed_reply.clone(), reset_reply.clone());
                tokio::spawn(async move {
                    let mut request = [0u8; 1024];
                    let _ = socket.read(&mut request).await;
                    let stopped =
                        closed_count.load(Ordering::SeqCst) + reset_count.load(Ordering::SeqCst);
                    let body = stopped.to_string();
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(reply.as_bytes()).await;
                });
            }
        });
        Self {
            addr,
            status,
            closed,
            reset,
            accepted,
            handle,
            status_handle,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn status_url(&self) -> String {
        format!("http://{}", self.status)
    }

    /// Sockets closed by the client, plus HTTP/2 streams it reset.
    fn stopped(&self) -> usize {
        self.closed.load(Ordering::SeqCst) + self.reset.load(Ordering::SeqCst)
    }

    async fn wait_stopped(&self, n: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while self.stopped() < n {
            assert!(
                tokio::time::Instant::now() < deadline,
                "stall server stopped {} calls, expected at least {n}",
                self.stopped()
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn shutdown(self) {
        self.handle.abort();
        self.status_handle.abort();
    }
}

/// Waits until the stall server has closed every socket it accepted, so that
/// the stopped count before a child starts is exact. Returns that count.
fn settle(stall: &StallServer) -> usize {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let accepted = stall.accepted.load(Ordering::SeqCst);
        let closed = stall.closed.load(Ordering::SeqCst);
        if closed == accepted {
            return stall.stopped();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "stall server: {closed} of {accepted} sockets closed before the next child"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

const PY_DEADLINE_CANCEL: &str = r#"
import asyncio
import sys
import time
import urllib.request

sys.path.insert(0, __DIR__)
from generated_api import AsyncClient, Client
from generated_api.client import CancelledError, DeadlineExceededError

BASE_URL = __BASE_URL__
STATUS_URL = __STATUS_URL__
STOPPED_BEFORE = __STOPPED_BEFORE__


def fail(message):
    print(message, file=sys.stderr)
    sys.exit(1)


def stopped_count():
    with urllib.request.urlopen(STATUS_URL, timeout=2) as response:
        return int(response.read().decode())


def wait_stopped(expected):
    # The call must stop its socket or its stream while this process still runs.
    deadline = time.monotonic() + 5
    while stopped_count() < expected:
        if time.monotonic() > deadline:
            fail("call not stopped while the client runs, expected " + str(expected))
        time.sleep(0.025)


async def wait_stopped_async(expected):
    deadline = time.monotonic() + 5
    while stopped_count() < expected:
        if time.monotonic() > deadline:
            fail("call not stopped while the client runs, expected " + str(expected))
        await asyncio.sleep(0.025)


def check_sync_deadline():
    started = time.monotonic()
    with Client(BASE_URL) as client:
        try:
            client.list_collections(timeout=0.3)
        except DeadlineExceededError as error:
            if error.timeout != 0.3:
                fail("sync deadline attribute was " + repr(error.timeout))
        else:
            fail("sync deadline call returned")
        if time.monotonic() - started >= 3:
            fail("sync deadline call took too long")
        wait_stopped(STOPPED_BEFORE + 1)


async def check_async():
    async with AsyncClient(BASE_URL) as client:
        started = time.monotonic()
        try:
            await client.list_collections(timeout=0.3)
        except DeadlineExceededError:
            pass
        else:
            fail("async deadline call returned")
        if time.monotonic() - started >= 3:
            fail("async deadline call took too long")
        await wait_stopped_async(STOPPED_BEFORE + 2)

        event = asyncio.Event()
        asyncio.get_running_loop().call_later(0.3, event.set)
        started = time.monotonic()
        try:
            await client.list_collections(cancel_event=event)
        except CancelledError:
            pass
        else:
            fail("async cancel call returned")
        if time.monotonic() - started >= 3:
            fail("async cancel call took too long")
        await wait_stopped_async(STOPPED_BEFORE + 3)

        preset = asyncio.Event()
        preset.set()
        try:
            await client.list_collections(cancel_event=preset)
        except CancelledError:
            pass
        else:
            fail("pre-set cancel call returned")


check_sync_deadline()
asyncio.run(check_async())
print("python deadline and cancel ok")
"#;

fn generated_python_deadline_and_cancel(stall: &StallServer) {
    let stopped_before = settle(stall);
    let dir = unique_temp_dir("py-deadline-cancel");
    let pkg = dir.join("generated_api");
    write_output(&pkg, Lang::Py);
    let script = fill_case(PY_DEADLINE_CANCEL, stall, &dir, stopped_before);
    let output = super::spec_gen_e2e::run_generated_python(
        &pkg.join(".toolchain"),
        &["-c", &script],
        None,
        &[],
    )
    .expect("run generated Python deadline and cancel e2e");
    assert!(
        output.status.success(),
        "generated Python deadline and cancel e2e failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let _ = fs::remove_dir_all(&dir);
}

const TS_DEADLINE_CANCEL: &str = r#"
declare const process: { argv: string[]; exit(code?: number): never };
import { createLumenClient } from "./client";
import { CancelledError, DeadlineExceededError } from "./runtime";

const STATUS_URL = __STATUS_URL__;
const STOPPED_BEFORE = __STOPPED_BEFORE__;

async function expectReject(
  pending: Promise<unknown>,
  matches: (error: unknown) => boolean,
  label: string,
): Promise<void> {
  try {
    await pending;
  } catch (error) {
    if (matches(error)) {
      return;
    }
    throw new Error(label + ": wrong error " + String(error));
  }
  throw new Error(label + ": call returned");
}

async function stoppedCount(): Promise<number> {
  const response = await fetch(STATUS_URL);
  return Number(await response.text());
}

// The call must stop its socket while this process still runs.
async function waitStopped(expected: number): Promise<void> {
  const deadline = Date.now() + 5000;
  while ((await stoppedCount()) < expected) {
    if (Date.now() > deadline) {
      throw new Error("call not stopped while the client runs, expected " + expected);
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
}

async function main() {
  const client = createLumenClient({
    baseUrl: __BASE_URL__,
    transport: { targetConcurrency: 8, maxInFlightPerOrigin: 8, poolTimeoutMs: 5000 },
  });
  const started = Date.now();
  await expectReject(
    client.listCollections({ timeoutMs: 300 }),
    (error) => error instanceof DeadlineExceededError && error.timeoutMs === 300,
    "deadline",
  );
  await waitStopped(STOPPED_BEFORE + 1);
  const controller = new AbortController();
  setTimeout(() => controller.abort(), 300);
  await expectReject(
    client.listCollections({ signal: controller.signal }),
    (error) => error instanceof CancelledError,
    "abort",
  );
  await waitStopped(STOPPED_BEFORE + 2);
  await expectReject(
    client.listCollections({ signal: AbortSignal.abort() }),
    (error) => error instanceof CancelledError,
    "pre-aborted",
  );
  if (Date.now() - started > 3000) {
    throw new Error("calls took too long");
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
"#;

fn generated_typescript_deadline_and_cancel(stall: &StallServer) {
    require_command("node");
    require_command("tsc");

    let stopped_before = settle(stall);
    let dir = unique_temp_dir("ts-deadline-cancel");
    write_output(&dir, Lang::Ts);
    fs::write(
        dir.join("smoke_cancel.ts"),
        fill_case(TS_DEADLINE_CANCEL, stall, &dir, stopped_before),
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
    let node = Command::new("node")
        .arg(dist.join("smoke_cancel.js"))
        .output()
        .expect("run generated TypeScript deadline and cancel e2e");
    assert!(
        node.status.success(),
        "generated TypeScript deadline and cancel e2e failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&node.stdout),
        String::from_utf8_lossy(&node.stderr)
    );
    let _ = fs::remove_dir_all(&dir);
}

const RUST_MAIN_DEADLINE_CANCEL: &str = r#"
mod client;
mod models;

use std::time::{Duration, Instant};

const STATUS_URL: &str = __STATUS_URL__;
const STOPPED_BEFORE: usize = __STOPPED_BEFORE__;

fn fail(message: &str) -> ! {
    eprintln!("{message}");
    std::process::exit(1)
}

fn stopped_count() -> usize {
    reqwest::blocking::get(STATUS_URL)
        .and_then(|response| response.text())
        .expect("read the stall server closed count")
        .trim()
        .parse()
        .expect("the closed count is a number")
}

// The call must stop its socket while this process still runs.
fn wait_stopped(expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while stopped_count() < expected {
        if Instant::now() >= deadline {
            fail(&format!("rust: call not stopped while the client runs, expected {expected}, saw {}", stopped_count()));
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn main() {
    let client = client::Client::new(__BASE_URL__);

    let started = Instant::now();
    match client.list_collections_with(client::CallOptions {
        deadline: Some(Duration::from_millis(300)),
        cancel: None,
    }) {
        Err(client::ClientError::DeadlineExceeded(deadline))
            if deadline == Duration::from_millis(300) => {}
        _ => fail("rust deadline: expected DeadlineExceeded(300ms)"),
    }
    if started.elapsed() >= Duration::from_secs(3) {
        fail("rust deadline call took too long");
    }
    wait_stopped(STOPPED_BEFORE + 1);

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
    }) {
        Err(client::ClientError::Cancelled) => {}
        _ => fail("rust cancel: expected Cancelled"),
    }
    if started.elapsed() >= Duration::from_secs(3) {
        fail("rust cancel call took too long");
    }
    wait_stopped(STOPPED_BEFORE + 2);

    let preset = client::CancelToken::new();
    preset.cancel();
    match client.list_collections_with(client::CallOptions {
        deadline: None,
        cancel: Some(preset),
    }) {
        Err(client::ClientError::Cancelled) => {}
        _ => fail("rust pre-set cancel: expected Cancelled"),
    }
    println!("rust deadline and cancel ok");
}
"#;

fn generated_rust_deadline_and_cancel(stall: &StallServer) {
    require_command("cargo");

    let stopped_before = settle(stall);
    let dir = unique_temp_dir("rs-deadline-cancel");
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
    .expect("write generated Rust deadline and cancel Cargo.toml");
    fs::write(
        src.join("main.rs"),
        fill_case(RUST_MAIN_DEADLINE_CANCEL, stall, &dir, stopped_before),
    )
    .expect("write generated Rust deadline and cancel main");
    let output = Command::new("cargo")
        .arg("run")
        .arg("--quiet")
        .current_dir(&dir)
        .output()
        .expect("run generated Rust deadline and cancel e2e");
    assert!(
        output.status.success(),
        "generated Rust deadline and cancel e2e failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_clients_deadline_and_cancel_stop_the_call_with_typed_outcomes() {
    let stall = StallServer::start().await;
    generated_python_deadline_and_cancel(&stall);
    generated_typescript_deadline_and_cancel(&stall);
    generated_rust_deadline_and_cancel(&stall);
    stall.wait_stopped(7).await;
    let accepted = stall.accepted.load(Ordering::SeqCst);
    assert!(
        accepted >= 7,
        "stall server accepted {accepted} connections, expected at least 7"
    );
    stall.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_clients_cancel_negative_control_stalls_without_a_deadline() {
    let stall = StallServer::start().await;
    let base_url = stall.base_url();
    let dir = unique_temp_dir("py-negative-control");
    let pkg = dir.join("generated_api");
    write_output(&pkg, Lang::Py);
    let script = fill(
        r#"
import sys
sys.path.insert(0, __DIR__)
from generated_api import Client

with Client(__BASE_URL__) as client:
    client.list_collections()
"#,
        &base_url,
        &dir,
    );
    let toolchain = pkg.join(".toolchain");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result =
            super::spec_gen_e2e::run_generated_python(&toolchain, &["-c", &script], None, &[]);
        let _ = tx.send(result.is_ok());
    });
    // Start the one-second window only after the stall server has seen the
    // call. A slow start of uv or Python must not let the control pass.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while stall.accepted.load(Ordering::SeqCst) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the call without a deadline never reached the stall server"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        matches!(
            rx.recv_timeout(Duration::from_secs(1)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ),
        "a call without a deadline returned within 1 s"
    );
    assert_eq!(
        stall.stopped(),
        0,
        "the stall server saw a socket closed or a stream reset without a deadline"
    );
    stall.shutdown().await;
    let _ = rx.recv_timeout(Duration::from_secs(30));
    let _ = fs::remove_dir_all(&dir);
}
