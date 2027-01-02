//! Contract-test harness for hustsync-manager.
//!
//! Centralises router construction and assertion helpers so that every
//! contract-test file (trivial_gets, workers, cmd, tls, …) can `use
//! super::contract::*` and focus only on the HTTP assertions it owns.
//!
//! Design rationale:
//! - A single `spawn_manager()` prevents copy-paste router construction across
//!   N test files.  Any change to the Manager API only needs to be updated here.
//! - `assert_json_eq_masked` replaces volatile field values (timestamps,
//!   request IDs) with a deterministic placeholder before comparison, so those
//!   fields never become a flake source.
//! - Fixture files are loaded from the committed tree so that the expected JSON
//!   is versioned alongside the tests that assert it.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, dead_code)]

use axum::Router;
use axum_server::tls_rustls::RustlsConfig;
use hustsync_config_parser::{ManagerConfig, ManagerFileConfig, ManagerServerConfig};
use hustsync_manager::Manager;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::task::JoinHandle;

// ---------------------------------------------------------------------------
// Router construction
// ---------------------------------------------------------------------------

/// Build an in-process `Router` backed by a fresh redb in a tempdir.
///
/// Callers drive the router via `tower::ServiceExt::oneshot` and never need
/// to bind a real socket, which keeps tests fast and port-collision-free.
/// The `TempDir` must be kept alive for the duration of the test; drop it
/// at the end of the test body.
pub fn spawn_manager() -> (Router, TempDir) {
    let (manager, dir) = manager_with(None);
    (manager.make_router(), dir)
}

/// A manager on a fresh redb with the given `[metrics]`, listening on an ephemeral port when run.
pub fn manager_with(metrics: Option<toml::Table>) -> (Arc<Manager>, TempDir) {
    let dir = TempDir::new().expect("create tempdir");
    let manager = Manager::new(config(&dir.path().join("test.db"), metrics))
        .expect("manager_with: Manager::new failed");
    (Arc::new(manager), dir)
}

/// A plain-HTTP config on an ephemeral port with its redb at `db`.
pub fn config(db: &Path, metrics: Option<toml::Table>) -> Arc<ManagerConfig> {
    Arc::new(ManagerConfig {
        debug: false,
        alert: None,
        log: None,
        metrics,
        server: ManagerServerConfig {
            addr: "127.0.0.1".to_string(),
            port: 0,
            ssl_cert: String::new(),
            ssl_key: String::new(),
        },
        files: ManagerFileConfig {
            status_file: String::new(),
            db_type: "redb".to_string(),
            db_file: db.to_string_lossy().into_owned(),
            ca_cert: String::new(),
        },
    })
}

/// Start a real TLS listener backed by a self-signed certificate generated
/// in memory via `rcgen`.
///
/// Returns `(addr, handle, cert_der)` where:
/// - `addr` — the ephemeral socket address the server is actually listening on.
/// - `handle` — a `JoinHandle` for the server task; drop or abort it after the
///   test to release the port.
/// - `cert_der` — the DER-encoded self-signed certificate so callers can
///   construct a `reqwest::Certificate` that trusts only this server.
///
/// No PEM or DER files are written to disk.  Certificate generation, TLS
/// configuration, and trust anchoring all happen in memory, which keeps the
/// test environment hermetic and avoids secret-scanner false positives.
pub async fn spawn_manager_tls() -> (SocketAddr, JoinHandle<()>, Vec<u8>) {
    // ------------------------------------------------------------------ cert
    // Generate a minimal two-certificate PKI in memory: a self-signed CA and
    // a leaf certificate valid for 127.0.0.1 and localhost. The manager serves
    // the leaf; the test trusts the CA. A single self-signed cert cannot
    // satisfy every backend: rustls/webpki rejects a CA cert used as the
    // server end-entity (CaUsedAsEndEntity) and Windows chain building
    // rejects a non-CA trust anchor (UnknownIssuer), so the CA/leaf split is
    // required for the contract test to run on all platforms.
    let ca_key = rcgen::KeyPair::generate().expect("rcgen: generate CA key pair");
    let mut ca_params =
        rcgen::CertificateParams::new(Vec::new()).expect("rcgen: CA certificate params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::DigitalSignature,
    ];
    let ca_cert = ca_params
        .self_signed(&ca_key)
        .expect("rcgen: self-signed CA cert");

    let leaf_key = rcgen::KeyPair::generate().expect("rcgen: generate leaf key pair");
    let mut leaf_params =
        rcgen::CertificateParams::new(vec!["127.0.0.1".to_string(), "localhost".to_string()])
            .expect("rcgen: leaf certificate params");
    leaf_params.key_usages = vec![
        rcgen::KeyUsagePurpose::DigitalSignature,
        rcgen::KeyUsagePurpose::KeyEncipherment,
    ];
    leaf_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let leaf_cert = leaf_params
        .signed_by(&leaf_key, &ca_cert, &ca_key)
        .expect("rcgen: leaf signed by CA");

    let cert_pem = leaf_cert.pem().into_bytes();
    let key_pem = leaf_key.serialize_pem().into_bytes();
    // Keep the CA DER bytes for the reqwest trust anchor.
    let cert_der = ca_cert.der().to_vec();

    // --------------------------------------------------------------- manager
    let dir = TempDir::new().expect("create tempdir for TLS manager");
    let db_path = dir.path().join("test.db");

    let config = Arc::new(ManagerConfig {
        debug: false,
        alert: None,
        log: None,
        metrics: None,
        server: ManagerServerConfig {
            addr: "127.0.0.1".to_string(),
            port: 0,
            ssl_cert: String::new(),
            ssl_key: String::new(),
        },
        files: ManagerFileConfig {
            status_file: String::new(),
            db_type: "redb".to_string(),
            db_file: db_path.to_string_lossy().into_owned(),
            ca_cert: String::new(),
        },
    });

    let manager = Manager::new(config).expect("spawn_manager_tls: Manager::new failed");
    let router = Arc::new(manager).make_router();

    // --------------------------------------------------------------- socket
    // Bind to port 0 first so the OS picks a free port; then hand the fd to
    // axum-server so the actual port is known before we return.
    let listener =
        std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port for TLS manager");
    listener
        .set_nonblocking(true)
        .expect("set_nonblocking on TLS listener");
    let addr = listener
        .local_addr()
        .expect("get local addr of TLS listener");

    // ------------------------------------------------------------------ TLS
    let tls_config = RustlsConfig::from_pem(cert_pem, key_pem)
        .await
        .expect("RustlsConfig::from_pem failed");

    // ----------------------------------------------------------------- serve
    let handle = tokio::spawn(async move {
        // `_dir` is moved in so the tempdir lives as long as the server task.
        let _dir = dir;
        axum_server::from_tcp_rustls(listener, tls_config)
            .expect("from_tcp_rustls: failed to create server")
            .serve(router.into_make_service())
            .await
            .expect("TLS server error");
    });

    (addr, handle, cert_der)
}

// ---------------------------------------------------------------------------
// Fixture loader
// ---------------------------------------------------------------------------

/// Load a JSON fixture relative to `tests/fixtures/http/`.
///
/// `rel` is a path like `"ping/response.json"`.  The function walks up from
/// the Cargo manifest dir so it works regardless of the working directory
/// the test runner chooses.
pub fn load_fixture(rel: &str) -> serde_json::Value {
    let manifest_dir =
        std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR must be set by cargo test");
    let full = Path::new(&manifest_dir)
        .join("tests")
        .join("fixtures")
        .join("http")
        .join(rel);
    let bytes = std::fs::read(&full)
        .unwrap_or_else(|e| panic!("load_fixture: cannot read {}: {}", full.display(), e));
    serde_json::from_slice(&bytes)
        .unwrap_or_else(|e| panic!("load_fixture: invalid JSON in {}: {}", full.display(), e))
}

// ---------------------------------------------------------------------------
// Masked JSON equality
// ---------------------------------------------------------------------------

/// Assert that `got` equals `want` after masking volatile fields.
///
/// For each field name in `masks` (e.g. `"last_online"`, `"last_register"`,
/// `"request_id"`), the helper finds every occurrence of `"<field>": <value>`
/// in the serialised JSON and replaces the value with the string `"__masked__"`
/// before comparing.  This makes timestamps and random IDs non-flaky without
/// hiding structural differences.
///
/// Both `got` and `want` are normalised through the same mask so that fixtures
/// can contain any placeholder for the masked fields.
pub fn assert_json_eq_masked(got: &serde_json::Value, want: &serde_json::Value, masks: &[&str]) {
    let got_masked = mask_value(got, masks);
    let want_masked = mask_value(want, masks);

    if got_masked != want_masked {
        panic!(
            "JSON mismatch after masking {:?}.\n  got  = {}\n  want = {}",
            masks,
            serde_json::to_string_pretty(&got_masked).unwrap(),
            serde_json::to_string_pretty(&want_masked).unwrap(),
        );
    }
}

/// Recursively walk a `serde_json::Value` and replace the *values* of any
/// object key whose name appears in `masks` with `"__masked__"`.
fn mask_value(v: &serde_json::Value, masks: &[&str]) -> serde_json::Value {
    match v {
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, val) in map {
                if masks.contains(&k.as_str()) {
                    out.insert(k.clone(), serde_json::Value::String("__masked__".into()));
                } else {
                    out.insert(k.clone(), mask_value(val, masks));
                }
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(|e| mask_value(e, masks)).collect())
        }
        other => other.clone(),
    }
}

// ---------------------------------------------------------------------------
// HTTP helpers shared across test files
// ---------------------------------------------------------------------------

/// Convenience wrapper: read the full body of an axum response into a byte vector.
pub async fn body_bytes(resp: axum::response::Response) -> Vec<u8> {
    let b = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body_bytes: failed to read body");
    b.to_vec()
}

/// Read the response body and parse it as a `serde_json::Value`.
pub async fn body_json(resp: axum::response::Response) -> serde_json::Value {
    let b = body_bytes(resp).await;
    serde_json::from_slice(&b).expect("body_json: response is not valid JSON")
}
