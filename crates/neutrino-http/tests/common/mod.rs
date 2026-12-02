// Each test binary compiles this module and uses only part of it.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use neutrino_ctl::{Command, Config, DiscoveryRegistry};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tower::ServiceExt;

pub fn config() -> Config {
    Config {
        server_name: "example.org".to_string(),
        bind_addr: "127.0.0.1:0".to_string(),
        localpart: "alice".to_string(),
        ..Default::default()
    }
}

/// Build a router over a throwaway storage directory the test owns. The
/// returned `TempDir` MUST be held for the lifetime of the router — dropping
/// it deletes the database directory.
pub async fn test_router() -> (axum::Router, tempfile::TempDir) {
    let tmp = tempfile::TempDir::new().expect("create storage tempdir");
    let cfg = Config {
        storage_dir: tmp.path().to_path_buf(),
        ..config()
    };
    let store = std::sync::Arc::new(
        neutrino_store_sqlite::SqliteStore::open_in_dir(&cfg.storage_dir)
            .await
            .expect("open store"),
    );
    let app = neutrino_http::router(cfg, store).await.expect("router");
    (app, tmp)
}

/// `path`, with `query` appended when given.
pub fn with_query(path: &str, query: Option<&str>) -> String {
    match query {
        Some(q) => format!("{path}?{q}"),
        None => path.to_owned(),
    }
}

pub async fn get(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    drive(app, "GET", uri, None).await
}

pub async fn post(app: &axum::Router, uri: &str, body: &Value) -> (StatusCode, Value) {
    drive(app, "POST", uri, Some(body)).await
}

pub async fn put(app: &axum::Router, uri: &str, body: &Value) -> (StatusCode, Value) {
    drive(app, "PUT", uri, Some(body)).await
}

/// Send `body` (if any) as JSON to `uri` and return the status and JSON reply.
pub async fn drive(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<&Value>,
) -> (StatusCode, Value) {
    let builder = Request::builder().method(method).uri(uri);
    let req = match body {
        Some(b) => builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(b).unwrap())),
        None => builder.body(Body::empty()),
    };
    respond(app, req.unwrap()).await
}

/// Run `req` through `app`; an empty reply body reads as `Value::Null`.
pub async fn respond(app: &axum::Router, req: Request<Body>) -> (StatusCode, Value) {
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, value)
}

/// Reserve an ephemeral loopback port and free it, so a sidecar (which binds a
/// `SocketAddr` itself) can claim it. The small bind race is covered by
/// [`start_lb_node`]'s readiness wait.
async fn free_port() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    l.local_addr().unwrap()
}

/// A running homeserver + its `neutrino-lb` sidecar. Holds what must stay
/// alive: the command sender (dropping it shuts the server down) and the
/// storage tempdir (dropping it deletes the DB).
pub struct LbNode {
    /// Public name peers resolve to — the sidecar ingress address.
    pub server_name: String,
    /// Loopback base URL of the homeserver's own HTTP, for driving CSAPI.
    pub http_base: String,
    _cmd_tx: mpsc::UnboundedSender<Command>,
    _tmp: tempfile::TempDir,
}

/// Stand up one node: a homeserver whose federation runs over a sidecar on
/// `wire`, with the sidecar's ingress as the node's `server_name`. Returns once
/// the ingress relays to the homeserver.
pub async fn start_lb_node(localpart: &str, wire: neutrino_lb::WireKind) -> LbNode {
    // Pre-bound so we know its port; `serve()` consumes this listener directly.
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();

    let ingress = free_port().await;

    let tmp = tempfile::TempDir::new().unwrap();
    let server_name = ingress.to_string();
    let config = Config {
        server_name: server_name.clone(),
        // Unused: `serve()` binds the listener we pass, not `bind_addr`.
        bind_addr: "127.0.0.1:0".to_string(),
        localpart: localpart.to_string(),
        storage_dir: tmp.path().to_path_buf(),
        ..Default::default()
    };

    let lb = neutrino_lb::LbConfig {
        ingress_bind: ingress,
        wire,
        resolver: None,
        link: None,
        capture: None,
    };
    // A second egress with the same wire, used only to probe readiness.
    let (probe, _) = neutrino_lb::start(lb.clone()).unwrap();
    // Full homeserver stack (router + outbound federation sender pool).
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let store = std::sync::Arc::new(
            neutrino_store_sqlite::SqliteStore::open_in_dir(&config.storage_dir)
                .await
                .unwrap(),
        );

        let _ = neutrino_http::serve(
            http_listener,
            config,
            store,
            cmd_rx,
            std::sync::Arc::new(DiscoveryRegistry::new()),
            None,
            neutrino_event::EventPolicy::trusted_network(),
            Some(neutrino_lb::start(lb).unwrap()),
        )
        .await;
    });

    // Wait for the homeserver first: until `serve` runs the ingress is unbound,
    // and a CoAP probe sent then waits out a full retransmit timeout.
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(format!("http://{http_addr}/_matrix/client/versions"))
        .send()
        .await
        .expect("homeserver versions request");
    wait_for_ingress(&probe, &server_name).await;

    LbNode {
        server_name,
        http_base: format!("http://{http_addr}"),
        _cmd_tx: cmd_tx,
        _tmp: tmp,
    }
}

/// Wait until the sidecar ingress at `server_name` relays a federation request
/// to its homeserver: the homeserver answers the unrouted probe path with a 404,
/// while a wire failure (ingress not yet bound) is the egress's 502.
pub async fn wait_for_ingress(probe: &neutrino_lb::Egress, server_name: &str) {
    let ready = async {
        loop {
            let req = axum::http::Request::get(format!(
                "http://{server_name}/_matrix/federation/v1/version"
            ))
            .body(Vec::new())
            .unwrap();
            if probe.send(req).await.status() != axum::http::StatusCode::BAD_GATEWAY {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), ready)
        .await
        .unwrap_or_else(|_| panic!("sidecar ingress {server_name} never became ready"));
}
