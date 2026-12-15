use std::sync::Arc;

use axum::Router;
use neutrino_store_sqlite::SqliteStore;
use ruma::OwnedServerName;
use tempfile::TempDir;

/// A store over a throwaway directory; hold the `TempDir` as long as the store.
pub(crate) async fn fresh_store() -> (Arc<SqliteStore>, TempDir) {
    let tmp = TempDir::new().expect("create tempdir");
    let store = SqliteStore::open_in_dir(tmp.path())
        .await
        .expect("open store");
    (Arc::new(store), tmp)
}

/// Bind an axum stub on an ephemeral localhost port and return its
/// `ServerName` (`127.0.0.1:{port}`) — exactly what the outbound resolver
/// turns into `http://…`. The listener is bound before the task spawns, so
/// the OS accept queue absorbs an immediate client connect (no readiness
/// race).
pub(crate) async fn spawn_stub(app: Router) -> OwnedServerName {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("127.0.0.1:{port}").parse().unwrap()
}

/// A `ServerName` for a port nothing listens on: bind to grab a free port,
/// then drop the listener so every connect attempt is refused.
pub(crate) async fn dead_peer() -> OwnedServerName {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    format!("127.0.0.1:{port}").parse().unwrap()
}
