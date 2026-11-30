//! Proves the embedded DB persists across an `AppState`/router drop+reopen on
//! the same `storage_dir` — the core guarantee of the configurable-storage work.

use axum::http::StatusCode;
use neutrino_ctl::Config;
use neutrino_http::router;
use serde_json::json;
// oneshot

mod common;
use common::{config, drive};

fn config_in(dir: &std::path::Path) -> Config {
    Config {
        storage_dir: dir.to_path_buf(),
        ..config()
    }
}

#[tokio::test]
async fn room_survives_restart_on_same_storage_dir() {
    let tmp = tempfile::TempDir::new().expect("tempdir");
    let cfg = config_in(tmp.path());

    // First boot: create a room.
    let store = std::sync::Arc::new(
        neutrino_store_sqlite::SqliteStore::open_in_dir(&cfg.storage_dir)
            .await
            .expect("open store"),
    );
    let app1 = router(cfg.clone(), store).await.expect("router boot 1");
    let (status, body) = drive(
        &app1,
        "POST",
        "/_matrix/client/v3/createRoom",
        Some(&json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "createRoom failed: {body}");
    let room_id = body["room_id"].as_str().expect("room_id").to_string();
    drop(app1); // close the pools so the DB file is fully released

    // Second boot on the SAME directory: the room must still be there.
    let store = std::sync::Arc::new(
        neutrino_store_sqlite::SqliteStore::open_in_dir(&cfg.storage_dir)
            .await
            .expect("open store"),
    );
    let app2 = router(cfg, store).await.expect("router boot 2");
    let (status, state) = drive(
        &app2,
        "GET",
        &format!("/_matrix/client/v3/rooms/{room_id}/state"),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "state read after restart failed: {state}"
    );
    let has_create = state
        .as_array()
        .expect("state array")
        .iter()
        .any(|e| e["type"] == "m.room.create");
    assert!(has_create, "m.room.create missing after restart: {state}");
}
