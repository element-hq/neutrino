use super::{
    AppState, Command, Config, ControlFlow, DiscoveryRegistry, Event, EventPolicy, OwnedUserId,
    StatusCode, TcpListener, Value, build_initial_events, build_router, create_content, dispatch,
    handle, invite_targets, join_rule_for, mpsc,
};
use neutrino_store_sqlite::SqliteStore;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

/// The wire mirror must keep an extensions object that carries *only*
/// receipts. An emptiness predicate that knows only to-device and e2ee
/// drops the whole object for a receipts-only response, silently
/// discarding the synthesised receipt at the JSON edge.
#[test]
fn wire_keeps_a_receipts_only_extensions_object() {
    use ruma::api::client::sync::sync_events::msc4186;

    let mut resp = msc4186::Response::new("1".to_owned());
    resp.extensions.receipts.rooms.insert(
        ruma::room_id!("!r:example.org").to_owned(),
        ruma::serde::Raw::new(&json!({ "type": "m.receipt", "content": {} }))
            .expect("raw receipt")
            .cast_unchecked(),
    );

    let wire = serde_json::to_value(super::SyncResponseWire::from(resp)).expect("serialise");
    assert!(
        wire["extensions"]["receipts"]["rooms"]
            .get("!r:example.org")
            .is_some(),
        "receipts must survive the wire mirror: {wire}"
    );
}

fn test_config(tmp: &TempDir) -> Config {
    Config {
        server_name: "127.0.0.1".to_string(),
        bind_addr: "127.0.0.1:0".to_string(),
        localpart: "alice".to_string(),
        storage_dir: tmp.path().to_path_buf(),
        ..Default::default()
    }
}

/// A throwaway `AppState` over a fresh temp-dir store. `dispatch` takes a
/// state handle (for future server-directed commands); these tests only
/// exercise the lifecycle arms, so the state is constructed but unused.
async fn test_state() -> (AppState<SqliteStore>, TempDir) {
    let tmp = TempDir::new().expect("tempdir");
    let store = Arc::new(
        SqliteStore::open_in_dir(tmp.path())
            .await
            .expect("open store"),
    );
    let state = AppState::from_store(test_config(&tmp), store);
    (state, tmp)
}

/// Peers reach the federation router through lb's ingress, so it must not
/// serve the Client-Server API, not even through `..` traversal.
#[tokio::test]
async fn federation_router_serves_no_client_api() {
    use tower::ServiceExt;
    let tmp = TempDir::new().expect("tempdir");
    let store = Arc::new(SqliteStore::open_in_dir(tmp.path()).await.expect("open"));
    let router = super::federation_router(&AppState::from_store(test_config(&tmp), store));
    for path in [
        "/_matrix/client/v3/capabilities",
        "/_matrix/federation/v1/../../client/v3/capabilities",
    ] {
        let request = axum::http::Request::get(path)
            .body(axum::body::Body::empty())
            .expect("request");
        let response = router.clone().oneshot(request).await.expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }
}

/// `/_matrix/key/v2/server`: on a signed deployment it serves the node
/// key under `ed25519:1` with a signature block; on a trusted network
/// (no signer) it answers 404 — there are no keys to serve, by design.
#[tokio::test]
async fn server_keys_served_iff_signed_deployment() {
    use tower::ServiceExt;
    let secret = [7u8; 32];
    let signer = neutrino_event::EventSigner::new(&secret, "127.0.0.1");
    let expected_key = neutrino_event::event_id::b64_unpadded(&signer.public_key());

    let request = || {
        axum::http::Request::builder()
            .uri("/_matrix/key/v2/server")
            .body(axum::body::Body::empty())
            .expect("request")
    };

    // Signed deployment: key + signature present.
    let tmp = TempDir::new().expect("tempdir");
    let store = Arc::new(SqliteStore::open_in_dir(tmp.path()).await.expect("open"));
    let state = AppState::from_store_with_discovery(
        test_config(&tmp),
        store,
        Arc::new(DiscoveryRegistry::new()),
        EventPolicy::new(
            neutrino_event::EventSecurity::Signed {
                signer: Arc::new(signer),
                resolver: Arc::new(neutrino_event::NodeIdKeyResolver),
            },
            Arc::new(neutrino_event::RoomVersions::base_only()),
        ),
        None,
    );
    let response = build_router(&state)
        .oneshot(request())
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let v: Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(v["server_name"], "127.0.0.1");
    assert_eq!(
        v["verify_keys"][neutrino_event::SIGNING_KEY_ID]["key"],
        json!(expected_key)
    );
    assert!(
        v["signatures"]["127.0.0.1"][neutrino_event::SIGNING_KEY_ID].is_string(),
        "key response must be signed JSON"
    );
    assert!(v["valid_until_ts"].is_u64());

    // Trusted network: no keys exist.
    let (state, _tmp) = test_state().await;
    let response = build_router(&state)
        .oneshot(request())
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn router_bails_on_invalid_federation_proxy() {
    // A malformed proxy must fail startup, not silently degrade to direct
    // federation.
    let tmp = TempDir::new().expect("tempdir");
    let mut config = test_config(&tmp);
    config.federation_proxy = Some("not a url".to_string());
    let store = Arc::new(
        SqliteStore::open_in_dir(tmp.path())
            .await
            .expect("open store"),
    );
    let err = super::router(config, store)
        .await
        .expect_err("invalid federation_proxy must abort startup");
    assert!(
        matches!(err, super::StartupError::InvalidFederationProxy(_)),
        "got {err:?}"
    );
}

/// Captures event messages so the abort-guard tests can assert on what was
/// (and wasn't) logged without pulling in `tracing-subscriber`.
struct CapturingSubscriber(Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::Subscriber for CapturingSubscriber {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct MessageVisitor(String);
        impl tracing::field::Visit for MessageVisitor {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut visitor = MessageVisitor(String::new());
        event.record(&mut visitor);
        self.0.lock().expect("capture lock").push(visitor.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn dropped_request_logs_abort_and_completed_request_does_not() {
    use tower::ServiceExt;

    let messages = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _guard = tracing::subscriber::set_default(CapturingSubscriber(messages.clone()));

    let router = axum::Router::new()
        .route(
            "/hang",
            axum::routing::get(std::future::pending::<&'static str>),
        )
        .route("/ok", axum::routing::get(|| async { "ok" }))
        .layer(axum::middleware::from_fn(super::log_aborted_requests));
    let req = |path: &str| {
        axum::extract::Request::builder()
            .uri(path)
            .body(axum::body::Body::empty())
            .expect("request")
    };

    // A request that completes must not fire the guard.
    let response = router.clone().oneshot(req("/ok")).await.expect("response");
    assert_eq!(response.status(), super::StatusCode::OK);
    assert!(
        messages
            .lock()
            .expect("capture lock")
            .iter()
            .all(|m| !m.contains("aborted")),
        "completed request must not log an abort"
    );

    // Dropping an in-flight request (client hung up mid long-poll) must.
    let mut in_flight = Box::pin(router.oneshot(req("/hang")));
    tokio::time::timeout(Duration::from_millis(50), &mut in_flight)
        .await
        .expect_err("/hang must still be in flight");
    drop(in_flight);
    assert!(
        messages
            .lock()
            .expect("capture lock")
            .iter()
            .any(|m| m.contains("request aborted by client before a response was written")),
        "dropped request must log an abort"
    );
}

#[tokio::test]
async fn user_directory_search_matches_discovered_peers() {
    use neutrino_ctl::DiscoveredPeer;

    let (state, _tmp) = test_state().await;
    let reg = state.discovery();
    let mk = |dn: &str| DiscoveredPeer {
        localpart: "n".to_string(),
        display_name: dn.to_string(),
        last_seen_ms: 0,
    };
    reg.upsert("nodealice".to_string(), mk("Alice"));
    reg.upsert("nodebob".to_string(), mk("Bob"));

    let body = super::user_directory_search(
        axum::extract::State(state.clone()),
        axum::Json(super::SearchRequest {
            search_term: "ali".to_string(),
            limit: 10,
        }),
    )
    .await
    .0;

    assert_eq!(body["limited"], serde_json::json!(false));
    let results = body["results"].as_array().expect("results array");
    assert_eq!(results.len(), 1);
    // user_id is rebuilt from the peer's localpart + server_name (the key).
    assert_eq!(results[0]["user_id"], serde_json::json!("@n:nodealice"));
    assert_eq!(results[0]["display_name"], serde_json::json!("Alice"));
}

#[tokio::test]
async fn user_directory_search_honours_limit_and_flags_truncation() {
    use neutrino_ctl::DiscoveredPeer;

    let (state, _tmp) = test_state().await;
    let reg = state.discovery();
    for i in 0..3 {
        reg.upsert(
            format!("node{i}"),
            DiscoveredPeer {
                localpart: "n".to_string(),
                display_name: format!("Peer {i}"),
                last_seen_ms: 0,
            },
        );
    }

    let body = super::user_directory_search(
        axum::extract::State(state.clone()),
        axum::Json(super::SearchRequest {
            search_term: "peer".to_string(),
            limit: 2,
        }),
    )
    .await
    .0;

    assert_eq!(body["limited"], serde_json::json!(true));
    assert_eq!(body["results"].as_array().expect("results").len(), 2);
}

#[tokio::test]
async fn profile_default_then_persisted_display_name() {
    let (state, _tmp) = test_state().await;
    // test_config: localpart "alice", server_name "127.0.0.1".
    let self_id = "@alice:127.0.0.1".to_string();

    // Unset → product default "Neutrino".
    let body = super::profile(
        axum::extract::State(state.clone()),
        axum::extract::Path(self_id.clone()),
    )
    .await
    .0;
    assert_eq!(body["displayname"], json!("Neutrino"));

    // Persist via PUT, then GET reflects it (and survives in the store).
    super::put_display_name(
        axum::extract::State(state.clone()),
        axum::extract::Path(self_id.clone()),
        axum::Json(super::SetDisplayNameRequest {
            displayname: "Zaphod".to_string(),
        }),
    )
    .await;
    let body = super::profile(
        axum::extract::State(state.clone()),
        axum::extract::Path(self_id),
    )
    .await
    .0;
    assert_eq!(body["displayname"], json!("Zaphod"));
}

#[tokio::test]
async fn put_display_name_persists_and_pulses_readvertise() {
    use neutrino_store::IdentityStore;
    let (state, _tmp) = test_state().await;
    // Wire a display-name watch as the embedded path (serve) would.
    let (tx, mut rx) = super::watch::channel(String::new());
    super::lock_app(&state).display_name_tx = Some(tx);

    super::put_display_name(
        axum::extract::State(state.clone()),
        axum::extract::Path("@alice:127.0.0.1".to_string()),
        axum::Json(super::SetDisplayNameRequest {
            displayname: "Ford".to_string(),
        }),
    )
    .await;

    // Persisted in the store …
    let store = super::lock_app(&state).store.clone();
    let stored = store.get_display_name().await.expect("get");
    assert_eq!(stored, Some("Ford".to_string()));
    // … and pulsed to the re-advertise watch.
    assert!(rx.has_changed().expect("sender alive"));
    assert_eq!(*rx.borrow_and_update(), "Ford");
}

#[tokio::test]
async fn profile_resolves_peer_from_registry_and_unknown_is_empty() {
    use neutrino_ctl::DiscoveredPeer;
    let (state, _tmp) = test_state().await;
    state.discovery().upsert(
        "peernode".to_string(),
        DiscoveredPeer {
            localpart: "n".to_string(),
            display_name: "Trillian".to_string(),
            last_seen_ms: 0,
        },
    );

    let body = super::profile(
        axum::extract::State(state.clone()),
        axum::extract::Path("@n:peernode".to_string()),
    )
    .await
    .0;
    assert_eq!(body["displayname"], json!("Trillian"));

    // An unknown remote user → empty profile.
    let body = super::profile(
        axum::extract::State(state.clone()),
        axum::extract::Path("@x:unknownserver".to_string()),
    )
    .await
    .0;
    assert_eq!(body, json!({}));
}

/// A host-owned field reaches `/profile`; entries that do not parse are
/// dropped without losing the rest.
#[tokio::test]
async fn replaced_profile_field_is_served_by_profile() {
    let (state, _tmp) = test_state().await;
    let replace = Command::ReplaceProfileField {
        field: "org.matrix.msc4426.status".to_owned(),
        values: std::collections::HashMap::from([
            (
                "@n:peernode".to_owned(),
                r#"{"text":"12 m away","emoji":"12 m"}"#.to_owned(),
            ),
            ("@n:badjson".to_owned(), "{".to_owned()),
            ("not a user".to_owned(), "{}".to_owned()),
        ]),
    };
    assert_eq!(handle(replace, &state), ControlFlow::Continue(()));

    let body = super::profile(
        axum::extract::State(state.clone()),
        axum::extract::Path("@n:peernode".to_string()),
    )
    .await
    .0;
    assert_eq!(
        body,
        json!({ "org.matrix.msc4426.status": {"text": "12 m away", "emoji": "12 m"} })
    );
    let fields = super::lock_app(&state)
        .sync_state
        .host_profiles
        .borrow()
        .clone();
    assert_eq!(fields[&"org.matrix.msc4426.status".into()].len(), 1);
}

#[tokio::test]
async fn handle_shutdown_breaks() {
    // Shutdown is the only terminal command.
    let (state, _tmp) = test_state().await;
    assert_eq!(handle(Command::Shutdown, &state), ControlFlow::Break(()));
}

#[tokio::test]
async fn handle_kick_backoff_continues_and_pulses_kick() {
    // Non-terminal: the dispatch loop must keep running (Continue, not Break)
    // and must NOT fire the shutdown token. The observable effect is that the
    // shared kick signal changes, so destination tasks see the kick.
    let (state, _tmp) = test_state().await;
    let kick_rx = state.subscribe_kick();
    assert_eq!(
        handle(Command::KickBackoff, &state),
        ControlFlow::Continue(())
    );
    assert!(
        kick_rx.has_changed().expect("kick sender is alive"),
        "KickBackoff must pulse the shared kick signal"
    );
}

#[tokio::test]
async fn dispatch_returns_on_shutdown() {
    let (state, _tmp) = test_state().await;
    let (tx, rx) = mpsc::unbounded_channel();
    tx.send(Command::Shutdown).unwrap();
    tokio::time::timeout(Duration::from_secs(1), dispatch(rx, state))
        .await
        .expect("dispatch must return promptly on Shutdown, not hang");
}

#[tokio::test]
async fn dispatch_returns_when_all_senders_dropped() {
    let (state, _tmp) = test_state().await;
    let (tx, rx) = mpsc::unbounded_channel::<Command>();
    drop(tx);
    tokio::time::timeout(Duration::from_secs(1), dispatch(rx, state))
        .await
        .expect("dispatch must return promptly when the channel closes, not hang");
}

#[tokio::test]
async fn serve_stops_when_shutdown_command_sent() {
    // End-to-end: a Shutdown command must actually drive `serve` to return
    // via the graceful-shutdown wiring — not just the dispatch helper in
    // isolation. A regression that dropped/mis-wired the receiver would hang
    // here and trip the timeout.
    //
    // We seed an outbox row destined for a silent peer so the sender supervisor
    // spawns a live per-destination task. The key regression this pins is that
    // a live sender task does NOT block `serve` from returning after
    // `Command::Shutdown`. (That the supervisor actually aborts its children
    // is pinned by `sender::tests::supervisor_returns_on_shutdown`.)
    use neutrino_event::ROOM_VERSION_ID;
    use neutrino_event::event_builder::EventBuilder;
    use neutrino_store::{EventStore, RoomStore};

    let tmp = TempDir::new().expect("tempdir");
    // No startup jitter: the per-destination task dials straight away.
    let config = Config {
        startup_jitter: Duration::ZERO,
        ..test_config(&tmp)
    };

    // Open the store and seed one outbox row to a peer that accepts the
    // connection but never answers, so the delivery attempt stays in flight.
    let silent_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind silent");
    let silent_port = silent_listener.local_addr().expect("addr").port();
    let silent_peer: ruma::OwnedServerName = format!("127.0.0.1:{silent_port}")
        .parse()
        .expect("parse server name");

    let store = Arc::new(
        SqliteStore::open_in_dir(tmp.path())
            .await
            .expect("open store"),
    );
    // Build a minimal room so we can persist a message event.
    let sender: ruma::OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
    let create = EventBuilder::new(
        sender.clone(),
        "m.room.create".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .state_key(String::new())
    .content(serde_json::json!({ "room_version": ROOM_VERSION_ID }))
    .build()
    .expect("build create");
    let room_id = create.room_id.clone();
    store.create_room(&create, &[]).await.expect("create_room");
    // Persist a message event to the silent peer's outbox — this is what makes
    // the sender supervisor spawn a per-destination task.
    let msg = EventBuilder::new(
        sender,
        "m.room.message".to_owned(),
        neutrino_event::base_version().clone(),
    )
    .room_id(room_id)
    .content(serde_json::json!({ "msgtype": "m.text", "body": "hi" }))
    .prev_events(vec![create.event_id])
    .build()
    .expect("build msg");
    store
        .persist_event(&msg, &[&*silent_peer])
        .await
        .expect("persist_event");

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (tx, rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(super::serve(
        listener,
        config,
        store,
        rx,
        Arc::new(super::DiscoveryRegistry::new()),
        None,
        EventPolicy::trusted_network(),
        None,
    ));

    // The peer's inbound connection proves the supervisor spawned the
    // per-destination task and it is mid-delivery.
    let _conn = tokio::time::timeout(Duration::from_secs(5), silent_listener.accept())
        .await
        .expect("sender must dial the silent peer")
        .expect("accept");

    tx.send(Command::Shutdown).expect("send shutdown");
    let joined = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("serve must return after a Shutdown command even with a live sender task");
    joined
        .expect("serve task must not panic")
        .expect("serve must return Ok after graceful shutdown");
}

#[test]
fn join_rule_explicit_preset_wins_over_visibility() {
    // An explicit preset overrides visibility entirely.
    assert_eq!(
        join_rule_for(&json!({ "preset": "public_chat", "visibility": "private" })),
        "public"
    );
    assert_eq!(
        join_rule_for(&json!({ "preset": "private_chat", "visibility": "public" })),
        "invite"
    );
    assert_eq!(
        join_rule_for(&json!({ "preset": "trusted_private_chat" })),
        "invite"
    );
}

#[test]
fn join_rule_derived_from_visibility_when_no_preset() {
    assert_eq!(join_rule_for(&json!({ "visibility": "public" })), "public");
    assert_eq!(join_rule_for(&json!({ "visibility": "private" })), "invite");
}

#[test]
fn join_rule_defaults_to_invite() {
    // No preset, no visibility ⇒ private (invite-only), and an
    // unrecognised preset is treated conservatively as invite-only.
    assert_eq!(join_rule_for(&json!({})), "invite");
    assert_eq!(
        join_rule_for(&json!({ "preset": "weird_preset" })),
        "invite"
    );
}

#[test]
fn invite_targets_skips_self_and_malformed() {
    let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
    let body = json!({
        "invite": [
            "@bob:127.0.0.1",
            "@alice:127.0.0.1", // self — skipped
            "not-a-user-id",    // malformed — skipped
            "@carol:remote.example",
            42,                 // wrong type — skipped
        ]
    });
    let targets: Vec<String> = invite_targets(&sender, &body)
        .into_iter()
        .map(|u| u.to_string())
        .collect();
    assert_eq!(targets, ["@bob:127.0.0.1", "@carol:remote.example"]);
}

#[test]
fn create_content_trusted_private_chat_makes_invitees_additional_creators() {
    let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
    let version = neutrino_event::room_version::base_version();
    let invite = json!([
        "@carol:remote.example",
        "@bob:127.0.0.1",
        "@alice:127.0.0.1", // creator: never an additional creator
        "@bob:127.0.0.1",   // duplicate
    ]);

    let content = create_content(
        &sender,
        &json!({ "preset": "trusted_private_chat", "invite": invite }),
        version,
    );
    assert_eq!(content["room_version"], version.id);
    assert_eq!(
        content["additional_creators"],
        json!(["@bob:127.0.0.1", "@carol:remote.example"])
    );

    // Any other preset (or none), or the preset with nobody invited: the
    // field is absent, not an empty array.
    for body in [
        json!({ "preset": "private_chat", "invite": invite }),
        json!({ "invite": invite }),
        json!({ "preset": "trusted_private_chat" }),
        json!({ "preset": "trusted_private_chat", "invite": ["@alice:127.0.0.1"] }),
    ] {
        let content = create_content(&sender, &body, version);
        assert!(content.get("additional_creators").is_none(), "{body}");
        assert_eq!(content["room_version"], version.id);
    }
}

#[test]
fn create_content_unions_client_additional_creators_with_the_preset() {
    // The preset's invitee-creators are unioned with any the client named
    // in `creation_content`, never substituted for them; malformed entries
    // and the creator itself are dropped rather than emitted (rule 1.4
    // would otherwise reject the create event outright).
    let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
    let version = neutrino_event::base_version();

    let content = create_content(
        &sender,
        &json!({
            "preset": "trusted_private_chat",
            "invite": ["@bob:remote.example"],
            "creation_content": { "additional_creators": ["@carol:remote.example"] },
        }),
        version,
    );
    assert_eq!(
        content["additional_creators"],
        json!(["@bob:remote.example", "@carol:remote.example"]),
        "both the preset's invitees and the client's entries survive"
    );

    // Honoured without the preset too, and deduped against it.
    let content = create_content(
        &sender,
        &json!({
            "creation_content": { "additional_creators": ["@carol:remote.example"] },
        }),
        version,
    );
    assert_eq!(
        content["additional_creators"],
        json!(["@carol:remote.example"])
    );
    let content = create_content(
        &sender,
        &json!({
            "preset": "trusted_private_chat",
            "invite": ["@bob:remote.example"],
            "creation_content": { "additional_creators": ["@bob:remote.example"] },
        }),
        version,
    );
    assert_eq!(
        content["additional_creators"],
        json!(["@bob:remote.example"]),
        "the union is deduplicated"
    );

    // Junk shapes and self-references never reach the event.
    for creation_content in [
        json!({ "additional_creators": ["not a user id"] }),
        json!({ "additional_creators": ["@alice:127.0.0.1"] }),
        json!({ "additional_creators": [42, null] }),
        json!({ "additional_creators": "not an array" }),
        json!({ "additional_creators": {} }),
        json!("not an object"),
    ] {
        let content = create_content(
            &sender,
            &json!({ "creation_content": creation_content }),
            version,
        );
        assert!(
            content.get("additional_creators").is_none(),
            "{creation_content}"
        );
        assert_eq!(content["room_version"], version.id);
    }
}

#[test]
fn build_initial_events_trusted_private_chat_create_carries_creators() {
    // The create event must pass validation (rule 1.4) and the rest of the
    // batch must still auth against it, with `users` left empty — a remote
    // invitee is a creator before their invite is even delivered.
    let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
    let body = json!({
        "preset": "trusted_private_chat",
        "invite": ["@bob:remote.example"],
    });
    let (create, initial) = build_initial_events(
        &sender,
        &body,
        "127.0.0.1",
        "Alice",
        &EventPolicy::trusted_network(),
    )
    .expect("build initial events");
    let create_content: serde_json::Value =
        serde_json::from_str(create.content.get()).expect("create content");
    assert_eq!(
        create_content["additional_creators"],
        json!(["@bob:remote.example"])
    );
    let pl = initial
        .iter()
        .find(|e| e.event_type == "m.room.power_levels")
        .expect("power_levels present");
    let pl_content: serde_json::Value = serde_json::from_str(pl.content.get()).expect("pl content");
    assert_eq!(
        pl_content["users"],
        json!({}),
        "creators are never in users"
    );
}

#[test]
fn build_initial_events_bakes_local_invite_only_remote_deferred() {
    // A DM-style createRoom with one local and one remote invitee: the local
    // invite member event rides the initial batch (with `is_direct`), the
    // remote one does not — `create_room` federates it via `/invite` instead.
    let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
    let body = json!({
        "is_direct": true,
        "invite": ["@bob:127.0.0.1", "@carol:remote.example"],
    });
    let (_create, initial) = build_initial_events(
        &sender,
        &body,
        "127.0.0.1",
        "Alice",
        &EventPolicy::trusted_network(),
    )
    .expect("build initial events");

    // The creator's own join carries the server-wide display name.
    let join = initial
        .iter()
        .find(|e| {
            e.event_type == "m.room.member"
                && e.content_str("membership").as_deref() == Some("join")
        })
        .expect("creator join present");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(join.content.get())
            .expect("join content")
            .pointer("/displayname"),
        Some(&json!("Alice")),
    );

    let invites: Vec<&Event> = initial
        .iter()
        .filter(|e| {
            e.event_type == "m.room.member"
                && e.content_str("membership").as_deref() == Some("invite")
        })
        .collect();
    assert_eq!(invites.len(), 1, "only the local invitee is baked in");
    let bob = invites[0];
    assert_eq!(bob.state_key.as_deref(), Some("@bob:127.0.0.1"));
    let content: serde_json::Value = serde_json::from_str(bob.content.get()).expect("content json");
    assert_eq!(content.pointer("/is_direct"), Some(&json!(true)));
    assert_eq!(
        content.pointer("/displayname"),
        Some(&json!("Alice")),
        "the local invitee carries the server-wide display name"
    );
    assert!(
        !initial
            .iter()
            .any(|e| e.state_key.as_deref() == Some("@carol:remote.example")),
        "the remote invitee must not appear in the initial batch"
    );
}

/// Concurrent identical createRoom requests each get their own room.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_identical_create_rooms_name_distinct_rooms() {
    let (state, _tmp) = test_state().await;
    let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
    let body = json!({ "preset": "private_chat" });
    let mut requests = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let (state, sender, body) = (state.clone(), sender.clone(), body.clone());
        requests.spawn(async move { super::run_create_room(&state, sender, &body).await });
    }
    let mut room_ids = std::collections::HashSet::new();
    for response in requests.join_all().await {
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body: Value = serde_json::from_slice(&bytes).expect("json");
        room_ids.insert(body["room_id"].as_str().expect("room_id").to_owned());
    }
    assert_eq!(room_ids.len(), 8);
}

fn initial_events_for(body: &Value) -> Result<Vec<Event>, super::CreateRoomError> {
    let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
    build_initial_events(
        &sender,
        body,
        "127.0.0.1",
        "Alice",
        &EventPolicy::trusted_network(),
    )
    .map(|(_, initial)| initial)
}

/// The content of the single initial event of `event_type`.
fn initial_content(initial: &[Event], event_type: &str) -> Value {
    let mut of_type = initial.iter().filter(|e| e.event_type == event_type);
    let event = of_type.next().expect("event of type present");
    assert!(of_type.next().is_none(), "one {event_type} event");
    serde_json::from_str(event.content.get()).expect("content json")
}

/// Element X's private-room request: `initial_state` overrides the
/// preset's history visibility and join rule, and the types neutrino does
/// not implement are ignored.
#[test]
fn build_initial_events_honours_initial_state_for_implemented_types() {
    let initial = initial_events_for(&json!({
        "preset": "private_chat",
        "initial_state": [
            { "type": "m.room.encryption", "state_key": "", "content": { "algorithm": "m.megolm.v1.aes-sha2" } },
            { "type": "m.room.join_rules", "state_key": "", "content": { "join_rule": "public" } },
            { "type": "m.room.history_visibility", "state_key": "", "content": { "history_visibility": "invited" } },
        ],
    }))
    .expect("build initial events");

    assert_eq!(
        initial_content(&initial, "m.room.history_visibility"),
        json!({ "history_visibility": "invited" })
    );
    assert_eq!(
        initial_content(&initial, "m.room.join_rules"),
        json!({ "join_rule": "public" })
    );
    assert!(!initial.iter().any(|e| e.event_type == "m.room.encryption"));
}

#[test]
fn build_initial_events_name_key_overrides_initial_state() {
    let initial = initial_events_for(&json!({
        "name": "from key",
        "initial_state": [
            { "type": "m.room.name", "state_key": "", "content": { "name": "from state" } },
            { "type": "m.room.topic", "state_key": "", "content": { "topic": "from state" } },
        ],
    }))
    .expect("build initial events");

    assert_eq!(
        initial_content(&initial, "m.room.name"),
        json!({ "name": "from key" })
    );
    assert_eq!(
        initial_content(&initial, "m.room.topic"),
        json!({ "topic": "from state" })
    );
}

#[test]
fn build_initial_events_rejects_malformed_initial_state() {
    let err = initial_events_for(&json!({
        "initial_state": [
            { "type": "m.room.history_visibility", "state_key": "", "content": { "history_visibility": 7 } },
        ],
    }))
    .expect_err("malformed content");

    assert_eq!(err.status(), (StatusCode::BAD_REQUEST, "M_BAD_JSON"));
}

/// v12 forbids naming a creator in power levels' `users`, so the auth
/// rules reject this content and the room is not created.
#[test]
fn build_initial_events_refuses_rejected_initial_state() {
    let err = initial_events_for(&json!({
        "initial_state": [
            { "type": "m.room.power_levels", "state_key": "", "content": { "users": { "@alice:127.0.0.1": 100 } } },
        ],
    }))
    .expect_err("creator named in users");

    assert!(matches!(err, super::CreateRoomError::Rejected(_)), "{err}");
    assert_eq!(
        err.status(),
        (StatusCode::BAD_REQUEST, "M_INVALID_ROOM_STATE")
    );
}

#[test]
fn build_initial_events_honours_a_restricted_join_rule() {
    let join_rules = json!({
        "join_rule": "restricted",
        "allow": [{ "type": "m.room_membership", "room_id": "!allowed:127.0.0.1" }],
    });
    let initial = initial_events_for(&json!({
        "initial_state": [
            { "type": "m.room.join_rules", "state_key": "", "content": join_rules },
        ],
    }))
    .expect("restricted join rule");

    assert_eq!(initial_content(&initial, "m.room.join_rules"), join_rules);
}

/// Every honoured type has an empty state key, so an entry naming another
/// is malformed rather than applied to the empty one.
#[test]
fn build_initial_events_rejects_a_non_empty_state_key() {
    let err = initial_events_for(&json!({
        "initial_state": [
            { "type": "m.room.power_levels", "state_key": "x", "content": {} },
        ],
    }))
    .expect_err("non-empty state key");

    assert_eq!(err.status(), (StatusCode::BAD_REQUEST, "M_BAD_JSON"));
}

#[test]
fn build_initial_events_takes_the_last_initial_state_entry_of_a_type() {
    let initial = initial_events_for(&json!({
        "initial_state": [
            { "type": "m.room.topic", "state_key": "", "content": { "topic": "first" } },
            { "type": "m.room.topic", "state_key": "", "content": { "topic": "second" } },
        ],
    }))
    .expect("build initial events");

    assert_eq!(
        initial_content(&initial, "m.room.topic"),
        json!({ "topic": "second" })
    );
}

#[test]
fn create_content_sets_the_room_type_from_creation_content() {
    let sender: OwnedUserId = "@alice:127.0.0.1".parse().expect("user id");
    let version = neutrino_event::room_version::base_version();

    let content = create_content(
        &sender,
        &json!({ "creation_content": { "type": "m.space" } }),
        version,
    );
    assert_eq!(content["type"], "m.space");

    for creation_content in [json!({}), json!({ "type": 7 })] {
        let content = create_content(
            &sender,
            &json!({ "creation_content": creation_content }),
            version,
        );
        assert!(content.get("type").is_none(), "{creation_content}");
    }
}

/// Each top-level key of the override replaces the default's; the other
/// defaults are kept.
#[test]
fn build_initial_events_applies_power_level_content_override() {
    let initial = initial_events_for(&json!({
        "power_level_content_override": {
            "users": { "@bob:127.0.0.1": 100 },
            "events": { "m.room.topic": 0 },
        },
    }))
    .expect("build initial events");

    let content = initial_content(&initial, "m.room.power_levels");
    assert_eq!(content["users"], json!({ "@bob:127.0.0.1": 100 }));
    assert_eq!(content["events"], json!({ "m.room.topic": 0 }));
    assert_eq!(content["ban"], 50);
}

#[test]
fn build_initial_events_initial_state_power_levels_replace_the_override() {
    let initial = initial_events_for(&json!({
        "power_level_content_override": { "ban": 0 },
        "initial_state": [
            { "type": "m.room.power_levels", "state_key": "", "content": { "kick": 0 } },
        ],
    }))
    .expect("build initial events");

    assert_eq!(
        initial_content(&initial, "m.room.power_levels"),
        json!({ "kick": 0 })
    );
}

#[test]
fn build_initial_events_refuses_an_override_naming_the_creator() {
    let err = initial_events_for(&json!({
        "power_level_content_override": { "users": { "@alice:127.0.0.1": 100 } },
    }))
    .expect_err("creator named in users");

    assert_eq!(
        err.status(),
        (StatusCode::BAD_REQUEST, "M_INVALID_ROOM_STATE")
    );
}

#[test]
fn build_initial_events_rejects_a_malformed_override() {
    for power_level_content_override in [json!("x"), json!({ "ban": "high" })] {
        let err = initial_events_for(&json!({
            "power_level_content_override": power_level_content_override,
        }))
        .expect_err("malformed override");

        assert_eq!(
            err.status(),
            (StatusCode::BAD_REQUEST, "M_BAD_JSON"),
            "{power_level_content_override}"
        );
    }
}
