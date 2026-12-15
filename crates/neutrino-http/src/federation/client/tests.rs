use std::sync::{Arc, Mutex};

use axum::{
    Json, Router,
    extract::Path,
    http::StatusCode,
    routing::{post, put},
};
use ruma::{OwnedRoomId, event_id, room_id};
use serde_json::{Value, json};

use super::*;
use crate::test_support::{dead_peer, spawn_stub};
use neutrino_engine::TxnIdGen;

fn raw(json_str: &str) -> Box<RawJsonValue> {
    RawJsonValue::from_string(json_str.to_owned()).unwrap()
}

// Through the egress a numeric server name must reach lb verbatim, not as
// `http`'s IPv4 reading of it.
#[tokio::test]
async fn egress_receives_numeric_server_names_verbatim() {
    use neutrino_lb::transport::{WireClient, WireError, WireRequest, WireResponse};

    #[derive(Default)]
    struct Dests(Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl WireClient for Dests {
        async fn send(&self, req: WireRequest) -> Result<WireResponse, WireError> {
            self.0.lock().unwrap().push(req.dest);
            Ok(WireResponse {
                body: neutrino_lb::codec::json_to_cbor(b"{}").unwrap(),
                ..Default::default()
            })
        }
    }

    let dests = Arc::new(Dests::default());
    let egress =
        neutrino_lb::Egress::new(dests.clone(), Arc::new(neutrino_lb::DirectResolver), None);
    let client = FederationClient::new("origin".to_owned(), None).with_egress(Some(egress));
    for name in ["0104", "0189", "0104:5683"] {
        let dest = <&ServerName>::try_from(name).unwrap();
        client
            .send_transaction(dest, "t", &[], &BTreeMap::new())
            .await
            .expect("send");
    }
    assert_eq!(*dests.0.lock().unwrap(), ["0104", "0189", "0104:5683"]);
}

#[tokio::test]
async fn send_transaction_puts_to_correct_path_and_body() {
    let captured: Arc<Mutex<Option<(String, Value)>>> = Arc::new(Mutex::new(None));
    let cap = captured.clone();
    let app = Router::new().route(
        "/_matrix/federation/v1/send/{txn}",
        put(move |Path(txn): Path<String>, body: Json<Value>| {
            let cap = cap.clone();
            async move {
                *cap.lock().unwrap() = Some((txn, body.0));
                Json(json!({ "pdus": {} }))
            }
        }),
    );
    let dest = spawn_stub(app).await;

    let client = FederationClient::new("local.test".to_owned(), None);
    let pdus = [raw(r#"{"n":1}"#), raw(r#"{"n":2}"#)];
    client
        .send_transaction(&dest, "txn-1", &pdus, &BTreeMap::new())
        .await
        .unwrap();

    let (txn, body) = captured
        .lock()
        .unwrap()
        .clone()
        .expect("stub got a request");
    assert_eq!(txn, "txn-1");
    // PDU order is preserved on the wire.
    assert_eq!(body["pdus"][0]["n"], 1);
    assert_eq!(body["pdus"][1]["n"], 2);
    // The payload carries nothing but the PDUs: no `edus: []` (we never send
    // EDUs), and no `origin`/`origin_server_ts` (vestigial — see
    // `TransactionRequest`). Every byte counts on a low-bandwidth link.
    let keys: Vec<&String> = body.as_object().expect("object body").keys().collect();
    assert_eq!(keys, vec!["pdus"], "trimmed payload: {body}");
}

// Signed mode: the header gains `key`/`sig`, the signature being over the
// canonical `{method, uri, origin, destination, content}` — recomputed
// here from what the stub received. Trusted mode sends exactly the old
// two-field header.
#[tokio::test]
async fn x_matrix_is_signed_only_with_a_signer() {
    let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let cap = seen.clone();
    let app = Router::new().route(
        "/_matrix/federation/v1/send/{txn}",
        put(move |headers: axum::http::HeaderMap| {
            let cap = cap.clone();
            async move {
                let auth = headers[reqwest::header::AUTHORIZATION]
                    .to_str()
                    .unwrap()
                    .to_owned();
                cap.lock().unwrap().push(auth);
                Json(json!({}))
            }
        }),
    );
    let dest = spawn_stub(app).await;
    let pdu = raw(r#"{"n":1}"#);

    let unsigned = FederationClient::new("local.test".to_owned(), None);
    unsigned
        .send_transaction(&dest, "t1", std::slice::from_ref(&pdu), &BTreeMap::new())
        .await
        .unwrap();
    assert_eq!(
        seen.lock().unwrap()[0],
        format!("X-Matrix origin=\"local.test\",destination=\"{dest}\"")
    );

    let signer = Arc::new(EventSigner::new(&[9u8; 32], "local.test"));
    let signed =
        FederationClient::new("local.test".to_owned(), None).with_signer(Some(signer.clone()));
    signed
        .send_transaction(&dest, "t2", std::slice::from_ref(&pdu), &BTreeMap::new())
        .await
        .unwrap();
    let header = seen.lock().unwrap()[1].clone();
    let body = serde_json::to_value(TransactionRequest {
        pdus: std::slice::from_ref(&pdu),
        edus: &[],
        forward_extremities: &BTreeMap::new(),
    })
    .unwrap();
    let expected_sig = signer.sign_request(
        "PUT",
        "/_matrix/federation/v1/send/t2",
        dest.as_str(),
        Some(CanonicalJsonValue::try_from(body).unwrap()),
    );
    assert_eq!(
        header,
        format!(
            "X-Matrix origin=\"local.test\",destination=\"{dest}\",key=\"{SIGNING_KEY_ID}\",sig=\"{expected_sig}\""
        )
    );
}

#[tokio::test]
async fn only_a_group_send_carries_the_group_header() {
    let seen: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let cap = seen.clone();
    let app = Router::new().route(
        "/_matrix/federation/v1/send/{txn}",
        put(move |headers: axum::http::HeaderMap| {
            let cap = cap.clone();
            async move {
                let group = headers
                    .get(GROUP_HEADER)
                    .map(|v| v.to_str().unwrap().to_owned());
                cap.lock().unwrap().push(group);
                Json(json!({}))
            }
        }),
    );
    let dest = spawn_stub(app).await;
    let client = FederationClient::new("local.test".to_owned(), None);
    let pdu = raw(r#"{"n":1}"#);
    let pdus = std::slice::from_ref(&pdu);

    FederationTransport::send_transaction(&client, &dest, "t1", pdus, &BTreeMap::new())
        .await
        .unwrap();
    client
        .send_group_transaction(&dest, "t2", pdus, &BTreeMap::new(), 3)
        .await
        .unwrap();

    assert_eq!(*seen.lock().unwrap(), vec![None, Some("3".to_owned())]);
}

#[test]
fn supports_groups_only_through_the_egress_and_unsigned() {
    let egress = || {
        Some(neutrino_lb::Egress::new(
            Arc::new(neutrino_lb::transport::http::HttpWireClient::new()),
            Arc::new(neutrino_lb::DirectResolver),
            None,
        ))
    };
    let signer = || Some(Arc::new(EventSigner::new(&[9u8; 32], "local.test")));
    let client = |egress| FederationClient::new("local.test".to_owned(), None).with_egress(egress);

    assert!(client(egress()).supports_groups());
    assert!(!client(egress()).with_signer(signer()).supports_groups());
    assert!(!client(None).supports_groups());
    assert!(!client(None).with_signer(signer()).supports_groups());
}

#[tokio::test]
async fn send_transaction_surfaces_non_2xx_as_status_error() {
    let app = Router::new().route(
        "/_matrix/federation/v1/send/{txn}",
        put(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
    );
    let dest = spawn_stub(app).await;

    let client = FederationClient::new("local.test".to_owned(), None);
    let pdu = raw("{}");
    let err = client
        .send_transaction(&dest, "t", std::slice::from_ref(&pdu), &BTreeMap::new())
        .await
        .unwrap_err();
    assert!(
        matches!(err, FederationClientError::Status(500, _)),
        "got {err:?}"
    );
}

#[tokio::test]
async fn get_missing_events_posts_request_and_parses_events() {
    let captured: Arc<Mutex<Option<(String, Value)>>> = Arc::new(Mutex::new(None));
    let cap = captured.clone();
    let app = Router::new().route(
        "/_matrix/federation/v1/get_missing_events/{room}",
        post(move |Path(room): Path<String>, body: Json<Value>| {
            let cap = cap.clone();
            async move {
                *cap.lock().unwrap() = Some((room, body.0));
                Json(json!({ "events": [ {"a": 1}, {"b": 2} ] }))
            }
        }),
    );
    let dest = spawn_stub(app).await;

    let client = FederationClient::new("local.test".to_owned(), None);
    let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
    let latest = vec![event_id!("$late:example.org").to_owned()];
    let earliest = vec![event_id!("$early:example.org").to_owned()];

    let events = client
        .get_missing_events(&dest, &room, &latest, &earliest, 5, true, false)
        .await
        .unwrap();
    // Count, content, and order (oldest-first) all preserved.
    assert_eq!(events.len(), 2);
    let parsed: Vec<Value> = events
        .iter()
        .map(|e| serde_json::from_str(e.get()).unwrap())
        .collect();
    assert_eq!(parsed[0]["a"], 1);
    assert_eq!(parsed[1]["b"], 2);

    let (room_in, body) = captured
        .lock()
        .unwrap()
        .clone()
        .expect("stub got a request");
    assert_eq!(room_in, room.as_str());
    assert_eq!(body["limit"], 5);
    assert_eq!(body["latest_events"][0], "$late:example.org");
    assert_eq!(body["earliest_events"][0], "$early:example.org");
}

#[tokio::test]
async fn get_missing_events_surfaces_non_2xx_as_status_error() {
    let app = Router::new().route(
        "/_matrix/federation/v1/get_missing_events/{room}",
        post(|| async { StatusCode::NOT_FOUND }),
    );
    let dest = spawn_stub(app).await;

    let client = FederationClient::new("local.test".to_owned(), None);
    let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
    let err = client
        .get_missing_events(&dest, &room, &[], &[], 10, true, false)
        .await
        .unwrap_err();
    assert!(
        matches!(err, FederationClientError::Status(404, _)),
        "got {err:?}"
    );
}

#[tokio::test]
async fn backfill_builds_url_and_parses_pdus() {
    // Capture the (room path segment, raw query) the stub receives so we can
    // assert the repeated `v` seeds + `limit` made it onto the wire.
    let captured: Arc<Mutex<Option<(String, String)>>> = Arc::new(Mutex::new(None));
    let cap = captured.clone();
    let app = Router::new().route(
        "/_matrix/federation/v1/backfill/{room}",
        axum::routing::get(
            move |Path(room): Path<String>, axum::extract::RawQuery(q): axum::extract::RawQuery| {
                let cap = cap.clone();
                async move {
                    *cap.lock().unwrap() = Some((room, q.unwrap_or_default()));
                    Json(json!({
                        "origin": "hs1",
                        "origin_server_ts": 0,
                        "pdus": [ {"type": "m.room.message", "content": {"body": "old"}} ]
                    }))
                }
            },
        ),
    );
    let dest = spawn_stub(app).await;

    let client = FederationClient::new("local.test".to_owned(), None);
    let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
    let seeds = vec![
        event_id!("$seed1:example.org").to_owned(),
        event_id!("$seed2:example.org").to_owned(),
    ];

    let pdus = client.backfill(&dest, &room, &seeds, 10).await.unwrap();
    // The envelope's `pdus` is returned, parsed and order-preserved.
    assert_eq!(pdus.len(), 1);
    let parsed: Value = serde_json::from_str(pdus[0].get()).unwrap();
    assert_eq!(parsed["content"]["body"], "old");

    let (room_in, query) = captured
        .lock()
        .unwrap()
        .clone()
        .expect("stub got a request");
    assert_eq!(room_in, room.as_str());
    // Each seed appears as its own `v` pair, plus `limit`.
    assert!(
        query.contains("v=%24seed1%3Aexample.org"),
        "missing first seed: {query}"
    );
    assert!(
        query.contains("v=%24seed2%3Aexample.org"),
        "missing second seed: {query}"
    );
    assert!(query.contains("limit=10"), "missing limit: {query}");
}

#[tokio::test]
async fn backfill_surfaces_non_2xx_as_status_error() {
    let app = Router::new().route(
        "/_matrix/federation/v1/backfill/{room}",
        axum::routing::get(|| async { StatusCode::NOT_FOUND }),
    );
    let dest = spawn_stub(app).await;

    let client = FederationClient::new("local.test".to_owned(), None);
    let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
    let err = client.backfill(&dest, &room, &[], 10).await.unwrap_err();
    assert!(
        matches!(err, FederationClientError::Status(404, _)),
        "got {err:?}"
    );
}

#[test]
fn txn_id_gen_is_monotonic_and_prefixed() {
    let g = TxnIdGen::new(42);
    assert_eq!(g.next_id(), "42-0");
    assert_eq!(g.next_id(), "42-1");
    assert_eq!(g.next_id(), "42-2");
}

#[test]
fn txn_id_gen_concurrent_ids_are_unique() {
    use std::collections::HashSet;
    // The whole point of the `AtomicU64` is concurrent senders; pin it.
    let idgen = Arc::new(TxnIdGen::new(7));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let g = idgen.clone();
            std::thread::spawn(move || (0..1000).map(|_| g.next_id()).collect::<Vec<_>>())
        })
        .collect();
    let mut all = HashSet::new();
    for h in handles {
        for id in h.join().unwrap() {
            assert!(all.insert(id), "duplicate txn id under concurrency");
        }
    }
    assert_eq!(all.len(), 8 * 1000);
}

#[tokio::test]
async fn send_transaction_connection_refused_is_transport_error() {
    // A port nothing is listening on → connect fails.
    let dest = dead_peer().await;

    let client = FederationClient::new("local.test".to_owned(), None);
    let pdu = raw("{}");
    let err = client
        .send_transaction(&dest, "t", std::slice::from_ref(&pdu), &BTreeMap::new())
        .await
        .unwrap_err();
    assert!(
        matches!(err, FederationClientError::Transport(_)),
        "got {err:?}"
    );
}

#[tokio::test]
async fn get_missing_events_empty_body_yields_empty_vec() {
    // A 2xx `{}` (no `events` key) decodes to an empty vec via
    // `#[serde(default)]` — "the peer gave us nothing new".
    let app = Router::new().route(
        "/_matrix/federation/v1/get_missing_events/{room}",
        post(|| async { Json(json!({})) }),
    );
    let dest = spawn_stub(app).await;

    let client = FederationClient::new("local.test".to_owned(), None);
    let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
    let events = client
        .get_missing_events(&dest, &room, &[], &[], 10, true, false)
        .await
        .unwrap();
    assert!(events.is_empty());
}

#[tokio::test]
async fn get_missing_events_malformed_body_is_transport_error() {
    // A 2xx with a non-JSON body fails to deserialize → `Transport`.
    let app = Router::new().route(
        "/_matrix/federation/v1/get_missing_events/{room}",
        post(|| async { "not json at all" }),
    );
    let dest = spawn_stub(app).await;

    let client = FederationClient::new("local.test".to_owned(), None);
    let room: OwnedRoomId = room_id!("!room:example.org").to_owned();
    let err = client
        .get_missing_events(&dest, &room, &[], &[], 10, true, false)
        .await
        .unwrap_err();
    assert!(
        matches!(err, FederationClientError::Transport(_)),
        "got {err:?}"
    );
}

/// The client's serialized request bodies must satisfy the *real* inbound
/// parsers — the lax `Json<Value>` stubs above can't catch field-name drift
/// between the two federation halves, but this does.
#[test]
fn outbound_bodies_round_trip_through_inbound_parsers() {
    use crate::federation::get_missing_events::RequestBody;
    use crate::federation::send::TransactionBody;

    let pdu = raw(r#"{"type":"m.room.message"}"#);
    let fes = BTreeMap::new();
    let txn = TransactionRequest {
        pdus: std::slice::from_ref(&pdu),
        edus: &[],
        forward_extremities: &fes,
    };
    let txn_json = serde_json::to_value(&txn).unwrap();
    let _: TransactionBody =
        serde_json::from_value(txn_json).expect("inbound /send parses the client's body");

    let latest = vec![event_id!("$l:example.org").to_owned()];
    let earliest = vec![event_id!("$e:example.org").to_owned()];
    let req = MissingEventsRequest {
        earliest_events: &earliest,
        latest_events: &latest,
        limit: 7,
        state_dag: StateDagFlag(true),
        include_latest_events: true,
    };
    let req_json = serde_json::to_value(&req).unwrap();
    let _: RequestBody = serde_json::from_value(req_json)
        .expect("inbound /get_missing_events parses the client's body");
}

/// The anti-entropy `forward_extremities` advertisement must round-trip
/// across the two hand-rolled halves: the outbound `TransactionRequest`'s
/// field has to parse on the inbound `/send` (`send::TransactionBody`), and
/// the inbound response's `forward_extremities` has to parse back into the
/// outbound `TransactionResponse`. Catches field-name / shape drift.
#[test]
fn forward_extremities_round_trip_through_both_send_halves() {
    use crate::federation::send::TransactionBody;

    let room: OwnedRoomId = room_id!("!r:example.org").to_owned();
    let mut fes = BTreeMap::new();
    fes.insert(
        room.clone(),
        ForwardExtremities {
            timeline: vec![event_id!("$t:example.org").to_owned()],
            state: vec![event_id!("$s:example.org").to_owned()],
        },
    );

    // Request half: outbound body parses on the inbound handler.
    let pdu = raw(r#"{"type":"m.room.message"}"#);
    let txn = TransactionRequest {
        pdus: std::slice::from_ref(&pdu),
        edus: &[],
        forward_extremities: &fes,
    };
    let txn_json = serde_json::to_value(&txn).unwrap();
    assert_eq!(
        txn_json["forward_extremities"][room.as_str()]["state"][0],
        "$s:example.org"
    );
    let _: TransactionBody = serde_json::from_value(txn_json)
        .expect("inbound /send parses the client's forward_extremities");

    // Response half: an inbound-shaped response parses back into the client.
    let resp_json = json!({
        "pdus": {},
        "forward_extremities": {
            room.as_str(): { "timeline": ["$t:example.org"], "state": ["$s:example.org"] }
        }
    });
    let resp: TransactionResponse = serde_json::from_value(resp_json)
        .expect("client parses the inbound /send response forward_extremities");
    assert_eq!(
        resp.forward_extremities[&room].state[0],
        event_id!("$s:example.org")
    );

    // A legacy response (no field) decodes to an empty advertisement.
    let legacy: TransactionResponse =
        serde_json::from_value(json!({ "pdus": {} })).expect("legacy body parses");
    assert!(legacy.forward_extremities.is_empty());
}
