use super::*;
use crate::room_version::base_version;
use ruma::canonical_json::redact_in_place;
use ruma::room_version_rules::RoomVersionRules;
use serde_json::json;

/// The spec appendices' signing seed
/// (`YJDBA9Xnr2sVqXD9Vj7XVUnmFZcZrlw8Md7kMW+3XA1`, server `domain`,
/// key `ed25519:1`).
fn spec_signer() -> EventSigner {
    let seed = b64_decode("YJDBA9Xnr2sVqXD9Vj7XVUnmFZcZrlw8Md7kMW+3XA1").expect("seed decodes");
    let seed: [u8; 32] = seed.try_into().expect("32-byte seed");
    EventSigner::new(&seed, "domain")
}

fn obj(v: serde_json::Value) -> CanonicalJsonObject {
    let CanonicalJsonValue::Object(o) = v.try_into().unwrap() else {
        panic!("expected object");
    };
    o
}

fn signature_of<'a>(o: &'a CanonicalJsonObject, server: &str) -> &'a str {
    let CanonicalJsonValue::Object(sigs) = o.get("signatures").expect("signatures") else {
        panic!("signatures not an object");
    };
    let CanonicalJsonValue::Object(by_server) = sigs.get(server).expect("server entry") else {
        panic!("server entry not an object");
    };
    let CanonicalJsonValue::String(sig) = by_server.get(SIGNING_KEY_ID).expect("key id entry")
    else {
        panic!("signature not a string");
    };
    sig
}

// ---- appendices "Signing JSON" golden vectors ----

#[test]
fn sign_json_spec_vector_empty_object() {
    let mut o = obj(json!({}));
    spec_signer().sign_json(&mut o);
    assert_eq!(
        signature_of(&o, "domain"),
        "K8280/U9SSy9IVtjBuVeLr+HpOB4BQFWbg+UZaADMtTdGYI7Geitb76LTrr5QV/7Xg4ahLwYGYZzuHGZKM5ZAQ"
    );
}

#[test]
fn sign_json_spec_vector_simple_object() {
    let mut o = obj(json!({ "one": 1, "two": "Two" }));
    spec_signer().sign_json(&mut o);
    assert_eq!(
        signature_of(&o, "domain"),
        "KqmLSbO39/Bzb0QIYE82zqLwsA+PDzYIpIRA2sRQ4sL53+sN6/fpNSoqE7BP7vBZhG6kYdD13EIMJpvhJI+6Bw"
    );
}

// ---- appendices "Signing Events" golden vectors ----
//
// The spec's event vectors are v1-era events computed under **v1
// redaction** (their redacted form keeps `origin`, `event_id`, …, which
// v11/v12 strip). Our production `sign_event` is v12-only, so these
// vectors are exercised by composing the same primitive (`sign_bytes`)
// with ruma's V1 redaction — pinning the ed25519 + canonical-JSON +
// unpadded-base64 layers against the spec while the v12 redaction layer
// is pinned separately by the event_id tests (real homeserver vectors).

fn v1_signed_bytes(mut o: CanonicalJsonObject) -> Vec<u8> {
    redact_in_place(&mut o, &RoomVersionRules::V1.redaction, None).expect("v1 redaction");
    o.remove("signatures");
    o.remove("unsigned");
    crate::event_id::canonical(&o)
}

#[test]
fn sign_event_spec_vector_minimal_event_via_v1_redaction() {
    let bytes = v1_signed_bytes(obj(json!({
        "auth_events": [],
        "content": {},
        "depth": 3,
        "hashes": { "sha256": "5jM4wQpv6lnBo7CLIghJuHdW+s2CMBJPUOGOC89ncos" },
        "origin": "domain",
        "origin_server_ts": 1_000_000,
        "prev_events": [],
        "room_id": "!x:domain",
        "sender": "@a:domain",
        "type": "X",
        "unsigned": { "age_ts": 1_000_000 }
    })));
    assert_eq!(
        spec_signer().sign_bytes(&bytes),
        "KxwGjPSDEtvnFgU00fwFz+l6d2pJM6XBIaMEn81SXPTRl16AqLAYqfIReFGZlHi5KLjAWbOoMszkwsQma+lYAg"
    );
}

#[test]
fn sign_event_spec_vector_message_event_via_v1_redaction() {
    let bytes = v1_signed_bytes(obj(json!({
        "content": { "body": "Here is the message content" },
        "event_id": "$0:domain",
        "hashes": { "sha256": "onLKD1bGljeBWQhWZ1kaP9SorVmRQNdN5aM2JYU2n/g" },
        "origin": "domain",
        "origin_server_ts": 1_000_000,
        "type": "m.room.message",
        "room_id": "!r:domain",
        "sender": "@u:domain",
        "unsigned": { "age_ts": 1_000_000 }
    })));
    assert_eq!(
        spec_signer().sign_bytes(&bytes),
        "Wm+VzmOUOz08Ds+0NTWb1d4CZrVsJSikkeRxh6aCcUwu6pNC78FunoD7KNWzqFn241eYHYMGCA5McEiVPdhzBA"
    );
}

// ---- v12 round-trip through the production path ----

/// A node-named signer: server_name == hex(pubkey), so the
/// NodeIdKeyResolver can verify without any lookup.
fn node_signer(seed_byte: u8) -> EventSigner {
    let secret = [seed_byte; 32];
    let name = hex_of(&SigningKey::from_bytes(&secret).verifying_key().to_bytes());
    EventSigner::new(&secret, name)
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn v12_event() -> CanonicalJsonObject {
    obj(json!({
        "type": "m.room.message",
        "sender": "@n:server",
        "room_id": "!room:server",
        "content": { "msgtype": "m.text", "body": "hello" },
        "prev_events": ["$prev:server"],
        "prev_state_events": ["$ps:server"],
        "origin_server_ts": 1_700_000_000_000_u64,
        "hashes": { "sha256": "Y29udGVudGhhc2g" }
    }))
}

#[tokio::test]
async fn sign_then_verify_round_trips_via_node_id_resolver() {
    let signer = node_signer(7);
    let mut event = v12_event();
    signer
        .sign_event(&mut event, base_version())
        .expect("signs");
    verify_event_signature(
        &event,
        signer.server_name(),
        &NodeIdKeyResolver,
        base_version(),
    )
    .await
    .expect("verifies");
}

#[tokio::test]
async fn verify_fails_with_wrong_key() {
    let signer = node_signer(7);
    let imposter = node_signer(8); // different key, different name
    let mut event = v12_event();
    signer
        .sign_event(&mut event, base_version())
        .expect("signs");
    // Claim the imposter's name signed it: resolver derives the imposter
    // key from the name, under which the signature must not verify.
    let CanonicalJsonValue::Object(sigs) = event.remove("signatures").unwrap() else {
        panic!("signatures object");
    };
    let by_signer = sigs.get(signer.server_name()).unwrap().clone();
    let mut forged = CanonicalJsonObject::new();
    forged.insert(imposter.server_name().to_owned(), by_signer);
    event.insert("signatures".to_owned(), CanonicalJsonValue::Object(forged));

    let err = verify_event_signature(
        &event,
        imposter.server_name(),
        &NodeIdKeyResolver,
        base_version(),
    )
    .await
    .expect_err("must not verify");
    assert!(matches!(err, VerifyError::NoValidSignature { .. }), "{err}");
}

#[tokio::test]
async fn verify_fails_when_origin_absent_from_signatures() {
    let signer = node_signer(7);
    let mut event = v12_event();
    signer
        .sign_event(&mut event, base_version())
        .expect("signs");
    let other = node_signer(9);
    let err = verify_event_signature(
        &event,
        other.server_name(),
        &NodeIdKeyResolver,
        base_version(),
    )
    .await
    .expect_err("origin never signed");
    assert!(
        matches!(err, VerifyError::NoSignatureForOrigin { .. }),
        "{err}"
    );
}

/// The signature is over the REDACTED form: mutating redactable content
/// does not break it (that's the content hash's job to catch), while
/// mutating a protected field does. Pins the division of labour the
/// ingress relies on — signature check alone is provenance, not
/// integrity.
#[tokio::test]
async fn signature_covers_redacted_form_only() {
    let signer = node_signer(7);
    let mut event = v12_event();
    signer
        .sign_event(&mut event, base_version())
        .expect("signs");

    // Tamper with redactable content → signature still verifies.
    let mut tampered_content = event.clone();
    tampered_content.insert(
        "content".to_owned(),
        json!({ "msgtype": "m.text", "body": "TAMPERED" })
            .try_into()
            .unwrap(),
    );
    verify_event_signature(
        &tampered_content,
        signer.server_name(),
        &NodeIdKeyResolver,
        base_version(),
    )
    .await
    .expect("redactable tampering is invisible to the signature");

    // Tamper with a protected field → signature breaks.
    let mut tampered_sender = event.clone();
    tampered_sender.insert(
        "sender".to_owned(),
        CanonicalJsonValue::String("@evil:server".to_owned()),
    );
    verify_event_signature(
        &tampered_sender,
        signer.server_name(),
        &NodeIdKeyResolver,
        base_version(),
    )
    .await
    .expect_err("protected-field tampering must break the signature");
}

/// Co-signing: a second server signing the same event must not clobber
/// the first signature, and both must verify afterwards. This is the
/// primitive the send_join/send_leave/invite round-trips rely on.
#[tokio::test]
async fn co_signing_preserves_existing_signatures() {
    let origin = node_signer(7);
    let resident = node_signer(8);
    let mut event = v12_event();
    origin
        .sign_event(&mut event, base_version())
        .expect("origin signs");
    resident
        .sign_event(&mut event, base_version())
        .expect("resident co-signs");

    verify_event_signature(
        &event,
        origin.server_name(),
        &NodeIdKeyResolver,
        base_version(),
    )
    .await
    .expect("origin signature survives co-signing");
    verify_event_signature(
        &event,
        resident.server_name(),
        &NodeIdKeyResolver,
        base_version(),
    )
    .await
    .expect("resident signature verifies");
}

/// Handler-level co-sign: a full `Event` built+signed by the origin is
/// co-signed by the resident — `raw` regenerated with BOTH signatures,
/// event id untouched. This is what send_join/send_leave/invite do to the
/// received event before persisting and responding.
#[tokio::test]
async fn co_sign_event_regenerates_raw_and_keeps_id() {
    let origin = node_signer(7);
    let resident = node_signer(8);
    let sender: ruma::OwnedUserId = format!("@n:{}", origin.server_name())
        .parse()
        .expect("valid user id");
    let mut event = crate::event_builder::EventBuilder::new(
        sender,
        "m.room.member".to_owned(),
        base_version().clone(),
    )
    .room_id("!r:d".parse().expect("room id"))
    .state_key(format!("@n:{}", origin.server_name()))
    .content(json!({ "membership": "join" }))
    .origin_server_ts(1)
    .signer(Some(std::sync::Arc::new(node_signer(7))))
    .build()
    .expect("builds");
    let id_before = event.event_id.clone();

    resident
        .co_sign(&mut event, base_version())
        .expect("co-signs");

    assert_eq!(event.event_id, id_before, "co-sign must not change the id");
    verify_event_signed_by(
        &event,
        origin.server_name(),
        &NodeIdKeyResolver,
        base_version(),
    )
    .await
    .expect("origin signature survives in the regenerated raw");
    verify_event_signed_by(
        &event,
        resident.server_name(),
        &NodeIdKeyResolver,
        base_version(),
    )
    .await
    .expect("resident signature present in the regenerated raw");
    // The regenerated raw still derives the same id (canonical bytes).
    let recomputed = crate::event_id::base_version_event_id(&event.raw).expect("recompute");
    assert_eq!(recomputed, id_before);
}

// ---- NodeIdKeyResolver ----

#[tokio::test]
async fn node_id_resolver_decodes_hex_name_and_rejects_others() {
    let key = [0xab_u8; 32];
    let name = hex_of(&key);
    let resolved = NodeIdKeyResolver
        .verify_key(&name, SIGNING_KEY_ID)
        .await
        .expect("hex name resolves");
    assert_eq!(resolved, key);

    for bad in ["example.org", "abc123", &name[..62], &format!("{name}zz")] {
        assert!(
            NodeIdKeyResolver
                .verify_key(bad, SIGNING_KEY_ID)
                .await
                .is_err(),
            "{bad:?} must not resolve"
        );
    }
}

/// For a node-named signer the advertised name and the public key are the
/// same fact — pins the identity-derivation symmetry with
/// `neutrino-main`'s `server_identity_from_secret`.
#[test]
fn node_signer_name_is_hex_public_key() {
    let signer = node_signer(7);
    assert_eq!(signer.server_name(), hex_of(&signer.public_key()));
}

// Request signing covers `{method, uri, origin, destination, content}`
// in canonical form; any of them changing changes the signature.
#[test]
fn sign_request_covers_the_canonical_request_object() {
    let signer = spec_signer();
    let content = CanonicalJsonValue::Object(obj(json!({ "pdus": [] })));
    let uri = "/_matrix/federation/v1/send/1";
    let sig = signer.sign_request("PUT", uri, "peer", Some(content.clone()));
    let expected = obj(json!({
        "method": "PUT",
        "uri": uri,
        "origin": "domain",
        "destination": "peer",
        "content": { "pdus": [] },
    }));
    verify_one(&canonical(&expected), &signer.public_key(), &sig).expect("verifies");
    let other = signer.sign_request("PUT", "/x", "peer", Some(content));
    assert_ne!(sig, other);
    // No body: no `content` key at all (not `null`).
    let bare = signer.sign_request("GET", "/x", "peer", None);
    let expected = obj(json!({
        "method": "GET",
        "uri": "/x",
        "origin": "domain",
        "destination": "peer",
    }));
    verify_one(&canonical(&expected), &signer.public_key(), &bare).expect("verifies");
}

fn key_response(signer: &EventSigner, server_name: &str) -> CanonicalJsonObject {
    let mut o = obj(json!({
        "server_name": server_name,
        "valid_until_ts": 1,
        "verify_keys": { SIGNING_KEY_ID: { "key": b64_unpadded(&signer.public_key()) } },
        "old_verify_keys": {},
    }));
    signer.sign_json(&mut o);
    o
}

#[test]
fn verify_key_response_returns_the_self_signed_key() {
    let signer = spec_signer();
    let key = verify_key_response(&key_response(&signer, "domain"), "domain", SIGNING_KEY_ID)
        .expect("valid response");
    assert_eq!(key, signer.public_key());
}

#[test]
fn verify_key_response_rejects_wrong_server_key_id_and_tampering() {
    let signer = spec_signer();
    let good = key_response(&signer, "domain");
    assert!(verify_key_response(&good, "other", SIGNING_KEY_ID).is_err());
    assert!(verify_key_response(&good, "domain", "ed25519:2").is_err());
    // A response naming another server fails the name check even if signed.
    let impostor = key_response(&signer, "impostor");
    assert!(verify_key_response(&impostor, "domain", SIGNING_KEY_ID).is_err());
    // Tampered field: the self-signature no longer covers the bytes.
    let mut tampered = good.clone();
    tampered.insert(
        "valid_until_ts".to_owned(),
        CanonicalJsonValue::Integer(2.into()),
    );
    let err = verify_key_response(&tampered, "domain", SIGNING_KEY_ID).unwrap_err();
    assert!(err.contains("self-signature"), "{err}");
}
