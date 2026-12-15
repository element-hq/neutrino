use super::*;
use crate::room_version::base_version;
use ruma::canonical_json::CanonicalJsonValue;
use serde_json::json;

fn obj(v: serde_json::Value) -> CanonicalJsonObject {
    let CanonicalJsonValue::Object(o) = v.try_into().unwrap() else {
        panic!("expected object");
    };
    o
}

#[test]
fn canonical_sorts_keys_and_omits_whitespace() {
    let o = obj(json!({ "b": 1, "a": "x" }));
    let bytes = canonical(&o);
    assert_eq!(bytes, br#"{"a":"x","b":1}"#);
}

#[test]
fn canonical_nested_objects_also_sorted() {
    let o = obj(json!({ "outer": { "z": 1, "a": 2 } }));
    assert_eq!(canonical(&o), br#"{"outer":{"a":2,"z":1}}"#);
}

#[test]
fn sha256_known_vector() {
    // FIPS 180-2 test vector — sha256("abc")
    let h = sha256(b"abc");
    let expected: [u8; 32] = [
        0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22,
        0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00,
        0x15, 0xad,
    ];
    assert_eq!(h, expected);
}

#[test]
fn b64_unpadded_is_standard_alphabet_no_padding() {
    // RFC 4648 §10 — standard alphabet uses '+' and '/', and a 1-byte
    // input ("f") would normally be padded "Zg==".
    assert_eq!(b64_unpadded(b"f"), "Zg");
    // '?' in input → '/' appears in standard output (and the URL-safe
    // helper would emit '_' instead).
    assert_eq!(b64_unpadded(&[0xff, 0xff, 0xff]), "////");
}

#[test]
fn b64_url_unpadded_is_url_safe_no_padding() {
    // Same bytes as above, but URL-safe alphabet (`-_` instead of `+/`).
    assert_eq!(b64_url_unpadded(&[0xff, 0xff, 0xff]), "____");
    assert_eq!(b64_url_unpadded(b"f"), "Zg");
}

#[test]
fn redact_for_hash_preserves_prev_state_events() {
    // A message event with prev_state_events set — under stock V11
    // redaction prev_state_events would be stripped; our wrapper must
    // restore it after redaction.
    let mut o = obj(json!({
        "type": "m.room.message",
        "sender": "@a:example.org",
        "room_id": "!r:example.org",
        "content": { "body": "hi" },
        "prev_events": ["$p:example.org"],
        "prev_state_events": ["$ps:example.org"],
        "origin_server_ts": 1000,
        "unsigned": { "age": 5 }
    }));
    redact_for_hash(&mut o, base_version()).expect("redaction succeeds");

    // prev_state_events survives.
    assert_eq!(
        o.get("prev_state_events"),
        Some(&CanonicalJsonValue::Array(vec![
            CanonicalJsonValue::String("$ps:example.org".to_owned())
        ]))
    );
    // prev_events is in the v11 keep-list, so it also survives.
    assert!(o.contains_key("prev_events"));
    // content gets emptied for m.room.message (no body in v11 keep-list).
    assert_eq!(
        o.get("content"),
        Some(&CanonicalJsonValue::Object(CanonicalJsonObject::new()))
    );
}

#[test]
fn redact_for_hash_strips_the_versions_removed_keys() {
    // `sender` is in ruma's keep-list, so only `removed` can take it out.
    let version = RoomVersion {
        id: "org.matrix.neutrino.test.nosender",
        rules: ruma::room_version_rules::RoomVersionRules::V12,
        ids: std::sync::Arc::new(ReferenceHashIds),
        redaction_keys: crate::room_version::RedactionKeys {
            added: &["prev_state_events"],
            removed: &["sender"],
        },
    };
    let event = |sender: &str| {
        obj(json!({
            "type": "m.room.message",
            "sender": sender,
            "room_id": "!r:example.org",
            "content": { "body": "hi" },
            "prev_events": [],
            "origin_server_ts": 1000
        }))
    };

    let mut o = event("@a:example.org");
    redact_for_hash(&mut o, &version).expect("redaction succeeds");
    assert!(!o.contains_key("sender"));

    // A removed key is outside the event's name, which is what lets a wire
    // format omit it and rebuild it on receipt.
    assert_eq!(
        reference_hash(&event("@a:example.org"), &version).expect("hash"),
        reference_hash(&event("@b:example.org"), &version).expect("hash"),
    );
}

#[test]
fn redact_for_hash_no_op_when_prev_state_events_absent() {
    // Same flow on an event without prev_state_events — the wrapper
    // must not synthesise the key.
    let mut o = obj(json!({
        "type": "m.room.message",
        "sender": "@a:example.org",
        "room_id": "!r:example.org",
        "content": { "body": "hi" },
        "prev_events": [],
        "origin_server_ts": 1000
    }));
    redact_for_hash(&mut o, base_version()).expect("redaction succeeds");
    assert!(!o.contains_key("prev_state_events"));
}

// ---- public spec functions: content_hash, reference_hash, event_id_from_hash, room_id_from_create ----

/// Spec appendix §event-signing, vector 1 ("minimally-sized event").
/// v1-shaped (`origin` field, v1 event_id format, `auth_events: []` on a
/// non-create event) — valid as a content-hash test because the algorithm
/// is byte-level and doesn't care about field semantics.
#[test]
fn content_hash_spec_vector_minimally_sized_event() {
    let o = obj(json!({
        "room_id": "!x:domain",
        "sender": "@a:domain",
        "origin": "domain",
        "origin_server_ts": 1_000_000,
        "signatures": {},
        "hashes": {},
        "type": "X",
        "content": {},
        "prev_events": [],
        "auth_events": [],
        "depth": 3,
        "unsigned": { "age_ts": 1_000_000 }
    }));
    let h = content_hash(&o);
    assert_eq!(
        b64_unpadded(&h),
        "5jM4wQpv6lnBo7CLIghJuHdW+s2CMBJPUOGOC89ncos"
    );
}

/// Spec appendix §event-signing, vector 2 ("event containing redactable content").
#[test]
fn content_hash_spec_vector_redactable_content() {
    let o = obj(json!({
        "content": { "body": "Here is the message content" },
        "event_id": "$0:domain",
        "origin": "domain",
        "origin_server_ts": 1_000_000,
        "type": "m.room.message",
        "room_id": "!r:domain",
        "sender": "@u:domain",
        "signatures": {},
        "unsigned": { "age_ts": 1_000_000 }
    }));
    let h = content_hash(&o);
    assert_eq!(
        b64_unpadded(&h),
        "onLKD1bGljeBWQhWZ1kaP9SorVmRQNdN5aM2JYU2n/g"
    );
}

#[test]
fn content_hash_is_invariant_under_unsigned_signatures_hashes() {
    let base = obj(json!({
        "type": "X", "sender": "@a:d", "room_id": "!r:d",
        "content": {}, "origin_server_ts": 1
    }));
    let h_base = content_hash(&base);

    // Adding unsigned/signatures/hashes must not change the hash.
    let with_strippable = obj(json!({
        "type": "X", "sender": "@a:d", "room_id": "!r:d",
        "content": {}, "origin_server_ts": 1,
        "unsigned": { "age": 42 },
        "signatures": { "d": { "ed25519:a": "sig" } },
        "hashes": { "sha256": "junk" }
    }));
    assert_eq!(h_base, content_hash(&with_strippable));

    // Changing a non-stripped field must change the hash.
    let altered = obj(json!({
        "type": "Y", "sender": "@a:d", "room_id": "!r:d",
        "content": {}, "origin_server_ts": 1
    }));
    assert_ne!(h_base, content_hash(&altered));
}

#[test]
fn reference_hash_strips_unsigned_and_signatures() {
    let base = obj(json!({
        "type": "m.room.message", "sender": "@a:d", "room_id": "!r:d",
        "content": {}, "origin_server_ts": 1,
        "prev_events": [], "auth_events": []
    }));
    let h_base = reference_hash(&base, base_version()).expect("redacts");

    let with_strippable = obj(json!({
        "type": "m.room.message", "sender": "@a:d", "room_id": "!r:d",
        "content": {}, "origin_server_ts": 1,
        "prev_events": [], "auth_events": [],
        "unsigned": { "age": 42 },
        "signatures": { "d": { "ed25519:a": "sig" } }
    }));
    assert_eq!(
        h_base,
        reference_hash(&with_strippable, base_version()).expect("redacts")
    );
}

#[test]
fn reference_hash_covers_prev_state_events_msc4242() {
    // Two otherwise-identical events differing only in prev_state_events
    // must produce different reference hashes — proof that our MSC4242
    // carve-out actually feeds the hash.
    let a = obj(json!({
        "type": "m.room.message", "sender": "@a:d", "room_id": "!r:d",
        "content": {}, "origin_server_ts": 1,
        "prev_events": [], "prev_state_events": ["$ps_a:d"]
    }));
    let b = obj(json!({
        "type": "m.room.message", "sender": "@a:d", "room_id": "!r:d",
        "content": {}, "origin_server_ts": 1,
        "prev_events": [], "prev_state_events": ["$ps_b:d"]
    }));
    assert_ne!(
        reference_hash(&a, base_version()).expect("redacts"),
        reference_hash(&b, base_version()).expect("redacts"),
    );
}

#[test]
fn reference_hash_propagates_redaction_error_on_missing_type() {
    // ruma's `redact_in_place` returns `MissingField { path: "type" }` when
    // the input lacks a `type` field. Pins that the `?` in `reference_hash`
    // surfaces the error rather than panicking or masking it.
    let o = obj(json!({
        "sender": "@a:d", "room_id": "!r:d",
        "content": {}, "origin_server_ts": 1,
        "prev_events": []
    }));
    let err = reference_hash(&o, base_version()).expect_err("missing `type` must trip redaction");
    assert!(
        matches!(err, CanonicalJsonFieldError::Missing { ref path } if path == "type"),
        "expected MissingField {{ path: \"type\" }}, got {err:?}",
    );
}

#[test]
fn reference_hash_differs_from_content_hash_for_redactable_event() {
    // m.room.message's content gets stripped on redaction → ref hash
    // must differ from content hash (which preserves content).
    let o = obj(json!({
        "type": "m.room.message", "sender": "@a:d", "room_id": "!r:d",
        "content": { "body": "hi" }, "origin_server_ts": 1,
        "prev_events": [], "auth_events": []
    }));
    let c = content_hash(&o);
    let r = reference_hash(&o, base_version()).expect("redacts");
    assert_ne!(c, r);
}

#[test]
fn event_id_from_hash_dollar_plus_url_safe_b64() {
    // All-0xff input exercises the URL-safe alphabet distinction
    // (`-` / `_` instead of `+` / `/`). 32 bytes = 256 bits, encoded
    // as 43 base64 chars: 42 sextets of `111111` = `_`, plus the trailing
    // sextet `1111_00` (4 bits of payload + 2 padding zero bits) = '8'.
    let hash = [0xff_u8; 32];
    let id = event_id_from_hash(&hash);
    assert_eq!(id.as_str(), "$__________________________________________8");
    assert_eq!(id.as_str().len(), 1 + 43);
}

#[test]
fn event_id_from_hash_zero_vector() {
    let hash = [0_u8; 32];
    let id = event_id_from_hash(&hash);
    assert_eq!(id.as_str(), "$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
}

/// A pluggable [`EventIdScheme`] can mint ids that are neither 43 chars
/// nor base64, and `room_id_from_create` turns any of them into a room id
/// by sigil swap — so if ruma rejected such a shape, the swap would panic
/// on every create. Uses a short id containing `_`, the character most
/// likely to be refused by a stricter parser.
#[test]
fn short_non_base64_id_parses_as_event_id_and_room_id() {
    let id = OwnedEventId::try_from("$1700000000000_3").expect("short event id parses");
    assert_eq!(id.as_str(), "$1700000000000_3");
    let room_id = room_id_from_create(&id);
    assert_eq!(room_id.as_str(), "!1700000000000_3");
}

#[test]
fn room_id_from_create_sigil_swap() {
    let hash = [0xab_u8; 32];
    let event_id = event_id_from_hash(&hash);
    let room_id = room_id_from_create(&event_id);
    assert!(room_id.as_str().starts_with('!'));
    // Suffix is byte-identical to the event_id (everything after the sigil).
    assert_eq!(&room_id.as_str()[1..], &event_id.as_str()[1..]);
}

/// Hand-authored v12 reference-hash vector with independent verification.
///
/// **Keep this test even though `base_version_event_id_matches_real_matrix_org_event`
/// and `base_version_event_id_matches_real_msc4242_event` below also exercise
/// the same pipeline against real homeserver outputs.** The hand-traced
/// `EXPECTED_POST_REDACTION` literal is the only place where the
/// post-redaction canonical bytes are spelled out in human-readable form,
/// which makes it auditable: when a regression splits between "redaction
/// changed shape" vs "sha256/canonical/b64 changed", the dual assertion
/// (`reference_hash == sha256(EXPECTED)` AND `id == "$pinned"`) tells you
/// which layer broke. The real-event vectors are end-to-end black-box
/// checks; this one is a glass-box check.
///
/// The spec appendix only carries v1-shaped content-hash vectors (already
/// pinned by `content_hash_spec_vector_*` above). There is no published
/// v12 reference-hash vector, so we author one and cross-check it by:
///
/// 1. Constructing an input event (`INPUT`).
/// 2. Manually computing what V11 redaction + MSC4242 carve-out + strip
///    `signatures`/`unsigned` should leave behind (`EXPECTED_POST_REDACTION`).
/// 3. Asserting `reference_hash(INPUT) == sha256(EXPECTED_POST_REDACTION)`.
///    The right-hand side runs SHA-256 (FIPS-verified by `sha256_known_vector`)
///    against bytes a human can read — if our redaction step diverges, this
///    assertion catches it.
/// 4. Additionally pinning `event_id_from_hash(reference_hash(INPUT))` so
///    a regression in `b64_url_unpadded` or the event_id format would also
///    fail this test.
///
/// For `m.room.message` events the V11 content keep-list is empty, so
/// `content` collapses to `{}`. `unsigned` is not in the top-level keep-list
/// → stripped by redaction. `signatures` IS in the keep-list but we strip
/// it after redaction (spec step). `prev_state_events` is preserved by our
/// MSC4242 wrapper. Final keys, sorted alphabetically:
/// `content, hashes, origin_server_ts, prev_events, prev_state_events,
///  room_id, sender, type`.
#[test]
fn reference_hash_v12_authored_vector() {
    // The input event — every field a v12 m.room.message can carry.
    let input = obj(json!({
        "type": "m.room.message",
        "sender": "@alice:example.org",
        "room_id": "!room:example.org",
        "content": { "msgtype": "m.text", "body": "hello" },
        "prev_events": ["$prev:example.org"],
        "prev_state_events": ["$ps:example.org"],
        "origin_server_ts": 1_700_000_000_000_u64,
        "hashes": { "sha256": "Y29udGVudGhhc2g" },
        "unsigned": { "age": 42 },
        "signatures": {}
    }));

    // What our pipeline (redact_for_hash → strip signatures → strip
    // unsigned → canonical-encode) MUST produce. Keys sorted; content
    // emptied (no keep-list entries for m.room.message); unsigned and
    // signatures removed; everything else preserved (prev_state_events
    // is the MSC4242 carve-out — V11 alone would have stripped it).
    const EXPECTED_POST_REDACTION: &[u8] = br#"{"content":{},"hashes":{"sha256":"Y29udGVudGhhc2g"},"origin_server_ts":1700000000000,"prev_events":["$prev:example.org"],"prev_state_events":["$ps:example.org"],"room_id":"!room:example.org","sender":"@alice:example.org","type":"m.room.message"}"#;

    let h = reference_hash(&input, base_version()).expect("redacts");

    // Independent cross-check: SHA-256 over the human-readable expected
    // bytes must equal our reference_hash output. If our redaction step
    // produces different bytes, this will fail.
    assert_eq!(
        h,
        sha256(EXPECTED_POST_REDACTION),
        "reference_hash diverges from sha256(hand-traced redaction bytes)"
    );

    // Pinned event_id — guards against regressions in `b64_url_unpadded`
    // or the `$<43 chars>` format. Recorded from the verified hash above.
    let id = event_id_from_hash(&h);
    assert_eq!(id.as_str(), "$mY2a13t3rnoKFepL_yWIHDCPjw7WoP1Rem5QJyvom9w",);
}

/// Cross-check against a real matrix.org-produced event_id.
/// Pre-MSC4242 event with `auth_events` on the wire
/// (not `prev_state_events`), so our redaction wrapper's save/restore
/// is a no-op and the result must match stock V11 behaviour byte-for-byte.
/// If this drifts, either ruma's `redact_in_place` changed or our
/// canonical encoding broke — both would be regressions.
#[test]
fn base_version_event_id_matches_real_matrix_org_event() {
    let raw_json = r#"{
  "auth_events": [
    "$Fw7pQdLu79h74bsZabn1UKXoXo7-q5M-cOwQxQxfh2c",
    "$WadCIT8wxAK3K7zCT9OmewBHyQFIzTRLo15lobAE3zE",
    "$7qryV2SHr6Vb7ztIf20gqFyCKWD6A7faRdHQnJaeXGc"
  ],
  "content": {
    "body": "ping",
    "m.mentions": {},
    "msgtype": "m.text"
  },
  "depth": 8,
  "hashes": {
    "sha256": "ASg2wblVle+n4idsXYALIQuBTk6I99UtfeOsvsMZX0I"
  },
  "origin_server_ts": 1779866621967,
  "prev_events": [
    "$7z8Yl5LzVNoP6iqWr580M0fv9-ZV8nE73ojfFEKATJc"
  ],
  "room_id": "!ySniwzsmihjTTwbBtv:matrix.org",
  "sender": "@kegan:matrix.org",
  "type": "m.room.message",
  "signatures": {
    "matrix.org": {
      "ed25519:a_RXGa": "zr5GHROMC0lSeRnBonZE1nFC1dqJLwe1IKxcOU66cuQuJaIH6KZCCwMAz6IqgXUQz3hX4FOmzem13vo3sz6WDg"
    }
  },
  "unsigned": {
    "age_ts": 1779866621967
  }
}"#;
    let raw = serde_json::value::RawValue::from_string(raw_json.to_owned()).expect("raw");
    let id = base_version_event_id(&raw).expect("computes");
    assert_eq!(id.as_str(), "$KXQOIuyr9pVHI6YAqMtwYCJbeh8-KtZbl8XCDHA53qY");
}

/// Cross-check against a real MSC4242 / v12 event_id. This event has
/// `prev_state_events` (not `auth_events`)
/// on the wire and a v12-format room_id (`!` + 43 url-safe-b64 chars),
/// so it exercises **the MSC4242 carve-out path itself**: without our
/// save/restore of `prev_state_events` across V11 redaction, the field
/// would be stripped and the resulting event_id would differ.
/// Complements `base_version_event_id_matches_real_matrix_org_event` which
/// only exercised stock V11 redaction.
#[test]
fn base_version_event_id_matches_real_msc4242_event() {
    let raw_json = r#"{
  "prev_events": [
    "$zo_-jrWvI_eBqBktaYF2uIZ4pS2hngkQ4J9wWm37w0g"
  ],
  "type": "m.room.power_levels",
  "sender": "@alice2:localhost",
  "content": {
    "ban": 50,
    "events": {
      "m.room.avatar": 50,
      "m.room.canonical_alias": 50,
      "m.room.encryption": 100,
      "m.room.history_visibility": 100,
      "m.room.name": 50,
      "m.room.power_levels": 100,
      "m.room.server_acl": 100,
      "m.room.tombstone": 150
    },
    "events_default": 0,
    "historical": 100,
    "invite": 50,
    "kick": 50,
    "m.call.invite": 50,
    "redact": 50,
    "state_default": 50,
    "users": {},
    "users_default": 0
  },
  "depth": 3,
  "prev_state_events": [
    "$zo_-jrWvI_eBqBktaYF2uIZ4pS2hngkQ4J9wWm37w0g"
  ],
  "room_id": "!KlUQEifCY1P4t_lJDp5enSu82bnnQWvjZXGXsv9FA_4",
  "state_key": "",
  "origin_server_ts": 1779867947339,
  "hashes": {
    "sha256": "nRF+dz1Qn0cLXL9GLjTEyR6BbsoOtx01LIYi9AUld1A"
  },
  "signatures": {
    "localhost": {
      "ed25519:a_vQAB": "NHb3pa0sPIxe8uEIxmrApZgj2rBCRwTDGAfmsnQ6IUq8jZBirpNo+BpMO+jC4geK89GJ1/yqz1z44rlLlVjpAg"
    }
  },
  "unsigned": {
    "age_ts": 1779867947339
  }
}"#;
    let raw = serde_json::value::RawValue::from_string(raw_json.to_owned()).expect("raw");
    let id = base_version_event_id(&raw).expect("computes");
    assert_eq!(id.as_str(), "$B551KEsRXrNE3knHLSP-QszuqJYSjasJECVcmP1JIkI");
}
