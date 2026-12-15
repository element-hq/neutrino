use super::*;
use crate::ROOM_VERSION_ID;
use crate::room_version::base_version;
use serde_json::json;

fn raw(v: Value) -> Box<RawValue> {
    serde_json::value::to_raw_value(&v).expect("test fixture")
}

/// Every `FormatError` variant's verdict, pinned one by one. The match in
/// `semantic_verdict` is exhaustive (adding a variant breaks the compile
/// until classified); this pins the *chosen* class so a variant can't be
/// silently re-tiered — REJECT→DROP re-grows the gapfill-refetch wedge,
/// DROP→REJECT persists events the spec says are not valid events.
#[test]
fn semantic_verdict_classification_is_pinned_per_variant() {
    use SemanticVerdict::{Drop, Reject};
    let io_err = || serde_json::from_str::<Value>("{").unwrap_err();
    let cases: Vec<(FormatError, SemanticVerdict)> = vec![
        (FormatError::InvalidJson(io_err()), Drop),
        (FormatError::MissingField("type"), Drop),
        (
            FormatError::InvalidFieldType {
                field: "content",
                expected: "object",
            },
            Drop,
        ),
        (
            FormatError::MalformedId {
                field: "sender",
                value: "x".into(),
            },
            Drop,
        ),
        (FormatError::EventTooLarge, Drop),
        (FormatError::FieldTooLong("type"), Drop),
        (FormatError::AuthEventsPresent, Drop),
        (FormatError::TooManyPrevEvents, Drop),
        (FormatError::TooManyPrevStateEvents, Drop),
        (FormatError::CreateHasPrevEvents, Drop),
        (FormatError::CreateHasPrevStateEvents, Drop),
        (FormatError::CreateHasRoomId, Drop),
        (FormatError::CreateBadStateKey, Drop),
        (FormatError::UnrecognisedRoomVersion("9".into()), Drop),
        (FormatError::InvalidAdditionalCreators, Drop),
        // The state-independent auth rules: spec verdict = reject.
        (FormatError::StateKeyAtSignSenderMismatch, Reject),
        (FormatError::MemberMissingStateKey, Reject),
        (FormatError::MemberMissingMembership, Reject),
        (FormatError::PowerLevelsBadIntField("ban"), Reject),
        (FormatError::PowerLevelsBadObjectField("events"), Reject),
        (FormatError::PowerLevelsBadUsers, Reject),
    ];
    for (err, want) in cases {
        assert_eq!(semantic_verdict(&err), want, "misclassified: {err}");
    }
    // `NonCanonical` can't be constructed here (ruma's error type has no
    // public constructor); it is pinned as Drop by the exhaustive match.
}

/// v12 rule 9 exemptions: create and third_party_invite have terminal
/// spec rules (1 / 7) that end evaluation before rule 9 — an
/// `@`-prefixed state_key on them must NOT trip the mismatch check.
#[test]
fn rule_9_exempts_create_and_third_party_invite() {
    // third_party_invite: opaque token state_key that happens to start
    // with `@` and differs from the sender.
    let mut ev = base_event();
    ev["type"] = json!("m.room.third_party_invite");
    ev["state_key"] = json!("@opaque-token");
    let event = parse_event(
        raw(ev),
        eid("$Fw7pQdLu79h74bsZabn1UKXoXo7-q5M-cOwQxQxfh2c"),
        vec![],
    )
    .expect("parses");
    assert!(
        !matches!(
            validate_pdu(&event, base_version()),
            Err(FormatError::StateKeyAtSignSenderMismatch)
        ),
        "rule 9 must not evaluate for third_party_invite"
    );
    // Non-exempt custom type with the same shape still trips it.
    let mut ev = base_event();
    ev["type"] = json!("m.example.custom");
    ev["state_key"] = json!("@bob:example.org");
    let event = parse_event(
        raw(ev),
        eid("$Fw7pQdLu79h74bsZabn1UKXoXo7-q5M-cOwQxQxfh2c"),
        vec![],
    )
    .expect("parses");
    assert!(matches!(
        validate_pdu(&event, base_version()),
        Err(FormatError::StateKeyAtSignSenderMismatch)
    ));
}

fn eid(s: &str) -> OwnedEventId {
    s.parse().expect("test fixture event id")
}

/// Minimal non-create event with every required PDU field populated.
fn base_event() -> Value {
    json!({
        "type": "m.room.message",
        "sender": "@alice:example.org",
        "room_id": "!room123:example.org",
        "content": { "msgtype": "m.text", "body": "hi" },
        "prev_events": ["$prev1:example.org"],
        "prev_state_events": [],
        "depth": 1,
        "origin_server_ts": 1_700_000_000_000_u64,
        "hashes": { "sha256": "abc123" }
    })
}

/// Minimal v12 create event.
fn base_create() -> Value {
    json!({
        "type": "m.room.create",
        "sender": "@alice:example.org",
        "content": { "room_version": ROOM_VERSION_ID },
        "prev_events": [],
        "depth": 0,
        "origin_server_ts": 1_700_000_000_000_u64,
        "hashes": { "sha256": "abc123" },
        "state_key": ""
    })
}

#[test]
fn happy_path_message() {
    let ev =
        parse_event(raw(base_event()), eid("$ev1:example.org"), vec![]).expect("valid message");
    assert_eq!(ev.event_type, "m.room.message");
    assert_eq!(ev.prev_events.len(), 1);
    assert!(ev.state_key.is_none());
}

#[test]
fn happy_path_create() {
    let ev =
        parse_event(raw(base_create()), eid("$create:example.org"), vec![]).expect("valid create");
    assert_eq!(ev.event_type, "m.room.create");
    // room_id is derived from the event_id via sigil swap.
    assert_eq!(ev.room_id.as_str(), "!create:example.org");
}

// ---------- auth_events present ----------
#[test]
fn rejects_auth_events_on_wire() {
    let mut v = base_event();
    v["auth_events"] = json!(["$a:example.org"]);
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::AuthEventsPresent)
    ));
}

// ---------- too many prev_(state_)events (validate_pdu) ----------
#[test]
fn validate_pdu_rejects_prev_events_over_20() {
    let mut v = base_event();
    v["prev_events"] = json!(
        (0..21)
            .map(|i| format!("$p{i}:example.org"))
            .collect::<Vec<_>>()
    );
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::TooManyPrevEvents)
    ));
}

#[test]
fn validate_pdu_rejects_prev_state_events_over_20() {
    let mut v = base_event();
    v["prev_state_events"] = json!(
        (0..21)
            .map(|i| format!("$p{i}:example.org"))
            .collect::<Vec<_>>()
    );
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::TooManyPrevStateEvents)
    ));
}

// ---------- create has prev_(state_)events (validate_pdu) ----------
#[test]
fn validate_pdu_rejects_create_with_prev_events() {
    let mut v = base_create();
    v["prev_events"] = json!(["$prev:example.org"]);
    let ev = parse_event(raw(v), eid("$create:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::CreateHasPrevEvents)
    ));
}

#[test]
fn validate_pdu_rejects_create_with_prev_state_events() {
    let mut v = base_create();
    v["prev_state_events"] = json!(["$prev:example.org"]);
    let ev = parse_event(raw(v), eid("$create:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::CreateHasPrevStateEvents)
    ));
}

#[test]
fn validate_pdu_rejects_create_with_non_empty_state_key() {
    // Rule 9 exempts m.room.create, so this check is the only thing
    // rejecting a create with a junk state_key. A create must have
    // state_key "" — non-empty is dropped (it could never ground a room).
    let mut v = base_create();
    v["state_key"] = json!("@evil:example.org");
    let ev = parse_event(raw(v), eid("$create:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::CreateBadStateKey)
    ));
}

#[test]
fn validate_pdu_rejects_create_with_missing_state_key() {
    let mut v = base_create();
    v.as_object_mut().expect("obj").remove("state_key");
    let ev = parse_event(raw(v), eid("$create:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::CreateBadStateKey)
    ));
}

// ---------- create has room_id (parse_event — wire-only check) ----------
#[test]
fn rejects_create_with_room_id() {
    let mut v = base_create();
    v["room_id"] = json!("!fake:example.org");
    assert!(matches!(
        parse_event(raw(v), eid("$create:example.org"), vec![]),
        Err(FormatError::CreateHasRoomId)
    ));
}

// ---------- unrecognised room_version (validate_pdu) ----------
#[test]
fn validate_pdu_rejects_unrecognised_room_version() {
    let mut v = base_create();
    v["content"] = json!({ "room_version": "11" });
    let ev = parse_event(raw(v), eid("$create:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::UnrecognisedRoomVersion(_))
    ));
}

#[test]
fn validate_pdu_accepts_create_without_room_version_field() {
    // "default value" handling is separate from "is value valid": when
    // room_version is absent we don't reject.
    let mut v = base_create();
    v["content"] = json!({});
    let ev = parse_event(raw(v), eid("$create:example.org"), vec![]).expect("wire ok");
    validate_pdu(&ev, base_version()).expect("absent room_version is permitted");
}

// ---------- additional_creators (validate_pdu) ----------
#[test]
fn validate_pdu_rejects_additional_creators_non_array() {
    let mut v = base_create();
    v["content"] =
        json!({ "room_version": ROOM_VERSION_ID, "additional_creators": "@bob:example.org" });
    let ev = parse_event(raw(v), eid("$create:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::InvalidAdditionalCreators)
    ));
}

#[test]
fn validate_pdu_rejects_additional_creators_with_bad_user_id() {
    let mut v = base_create();
    v["content"] =
        json!({ "room_version": ROOM_VERSION_ID, "additional_creators": ["not-a-user-id"] });
    let ev = parse_event(raw(v), eid("$create:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::InvalidAdditionalCreators)
    ));
}

#[test]
fn validate_pdu_accepts_additional_creators_valid() {
    let mut v = base_create();
    v["content"] = json!({
        "room_version": ROOM_VERSION_ID,
        "additional_creators": ["@bob:example.org", "@carol:example.org"]
    });
    let ev = parse_event(raw(v), eid("$create:example.org"), vec![]).expect("wire ok");
    validate_pdu(&ev, base_version()).expect("valid additional_creators");
}

// ---------- m.room.member missing parts (validate_pdu) ----------
#[test]
fn validate_pdu_rejects_member_without_state_key() {
    let mut v = base_event();
    v["type"] = json!("m.room.member");
    v["content"] = json!({ "membership": "join" });
    // state_key absent
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::MemberMissingStateKey)
    ));
}

#[test]
fn validate_pdu_rejects_member_without_membership() {
    let mut v = base_event();
    v["type"] = json!("m.room.member");
    v["state_key"] = json!("@alice:example.org");
    v["content"] = json!({});
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::MemberMissingMembership)
    ));
}

// ---------- rule 9 (@-prefixed state_key must match sender) (validate_pdu) ----------
#[test]
fn validate_pdu_rejects_at_state_key_mismatch() {
    let mut v = base_event();
    v["type"] = json!("m.some.thing");
    v["state_key"] = json!("@bob:example.org");
    // sender = @alice — mismatch
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::StateKeyAtSignSenderMismatch)
    ));
}

#[test]
fn validate_pdu_accepts_at_state_key_matching_sender() {
    let mut v = base_event();
    v["type"] = json!("m.something");
    v["state_key"] = json!("@alice:example.org");
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    validate_pdu(&ev, base_version()).expect("state_key matches sender");
}

#[test]
fn validate_pdu_accepts_non_at_state_key() {
    let mut v = base_event();
    v["type"] = json!("m.room.topic");
    v["state_key"] = json!("");
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    validate_pdu(&ev, base_version()).expect("empty state_key ok");
}

#[test]
fn validate_pdu_rule_9_does_not_apply_to_m_room_member() {
    // Invite of @bob by @alice: state_key=@bob, sender=@alice — normal
    // membership operation. Rule 9 would reject naively; rule 5 owns
    // m.room.member end-to-end so rule 9 must skip it.
    let mut v = base_event();
    v["type"] = json!("m.room.member");
    v["state_key"] = json!("@bob:example.org");
    v["content"] = json!({ "membership": "invite" });
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    validate_pdu(&ev, base_version())
        .expect("m.room.member with different state_key/sender is valid");
}

// ---------- power_levels content (validate_pdu) ----------
#[test]
fn validate_pdu_rejects_power_levels_non_integer_int_field() {
    let mut v = base_event();
    v["type"] = json!("m.room.power_levels");
    v["state_key"] = json!("");
    v["content"] = json!({ "users_default": "high" });
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::PowerLevelsBadIntField("users_default"))
    ));
}

#[test]
fn validate_pdu_rejects_power_levels_events_non_int_value() {
    let mut v = base_event();
    v["type"] = json!("m.room.power_levels");
    v["state_key"] = json!("");
    v["content"] = json!({ "events": { "m.room.name": "yes" } });
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::PowerLevelsBadObjectField("events"))
    ));
}

#[test]
fn validate_pdu_rejects_power_levels_users_bad_user_id() {
    let mut v = base_event();
    v["type"] = json!("m.room.power_levels");
    v["state_key"] = json!("");
    v["content"] = json!({ "users": { "not-a-user-id": 50 } });
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::PowerLevelsBadUsers)
    ));
}

#[test]
fn validate_pdu_rejects_power_levels_users_non_int_value() {
    let mut v = base_event();
    v["type"] = json!("m.room.power_levels");
    v["state_key"] = json!("");
    v["content"] = json!({ "users": { "@alice:example.org": "boss" } });
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::PowerLevelsBadUsers)
    ));
}

#[test]
fn validate_pdu_accepts_valid_power_levels() {
    let mut v = base_event();
    v["type"] = json!("m.room.power_levels");
    v["state_key"] = json!("");
    v["content"] = json!({
        "users_default": 0,
        "events_default": 0,
        "state_default": 50,
        "ban": 50,
        "redact": 50,
        "kick": 50,
        "invite": 50,
        "users": { "@alice:example.org": 100 },
        "events": { "m.room.name": 50 },
        "notifications": { "room": 50 }
    });
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    validate_pdu(&ev, base_version()).expect("valid power_levels");
}

// ---------- malformed IDs ----------
#[test]
fn rejects_malformed_sender() {
    let mut v = base_event();
    v["sender"] = json!("not-a-user-id");
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::MalformedId {
            field: "sender",
            ..
        })
    ));
}

#[test]
fn rejects_malformed_room_id_on_non_create() {
    let mut v = base_event();
    v["room_id"] = json!("not-a-room-id");
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::MalformedId {
            field: "room_id",
            ..
        })
    ));
}

#[test]
fn rejects_malformed_prev_event_id() {
    let mut v = base_event();
    v["prev_events"] = json!(["not-an-id"]);
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::MalformedId {
            field: "prev_events",
            ..
        })
    ));
}

// ---------- required PDU fields ----------
#[test]
fn rejects_missing_type() {
    let mut v = base_event();
    v.as_object_mut().unwrap().remove("type");
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::MissingField("type"))
    ));
}

#[test]
fn rejects_missing_sender() {
    let mut v = base_event();
    v.as_object_mut().unwrap().remove("sender");
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::MissingField("sender"))
    ));
}

#[test]
fn rejects_missing_content() {
    let mut v = base_event();
    v.as_object_mut().unwrap().remove("content");
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::MissingField("content"))
    ));
}

#[test]
fn ignores_depth_field_when_present() {
    // `depth` is silently accepted on the wire for interop with non-MSC4242
    // senders but never parsed into the `Event` struct. Both presence
    // (any integer) and absence parse the same.
    let mut with_depth = base_event();
    with_depth["depth"] = json!(42);
    let mut without_depth = base_event();
    without_depth.as_object_mut().unwrap().remove("depth");

    parse_event(raw(with_depth), eid("$e:example.org"), vec![]).expect("depth tolerated");
    parse_event(raw(without_depth), eid("$e:example.org"), vec![]).expect("missing depth ok");
}

/// `hashes` is optional: a trusted-network peer omits it along with
/// signatures, so an event without one is well-formed. (Whether a *present*
/// hash is correct is `from_wire`'s receipt check, not a format rule.)
#[test]
fn accepts_missing_hashes() {
    let mut v = base_event();
    v.as_object_mut().unwrap().remove("hashes");
    parse_event(raw(v), eid("$e:example.org"), vec![]).expect("missing hashes is well-formed");
}

#[test]
fn rejects_hashes_non_string_value() {
    let mut v = base_event();
    v["hashes"] = json!({ "sha256": 123 });
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::InvalidFieldType {
            field: "hashes",
            ..
        })
    ));
}

#[test]
fn rejects_missing_origin_server_ts() {
    let mut v = base_event();
    v.as_object_mut().unwrap().remove("origin_server_ts");
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::MissingField("origin_server_ts"))
    ));
}

#[test]
fn rejects_non_integer_origin_server_ts() {
    let mut v = base_event();
    v["origin_server_ts"] = json!("yesterday");
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::InvalidFieldType {
            field: "origin_server_ts",
            ..
        })
    ));
}

#[test]
fn rejects_state_key_null() {
    // null state_key is a wire-format error, not absent.
    let mut v = base_event();
    v["type"] = json!("m.room.topic");
    v["state_key"] = json!(null);
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::InvalidFieldType {
            field: "state_key",
            ..
        })
    ));
}

#[test]
fn rejects_missing_prev_events() {
    let mut v = base_event();
    v.as_object_mut().unwrap().remove("prev_events");
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::MissingField("prev_events"))
    ));
}

#[test]
fn rejects_missing_prev_state_events_on_non_create() {
    let mut v = base_event();
    v.as_object_mut().unwrap().remove("prev_state_events");
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::MissingField("prev_state_events"))
    ));
}

#[test]
fn rejects_non_create_without_room_id() {
    let mut v = base_event();
    v.as_object_mut().unwrap().remove("room_id");
    assert!(matches!(
        parse_event(raw(v), eid("$e:example.org"), vec![]),
        Err(FormatError::MissingField("room_id"))
    ));
}

// ---------- size limits (validate_pdu) ----------

/// Canonical-JSON byte length of a fixture value — the measure the
/// whole-PDU limit is defined over.
fn canonical_len(v: &Value) -> usize {
    let obj: ruma::canonical_json::CanonicalJsonObject =
        serde_json::from_value(v.clone()).expect("test fixture is canonical-encodable");
    canonical(&obj).len()
}

/// base_event with an ASCII `content.pad` sized so the whole event's
/// canonical encoding is exactly `target` bytes.
fn event_with_canonical_size(target: usize) -> Value {
    let mut v = base_event();
    v["content"]["pad"] = json!("");
    let without_pad = canonical_len(&v);
    v["content"]["pad"] = json!("a".repeat(target - without_pad));
    assert_eq!(canonical_len(&v), target, "pad math");
    v
}

#[test]
fn validate_pdu_accepts_event_at_exactly_max_pdu_bytes() {
    let v = event_with_canonical_size(65536);
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    validate_pdu(&ev, base_version()).expect("event at exactly 65536 canonical bytes is accepted");
}

#[test]
fn validate_pdu_rejects_event_one_byte_over_max_pdu_bytes() {
    let v = event_with_canonical_size(65537);
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::EventTooLarge)
    ));
}

#[test]
fn validate_pdu_accepts_type_at_255_bytes() {
    let mut v = base_event();
    v["type"] = json!("a".repeat(255));
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    validate_pdu(&ev, base_version()).expect("255-byte type is accepted");
}

#[test]
fn validate_pdu_rejects_type_over_255_bytes() {
    let mut v = base_event();
    v["type"] = json!("a".repeat(256));
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::FieldTooLong("type"))
    ));
}

#[test]
fn validate_pdu_accepts_state_key_at_255_bytes() {
    let mut v = base_event();
    v["type"] = json!("m.room.topic");
    v["state_key"] = json!("s".repeat(255));
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    validate_pdu(&ev, base_version()).expect("255-byte state_key is accepted");
}

#[test]
fn validate_pdu_rejects_state_key_over_255_bytes() {
    let mut v = base_event();
    v["type"] = json!("m.room.topic");
    v["state_key"] = json!("s".repeat(256));
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::FieldTooLong("state_key"))
    ));
}

#[test]
fn validate_pdu_field_limits_measure_utf8_bytes_not_codepoints() {
    // 'é' is 2 UTF-8 bytes. 128 of them = 128 codepoints but 256 bytes:
    // synapse's codepoint check passes and its byte check rejects, and the
    // event is rejected in every room version (the strict-bytes flag only
    // affects persistence, not acceptance). Pin the same bytes semantics.
    let mut v = base_event();
    v["type"] = json!("é".repeat(128));
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    assert!(matches!(
        validate_pdu(&ev, base_version()),
        Err(FormatError::FieldTooLong("type"))
    ));

    // 127 'é' + 1 ASCII char = 128 codepoints, 255 bytes — accepted.
    let mut v = base_event();
    v["type"] = json!(format!("{}a", "é".repeat(127)));
    let ev = parse_event(raw(v), eid("$e:example.org"), vec![]).expect("wire ok");
    validate_pdu(&ev, base_version()).expect("255-byte multibyte type is accepted");
}

// ---------- signatures field is ignored ----------
#[test]
fn ignores_signatures_field_present() {
    let mut v = base_event();
    v["signatures"] = json!({ "example.org": { "ed25519:key": "sig" } });
    parse_event(raw(v), eid("$e:example.org"), vec![])
        .expect("signatures field accepted but not verified");
}

#[test]
fn ignores_signatures_field_absent() {
    // base_event has no signatures field — still accepted.
    parse_event(raw(base_event()), eid("$e:example.org"), vec![])
        .expect("missing signatures accepted under trusted-network policy");
}
