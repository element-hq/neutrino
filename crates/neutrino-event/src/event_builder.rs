//! Server-authored event construction and inbound-wire parsing.
//!
//! Two public entry points share the same downstream pipeline:
//!
//! - [`EventBuilder::build`] assembles a v12 / MSC4242 PDU, computes the
//!   content hash, inserts it into the event, computes the reference hash,
//!   derives the event_id, and (for `m.room.create`) lets [`parse_event`]
//!   derive the room_id from the event_id. It runs `parse_event` (wire
//!   format) and then `validate_pdu` (semantic rules) as final
//!   defence-in-depth checks so the bytes we just produced are guaranteed
//!   to round-trip through both validators.
//!
//! - [`from_wire`] is the inbound counterpart: it reads the canonical bytes
//!   as the source of truth, computes the reference hash to derive the
//!   event_id, runs `parse_event`, then `validate_pdu`, and classifies the
//!   outcome — a state-independent auth-rule failure comes back as
//!   [`Wire::Rejected`] (persisted rejected, not dropped at the wire edge),
//!   not an error (see `from_wire`'s docs).

use std::time::{SystemTime, UNIX_EPOCH};

use crate::event_id::{
    ContentHashCheck, EventIdError, b64_unpadded, check_content_hash, content_hash,
    redact_to_canonical_bytes,
};
use crate::room_version::RoomVersion;
use ruma::canonical_json::{CanonicalJsonObject, CanonicalJsonValue, try_from_json_map};
use ruma::{OwnedEventId, OwnedRoomId, OwnedUserId};
use serde::Serialize;
use serde_json::value::{RawValue, to_raw_value};
use serde_json::{Map, Value};

use crate::validate::{SemanticVerdict, parse_event, semantic_verdict, validate_pdu};
use crate::{Event, FormatError, JOIN_AUTHORISER_FIELD};

/// Builder for server-authored Matrix v12 PDUs.
///
/// `new` takes the strictly-required fields (`sender`, `type`, and the room
/// version the event is named under); everything else has a sensible default
/// applied at `build()` time. Setters consume and return `Self` for chaining.
///
/// **For `m.room.create` events**: do not set `room_id` (it's derived from
/// the computed event_id post-hash). The `state_key` must be `""`.
///
/// **For all other events**: `room_id` must be set, otherwise `build()`
/// returns `FormatError::MissingField("room_id")`.
#[derive(Debug, Clone)]
pub struct EventBuilder {
    sender: OwnedUserId,
    event_type: String,
    state_key: Option<String>,
    content: Value,
    room_id: Option<OwnedRoomId>,
    prev_events: Vec<OwnedEventId>,
    prev_state_events: Vec<OwnedEventId>,
    auth_events: Vec<OwnedEventId>,
    origin_server_ts: Option<u64>,
    unsigned: Option<Value>,
    signer: Option<std::sync::Arc<crate::sign::EventSigner>>,
    version: std::sync::Arc<RoomVersion>,
}

impl EventBuilder {
    /// Start a new builder for an event in a room of `version` — whose rules
    /// supply the id derivation, the identity-field stamping and the redaction
    /// keep-list. There is no default: an event cannot be named without its
    /// room's version, and guessing one invents a different event.
    ///
    /// Other defaults: `content` = `{}`, `origin_server_ts` = `now_ms()`
    /// (applied at `build()` time), all parent lists empty, `state_key` /
    /// `room_id` / `unsigned` absent.
    pub fn new(
        sender: OwnedUserId,
        event_type: String,
        version: std::sync::Arc<RoomVersion>,
    ) -> Self {
        Self {
            sender,
            event_type,
            state_key: None,
            content: Value::Object(Map::new()),
            room_id: None,
            prev_events: Vec::new(),
            prev_state_events: Vec::new(),
            auth_events: Vec::new(),
            origin_server_ts: None,
            unsigned: None,
            signer: None,
            version,
        }
    }

    pub fn state_key(mut self, state_key: String) -> Self {
        self.state_key = Some(state_key);
        self
    }

    /// Set the event `content`. Must serialise to a JSON object — non-object
    /// content is rejected at `build()` time with `InvalidFieldType`.
    pub fn content<T: Serialize>(mut self, content: T) -> Self {
        // A failed `to_value` here turns into a non-object Value which is
        // caught by `build()` rather than producing a spurious error from a
        // setter that the caller can't react to.
        self.content = serde_json::to_value(content).unwrap_or(Value::Null);
        self
    }

    pub fn room_id(mut self, room_id: OwnedRoomId) -> Self {
        self.room_id = Some(room_id);
        self
    }

    pub fn prev_events(mut self, ids: Vec<OwnedEventId>) -> Self {
        self.prev_events = ids;
        self
    }

    pub fn prev_state_events(mut self, ids: Vec<OwnedEventId>) -> Self {
        self.prev_state_events = ids;
        self
    }

    /// Set the server-calculated `auth_events` list (MSC4242: not on the
    /// wire). The caller computes this against state-before-event via
    /// `auth_events::calculate_auth_events`.
    pub fn auth_events(mut self, ids: Vec<OwnedEventId>) -> Self {
        self.auth_events = ids;
        self
    }

    pub fn origin_server_ts(mut self, ts: u64) -> Self {
        self.origin_server_ts = Some(ts);
        self
    }

    pub fn unsigned<T: Serialize>(mut self, unsigned: T) -> Self {
        self.unsigned = Some(serde_json::to_value(unsigned).unwrap_or(Value::Null));
        self
    }

    /// Sign the built event with this server's key (signed
    /// deployments; `None` — the default — matches the trusted-network mode,
    /// where events MUST NOT carry signatures). The signature is computed
    /// over the redacted canonical form, so it does not affect the reference
    /// hash or the event id; the signed `signatures` block rides `raw`.
    ///
    /// This also decides whether the event carries a content hash: `hashes`
    /// and `signatures` are two halves of one fact (cryptographic event
    /// integrity), so a signerless build emits neither — see `build`. It does
    /// therefore affect the event id, which covers `hashes`.
    pub fn signer(mut self, signer: Option<std::sync::Arc<crate::sign::EventSigner>>) -> Self {
        self.signer = signer;
        self
    }

    pub fn build(self) -> Result<Event, FormatError> {
        let is_create = self.event_type == "m.room.create";

        // Skeleton: non-create needs a room_id. (Create derives its own from
        // the event_id post-hash; any `.room_id(...)` on a create builder is
        // ignored and would in any case be rejected by `parse_event` if we
        // tried to inject it.)
        if !is_create && self.room_id.is_none() {
            return Err(FormatError::MissingField("room_id"));
        }
        // Skeleton: content must be a JSON object (v12 PDU schema).
        if !self.content.is_object() {
            return Err(FormatError::InvalidFieldType {
                field: "content",
                expected: "object",
            });
        }
        // Skeleton: unsigned, if set, must be a JSON object.
        if let Some(u) = &self.unsigned
            && !u.is_object()
        {
            return Err(FormatError::InvalidFieldType {
                field: "unsigned",
                expected: "object",
            });
        }

        // Assemble the unhashed JSON map: type, sender, content, prev_events,
        // prev_state_events, origin_server_ts, [state_key], [room_id],
        // [unsigned]. `room_id` is omitted iff this is a create event;
        // `auth_events` is struct-only and never appears in the raw (MSC4242).
        let mut map = Map::new();
        map.insert("type".to_owned(), Value::String(self.event_type.clone()));
        map.insert(
            "sender".to_owned(),
            Value::String(self.sender.as_str().to_owned()),
        );
        map.insert("content".to_owned(), self.content);
        map.insert(
            "prev_events".to_owned(),
            Value::Array(
                self.prev_events
                    .iter()
                    .map(|e| Value::String(e.as_str().to_owned()))
                    .collect(),
            ),
        );
        map.insert(
            "prev_state_events".to_owned(),
            Value::Array(
                self.prev_state_events
                    .iter()
                    .map(|e| Value::String(e.as_str().to_owned()))
                    .collect(),
            ),
        );
        let origin_server_ts = self.origin_server_ts.unwrap_or_else(now_ms);
        map.insert("origin_server_ts".to_owned(), Value::from(origin_server_ts));
        if let Some(sk) = &self.state_key {
            map.insert("state_key".to_owned(), Value::String(sk.clone()));
        }
        if !is_create {
            let rid = self.room_id.as_ref().expect("room_id checked above");
            map.insert("room_id".to_owned(), Value::String(rid.as_str().to_owned()));
        }
        if let Some(u) = self.unsigned {
            map.insert("unsigned".to_owned(), u);
        }

        // Convert to canonical-JSON. Surfaces float-in-content, out-of-range
        // integers, duplicate keys (impossible from serde Map but the API
        // exposes them) — anything that can't round-trip canonical JSON.
        let mut canon: CanonicalJsonObject =
            try_from_json_map(map).map_err(FormatError::NonCanonical)?;

        let version = self.version;

        // Stamp the version's identity-bearing fields, if its scheme has any.
        // Must precede the content hash and the signature so both cover them;
        // the base version's scheme inserts nothing, so this is a no-op there.
        version
            .stamp(&mut canon)
            .map_err(id_error_to_format_error)?;

        // Content hash → `hashes.sha256` (canonical-base64 standard alphabet
        // per spec). Order: content hash, insert, then reference hash, so the
        // reference hash covers the inserted content hash.
        //
        // Emitted only in signed deployments. The content hash exists solely so
        // the signature — computed over the *redacted* form, which keeps
        // `hashes` — transitively covers redactable content; with no signature
        // to anchor it, a self-attested hash proves nothing and is ~60 bytes of
        // pure overhead on a bandwidth-constrained link. So on a trusted
        // network (`trusted_network = true`, no signer) it is omitted, exactly
        // as signatures are.
        if self.signer.is_some() {
            let ch = content_hash(&canon);
            let mut hashes = CanonicalJsonObject::new();
            hashes.insert(
                "sha256".to_owned(),
                CanonicalJsonValue::String(b64_unpadded(&ch)),
            );
            canon.insert("hashes".to_owned(), CanonicalJsonValue::Object(hashes));
        }

        // Sign (signed deployments): over the redacted canonical
        // form, which strips `signatures` — so the reference hash below (and
        // therefore the event id) is identical signed or unsigned, and the
        // signature covers the just-inserted content hash.
        //
        // Not an `expect`: the builder's own fields satisfy ruma's redaction
        // preconditions, but `stamp` above can have inserted anything, so a
        // scheme is able to break them (a non-object `hashes`, say). A caller
        // bug in a scheme must surface as an error, not a panic.
        if let Some(signer) = &self.signer {
            signer
                .sign_event(&mut canon, &version)
                .map_err(ref_hash_error_to_format_error)?;
        }

        // Derive the event_id — the same function every receiver runs against
        // these bytes, which is what keeps the id a function of the event
        // rather than of who computed it. For the base version this is the
        // reference hash.
        let event_id = version.event_id(&canon).map_err(id_error_to_format_error)?;

        let raw = serialise_canonical(&canon);

        // Defence-in-depth: round-trip through the wire-format validator
        // (parse_event) then the semantic validator (validate_pdu). For
        // create events, parse_event derives room_id from event_id (sigil
        // swap), so we don't need to do that here.
        //
        // Failures here are caller bugs (not builder bugs): the builder
        // doesn't validate every field validate_pdu does — content shape
        // for `m.room.create` / `m.room.member` / `m.room.power_levels` is
        // rule-checked, count limits on `prev_events` /
        // `prev_state_events`, rule 9 (`@`-prefixed state_key vs sender)
        // etc. Bubble the `FormatError` up so the caller sees the specific
        // reason rather than a panic from inside the builder.
        let event = parse_event(raw, event_id, self.auth_events)?;
        validate_pdu(&event, &version)?;
        Ok(event)
    }
}

/// Parse + event-id-derive an inbound wire event.
///
/// Reads `raw` as the source of truth, computes its reference hash to derive
/// the event_id, verifies the content hash, then runs [`parse_event`] for the
/// structured fields (and the create-event room_id derivation). `auth_events`
/// are supplied by the caller because MSC4242 removes them from the wire.
///
/// **Content hash verification (Matrix S2S §"Validating hashes and signatures
/// on received events")**: if `hashes.sha256` doesn't match the recomputed
/// content hash, the event is redacted before being accepted — `raw` is
/// replaced with the canonical redacted form and that's what `parse_event`
/// sees. The event_id is unaffected (it's already computed over the redacted
/// form). The receiving server is expected to accept the redacted version
/// rather than drop the event entirely.
///
/// **Divergence — an event with no `hashes` at all is accepted as-is**, where
/// the spec would have it redacted. A trusted-network deployment
/// (`trusted_network = true`) emits neither signatures nor content hashes, so
/// the receipt check is driven by what the event carries rather than by local
/// policy: hash present ⇒ held to it, hash absent ⇒ nothing to check. That is
/// safe in signed mode too, because the signature covers the redacted form
/// *including* `hashes` — a relay cannot strip the field without invalidating
/// the signature, and an origin that never emitted one is only choosing not to
/// attest content it authored itself.
///
/// Errors:
/// - `raw` is not a JSON object (`InvalidFieldType { field: "<root>" }`).
/// - The object lacks `type` or has malformed `content`/`hashes`/`signatures`
///   shape (mapped via [`ref_hash_error_to_format_error`]).
/// - Any downstream `parse_event` rejection.
/// - Any `validate_pdu` failure classified [`SemanticVerdict::Drop`]
///   (receipt-check 1: size limits, fan-in caps, create rules) — such an
///   event never enters the system.
///
/// A `validate_pdu` failure classified [`SemanticVerdict::Reject`] (a
/// state-independent auth rule: v12 rules 9 / 5.1 / 10.1–10.3) is NOT an
/// error: the spec's verdict for those is *reject*, so the event comes back
/// as [`Wire::Rejected`] with `rejected = true` already set. Every caller is
/// thereby forced to decide what a rejected wire event means at its ingress
/// (persist-as-rejected, refuse the request, fail the join, …) — it is
/// impossible to obtain a malformed `Event` that still claims to be
/// accepted.
///
/// Returns an [`UnverifiedWire`]: parse/classification verdicts are decided
/// here, but the event's **provenance** (signature check when signing is on,
/// faith on a trusted network) is a separate, unskippable admission step —
/// see [`UnverifiedWire`].
///
/// Performance note: this parses `raw` twice — once here to a
/// `CanonicalJsonValue` for hash computation, then again in `parse_event`.
/// Acceptable for the federation receive path's current scale.
pub fn from_wire(
    raw: Box<RawValue>,
    auth_events: Vec<OwnedEventId>,
    version: &std::sync::Arc<RoomVersion>,
) -> Result<UnverifiedWire, FormatError> {
    let parsed: CanonicalJsonValue = serde_json::from_str(raw.get())?;
    let CanonicalJsonValue::Object(obj) = parsed else {
        return Err(FormatError::InvalidFieldType {
            field: "<root>",
            expected: "object",
        });
    };
    // The same derivation the author ran in `build` — never a transmitted id.
    let event_id = version.event_id(&obj).map_err(id_error_to_format_error)?;

    // Replace raw with the canonical redacted form on content-hash mismatch.
    // An event with no `hashes` at all is taken as-is: that is what a
    // trusted-network peer emits (see `EventBuilder::build`), and redacting
    // every such event would empty every message in the mesh.
    // The version's `redaction_keys.added` survive, so the redacted bytes can
    // still re-derive this event's id — receipt-check 3 redacts and carries on,
    // so the id must survive it.
    //
    // Not an `expect`: an `EventIdScheme::derive` need not touch redaction,
    // so a malformed `content`/`hashes`/`signatures` can reach here and fail.
    // Attacker-supplied bytes must not panic the ingress.
    let raw_to_parse = match check_content_hash(&obj) {
        ContentHashCheck::Absent | ContentHashCheck::Matches => raw,
        ContentHashCheck::Mismatch => {
            let bytes =
                redact_to_canonical_bytes(&obj, version).map_err(ref_hash_error_to_format_error)?;
            let s = String::from_utf8(bytes).expect("canonical JSON is valid UTF-8");
            RawValue::from_string(s).expect("canonical JSON parses as a RawValue")
        }
    };
    let event = parse_event(raw_to_parse, event_id, auth_events)?;
    let wire = match validate_pdu(&event, version) {
        Ok(()) => Wire::Valid(event),
        Err(e) => match semantic_verdict(&e) {
            SemanticVerdict::Drop => return Err(e),
            SemanticVerdict::Reject => {
                let mut event = event;
                event.rejected = true;
                Wire::Rejected(event, e)
            }
        },
    };
    Ok(UnverifiedWire {
        wire,
        obj,
        version: version.clone(),
    })
}

/// What an inbound event's wire bytes say about which room version names it.
///
/// Naming an event requires its room version, and the version is only knowable
/// from the room — so every ingress must resolve it *before* calling
/// [`from_wire`]. This is the pure half of that resolution: it reads the two
/// fields the answer depends on and nothing else. The store lookup is the
/// caller's, because this crate has no provider dependency by design.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomVersionKeys {
    /// The room this event claims to be in — look its version up in
    /// `rooms.room_version`. Absent on an `m.room.create`, which carries no
    /// `room_id` at all under v12 (the room id is derived from the create's own
    /// event id), and absent on a malformed event, which `from_wire` will
    /// reject once it is named.
    pub room_id: Option<OwnedRoomId>,
    /// `content.room_version` **of an `m.room.create`** — the one case where an
    /// event says its own version. Look it up in the registry: unknown means we
    /// do not speak this room's version and must refuse it. Absent from a
    /// create is permitted (v12 rule 1.3), and means the base version.
    ///
    /// Only ever set for a create, so it cannot be populated alongside
    /// [`room_id`](Self::room_id) by any well-formed event: a `room_version` in
    /// some other event type's content is that content's own business and says
    /// nothing about which version names the event.
    pub declared: Option<String>,
}

/// Read an inbound event's [`RoomVersionKeys`] from its wire bytes.
///
/// Deliberately not a full parse: only `type`, `room_id` and
/// `content.room_version` are deserialised. The `type` gate is not cosmetic —
/// without it any event could volunteer a `content.room_version` and offer the
/// caller two contradictory answers. Every *other* rejection of malformed bytes
/// belongs to [`from_wire`], which runs after the version is resolved (a create
/// that also carries a `room_id`, say, is refused there as
/// [`FormatError::CreateHasRoomId`]) — duplicating those checks here would let
/// the two disagree.
pub fn room_version_keys(raw: &RawValue) -> RoomVersionKeys {
    #[derive(serde::Deserialize)]
    struct Keys {
        r#type: Option<String>,
        room_id: Option<String>,
        content: Option<Content>,
    }
    #[derive(serde::Deserialize)]
    struct Content {
        room_version: Option<String>,
    }
    let Ok(keys) = serde_json::from_str::<Keys>(raw.get()) else {
        return RoomVersionKeys {
            room_id: None,
            declared: None,
        };
    };
    let is_create = keys.r#type.as_deref() == Some("m.room.create");
    RoomVersionKeys {
        room_id: keys.room_id.and_then(|r| r.parse().ok()),
        declared: is_create
            .then(|| keys.content.and_then(|c| c.room_version))
            .flatten(),
    }
}

/// A parsed-and-classified wire event whose **provenance has not been checked
/// yet**. [`from_wire`] only ever produces this; the only ways to reach
/// [`Wire`] are [`UnverifiedWire::admit_on_faith`] (trusted network) and
/// [`UnverifiedWire::verify`] (signature check) — the compiler demands a
/// provenance decision at every ingress, none can forget it. Federation
/// ingress code should not pick a method itself but route through
/// [`EventSecurity::admit`](crate::sign::EventSecurity::admit), which
/// dispatches on the deployment's security configuration.
#[derive(Debug)]
pub struct UnverifiedWire {
    wire: Wire,
    /// The original parsed object, retained for signature verification.
    /// Signatures are stripped from the signed byte string and preserved by
    /// redaction, so verifying against this is equivalent for both the
    /// as-received and the hash-mismatch-redacted event.
    obj: CanonicalJsonObject,
    /// The room version this event was parsed under, captured so
    /// [`verify`](Self::verify) computes the signed byte string under the same
    /// redaction keep-list the id was derived with — without every ingress
    /// having to carry the version a second time.
    version: std::sync::Arc<RoomVersion>,
}

impl UnverifiedWire {
    /// Admit the event on faith — no signature check. Correct ONLY on a
    /// trusted network (`trusted_network = true`: origin claims are accurate
    /// by assumption, and events carry no signatures at all) and in tests.
    /// Otherwise every ingress reaches [`Wire`] through
    /// [`EventSecurity::admit`](crate::sign::EventSecurity::admit) — a bare
    /// `admit_on_faith` in federation ingress code is a review flag.
    ///
    /// Two sanctioned exceptions carry the check elsewhere rather than skip it:
    /// - The `/send` transaction handler parses on faith and **defers** the
    ///   signature check to the inbound worker, which re-admits every staged
    ///   row via [`EventPolicy::admit_wire`](crate::sign::EventPolicy::admit_wire)
    ///   before applying it. The worker is the sole staged→applied authority
    ///   and staged rows are pre-auth (never served), so a bad-signature PDU is
    ///   dropped there and never reaches room state.
    /// - The `make_*` template rebuild takes only the template's DAG pointers
    ///   and re-signs + re-auths the event it builds, so the template's own
    ///   (necessarily absent) signature is irrelevant.
    pub fn admit_on_faith(self) -> Wire {
        self.wire
    }

    /// Admit the event after verifying a signature by its sender's server
    /// (signed deployments). Failure is Drop-class per the S-S receipt
    /// checks: a PDU failing the signature check never enters the system
    /// (unlike a content-hash mismatch, which [`from_wire`] already handled
    /// by redaction). A member event's `join_authorised_via_users_server`
    /// needs a valid signature by that user's server too (rule 5.2); failing
    /// it is Drop-class for the same reason, since signatures are outside the
    /// event id and a relay could strip one from a genuine join. A value that
    /// names no user is part of the event id, so that event is rejected.
    pub async fn verify(
        self,
        resolver: &dyn crate::sign::KeyResolver,
    ) -> Result<Wire, FormatError> {
        let origin = self.event().sender.server_name().as_str().to_owned();
        crate::sign::verify_event_signature(&self.obj, &origin, resolver, &self.version)
            .await
            .map_err(|e| FormatError::SignatureCheck(e.to_string()))?;
        match self.join_authoriser() {
            None => Ok(self.wire),
            Some(None) => Ok(self.wire.reject(FormatError::JoinAuthoriserNotUserId)),
            Some(Some(authoriser)) => {
                crate::sign::verify_event_signature(
                    &self.obj,
                    authoriser.server_name().as_str(),
                    resolver,
                    &self.version,
                )
                .await
                .map_err(|e| FormatError::AuthoriserSignature(e.to_string()))?;
                Ok(self.wire)
            }
        }
    }

    /// The `join_authorised_via_users_server` of an `m.room.member`: `None`
    /// when the key is absent, `Some(None)` when its value is not a user id.
    fn join_authoriser(&self) -> Option<Option<ruma::OwnedUserId>> {
        let event = self.event();
        if event.event_type != "m.room.member" {
            return None;
        }
        let value = event.content_value(JOIN_AUTHORISER_FIELD)?;
        Some(value.as_str().and_then(|s| s.parse().ok()))
    }

    /// The classified event, for pre-admission inspection (logging, routing).
    /// Deliberately a reference: the owned event is only obtainable through
    /// the admission methods above.
    pub fn event(&self) -> &Event {
        match &self.wire {
            Wire::Valid(ev) | Wire::Rejected(ev, _) => ev,
        }
    }
}

/// A parsed inbound wire event, classified at the parse boundary.
///
/// This is the only way to obtain an `Event` from wire bytes, so the
/// classification cannot be skipped: an event that fails a state-independent
/// auth rule travels as [`Wire::Rejected`] with `rejected = true` baked in —
/// "malformed but accepted" is unrepresentable. Callers that treat both
/// variants the same (staging, the worker) use [`Wire::into_event`]; callers
/// with an ingress-specific policy (fail the join, 400 the invite, persist
/// backfill as rejected) match.
#[derive(Debug)]
pub enum Wire {
    /// Passed every wire-format and semantic check.
    Valid(Event),
    /// Parseable (event_id derivable) but fails a state-independent auth rule
    /// (v12 rules 9 / 5.1 / 10.1–10.3). `Event.rejected` is already `true`;
    /// the error says which rule condemned it.
    Rejected(Event, FormatError),
}

impl Wire {
    /// The event, whatever its verdict. A [`Wire::Rejected`] event comes out
    /// with `rejected = true` set, so collapsing the variants can never
    /// launder a malformed event into an accepted one.
    pub fn into_event(self) -> Event {
        match self {
            Wire::Valid(ev) | Wire::Rejected(ev, _) => ev,
        }
    }

    /// Reject the event for `defect`. An already-rejected event keeps its
    /// first defect.
    fn reject(self, defect: FormatError) -> Self {
        match self {
            Wire::Valid(mut ev) => {
                ev.rejected = true;
                Wire::Rejected(ev, defect)
            }
            rejected @ Wire::Rejected(..) => rejected,
        }
    }

    /// Borrow the event, whatever its verdict.
    pub fn event(&self) -> &Event {
        match self {
            Wire::Valid(ev) | Wire::Rejected(ev, _) => ev,
        }
    }
}

/// Map an [`EventIdScheme`] failure onto the format vocabulary. A redaction
/// precondition is the reference-hash scheme's only failure mode and already
/// has a `FormatError` shape; anything else is scheme-specific and lands on
/// [`FormatError::EventId`] — both are drop-class (an event that cannot be
/// named cannot enter the system).
fn id_error_to_format_error(err: EventIdError) -> FormatError {
    match err {
        EventIdError::Redaction(e) => ref_hash_error_to_format_error(e),
        EventIdError::Scheme(msg) => FormatError::EventId(msg),
    }
}

fn ref_hash_error_to_format_error(
    err: ruma::canonical_json::CanonicalJsonFieldError,
) -> FormatError {
    use ruma::canonical_json::CanonicalJsonFieldError;
    match err {
        CanonicalJsonFieldError::Missing { path } if path == "type" => {
            // ruma's only documented `MissingField` here is the top-level
            // `type` field. Map to FormatError::MissingField for parity with
            // parse_event's vocabulary.
            FormatError::MissingField("type")
        }
        CanonicalJsonFieldError::InvalidType { path, .. } => {
            // ruma's path values for redaction preconditions are one of
            // "type" / "content" / "hashes" / "signatures". Map to
            // InvalidFieldType with a static field name.
            let field: &'static str = match path.as_str() {
                "type" => "type",
                "content" => "content",
                "hashes" => "hashes",
                "signatures" => "signatures",
                _ => "<unknown>",
            };
            FormatError::InvalidFieldType {
                field,
                expected: "object",
            }
        }
        // `CanonicalJsonFieldError` is `#[non_exhaustive]`; any future variant lands
        // here as a generic wire-malformed signal.
        _ => FormatError::InvalidFieldType {
            field: "<root>",
            expected: "well-formed v12 PDU",
        },
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn serialise_canonical(obj: &CanonicalJsonObject) -> Box<RawValue> {
    to_raw_value(obj).expect("CanonicalJsonObject is always serialisable to RawValue")
}

#[cfg(test)]
mod tests;
