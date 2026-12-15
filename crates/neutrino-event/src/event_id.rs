//! Hashing and event-id derivation.
//!
//! Used by:
//! - [`EventBuilder`](crate::event_builder::EventBuilder) (server-authored
//!   events)
//! - [`from_wire`](crate::event_builder::from_wire) (federation receive)
//!
//! Layered as:
//! - **Internal primitives** — `canonical`, `sha256`, two base64 flavours,
//!   `redact_for_hash`.
//! - **Public spec functions** — `content_hash`, `reference_hash`,
//!   `event_id_from_hash`, `room_id_from_create`.
//!
//! Which redaction keep-list and which derivation apply is a property of the
//! room's version, so the functions here take a [`RoomVersion`] rather than
//! hardcoding v12 — see `room_version.rs`.

use base64::Engine;
use base64::engine::general_purpose;
use ruma::canonical_json::{
    CanonicalJsonFieldError, CanonicalJsonObject, CanonicalJsonValue, redact_in_place,
};
use ruma::{EventId, OwnedEventId, OwnedRoomId};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::room_version::RoomVersion;

/// Serialise a canonical-JSON object to its canonical byte representation.
///
/// `CanonicalJsonObject` is a `BTreeMap<String, CanonicalJsonValue>` whose
/// `serde::Serialize` impl already produces canonical-JSON output (sorted
/// keys, no whitespace, integer range check, no NaN/Inf). This wrapper
/// pinpoints the call site so any future change to the encoding lives in
/// one place.
pub(crate) fn canonical(obj: &CanonicalJsonObject) -> Vec<u8> {
    // `serde_json::to_vec` against a `CanonicalJsonObject` cannot fail: the
    // value tree was already validated when constructing the
    // `CanonicalJsonValue`s, and `BTreeMap`/`Vec`/`String`/primitives never
    // fail to serialise.
    serde_json::to_vec(obj).expect("CanonicalJsonObject is always serialisable")
}

/// SHA-256 of `bytes`.
pub(crate) fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Standard-alphabet base64, no padding.
///
/// Used for the `hashes.sha256` field — the Matrix spec specifies
/// "unpadded Base64" (standard alphabet, no `=` padding) for content hashes.
/// Exposed for consumers (e.g. `EventBuilder`) that need to embed the b64
/// form of a content hash into wire JSON.
pub fn b64_unpadded(bytes: &[u8]) -> String {
    general_purpose::STANDARD_NO_PAD.encode(bytes)
}

/// URL-safe-alphabet base64, no padding.
///
/// Used internally for the event_id suffix (v3+):
/// `event_id = "$" + b64url_unpadded(reference_hash)`. Not exposed publicly
/// — callers should use [`event_id_from_hash`] which wraps it.
pub(crate) fn b64_url_unpadded(bytes: &[u8]) -> String {
    general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// Redaction for reference-hash computation, under one room version's rules.
///
/// Runs ruma's `redact_in_place` against the version's redaction rules and
/// applies its [`RedactionKeys`](crate::room_version::RedactionKeys): `added`
/// are preserved across the call (ruma's keep-list does not mention them —
/// MSC4242's `prev_state_events`, and whatever a stamping [`EventIdScheme`]
/// writes), `removed` are stripped after it.
///
/// On error the saved keys are restored before returning, so the caller sees
/// the input in its original shape regardless of outcome.
pub(crate) fn redact_for_hash(
    obj: &mut CanonicalJsonObject,
    version: &RoomVersion,
) -> Result<(), CanonicalJsonFieldError> {
    // Only the keys actually present are touched; a version with nothing to
    // preserve (or an event carrying none of them) allocates nothing.
    let saved: Vec<(&'static str, CanonicalJsonValue)> = version
        .redaction_keys
        .added
        .iter()
        .filter_map(|k| obj.remove(*k).map(|v| (*k, v)))
        .collect();
    let result = redact_in_place(obj, &version.rules.redaction, None);
    for (k, v) in saved {
        obj.insert(k.to_owned(), v);
    }
    result?;
    for k in version.redaction_keys.removed {
        obj.remove(*k);
    }
    Ok(())
}

/// Content hash of an unhashed event object.
///
/// Spec: <https://spec.matrix.org/v1.18/server-server-api/#calculating-the-content-hash-for-an-event>.
/// Removes `unsigned`, `signatures`, `hashes` from a clone of the input,
/// canonical-encodes, SHA-256s. The b64-encoded form goes into the event's
/// `hashes.sha256` field before signing.
pub fn content_hash(obj: &CanonicalJsonObject) -> [u8; 32] {
    let mut clone = obj.clone();
    clone.remove("unsigned");
    clone.remove("signatures");
    clone.remove("hashes");
    sha256(&canonical(&clone))
}

/// Reference hash of an event object — feeds the v3+ event_id.
///
/// Spec: <https://spec.matrix.org/v1.18/server-server-api/#calculating-the-reference-hash-for-an-event>.
/// Runs [`redact_to_canonical_bytes`] and SHA-256s the result.
pub fn reference_hash(
    obj: &CanonicalJsonObject,
    version: &RoomVersion,
) -> Result<[u8; 32], CanonicalJsonFieldError> {
    Ok(sha256(&redact_to_canonical_bytes(obj, version)?))
}

/// Apply the room version's redaction rules (keeping its
/// [`RedactionKeys`](crate::room_version::RedactionKeys)), strip
/// `signatures` and `unsigned`, and return the canonical-JSON bytes.
///
/// Used as an internal step of [`reference_hash`], as the byte string a
/// signature covers, and by from-wire callers that need the redacted form on
/// content-hash mismatch (Matrix S2S §"Validating hashes and signatures on
/// received events": "If the content hashes are not present, or do not match
/// the supplied content, then the receiving server must redact the event
/// before accepting it").
///
/// Returns `CanonicalJsonFieldError` only if the input violates ruma's redaction
/// preconditions (non-object `content`/`hashes`/`signatures`, missing `type`).
pub fn redact_to_canonical_bytes(
    obj: &CanonicalJsonObject,
    version: &RoomVersion,
) -> Result<Vec<u8>, CanonicalJsonFieldError> {
    let mut clone = obj.clone();
    redact_for_hash(&mut clone, version)?;
    clone.remove("signatures");
    clone.remove("unsigned");
    Ok(canonical(&clone))
}

/// The three states an inbound event's content hash can be in. `Absent` is
/// distinct from `Mismatch` because a trusted-network deployment omits
/// `hashes` entirely (it is dead weight without signatures to anchor it), so
/// "no hash" and "wrong hash" call for different receipt handling — see
/// [`from_wire`](crate::event_builder::from_wire).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentHashCheck {
    /// No `hashes` field on the event at all.
    Absent,
    /// `hashes.sha256` is present and equals the recomputed content hash.
    Matches,
    /// `hashes` is present but its `sha256` entry is missing, not a string, or
    /// does not equal the recomputed content hash.
    Mismatch,
}

/// Check an event's content hash against its `hashes.sha256` field.
///
/// An event carrying `hashes` at all is held to it: a missing / non-string /
/// unequal `sha256` is a [`ContentHashCheck::Mismatch`], not an
/// [`Absent`](ContentHashCheck::Absent).
///
/// Spec: <https://spec.matrix.org/v1.18/server-server-api/#calculating-the-content-hash-for-an-event>.
pub fn check_content_hash(obj: &CanonicalJsonObject) -> ContentHashCheck {
    let Some(hashes) = obj.get("hashes") else {
        return ContentHashCheck::Absent;
    };
    let CanonicalJsonValue::Object(hashes) = hashes else {
        return ContentHashCheck::Mismatch;
    };
    let Some(CanonicalJsonValue::String(expected)) = hashes.get("sha256") else {
        return ContentHashCheck::Mismatch;
    };
    if *expected == b64_unpadded(&content_hash(obj)) {
        ContentHashCheck::Matches
    } else {
        ContentHashCheck::Mismatch
    }
}

/// Format an event_id from a reference hash. v3+ rooms only.
///
/// `event_id = "$" + url-safe-unpadded-base64(reference_hash)`.
pub fn event_id_from_hash(hash: &[u8; 32]) -> OwnedEventId {
    let s = format!("${}", b64_url_unpadded(hash));
    // 43 url-safe-b64 chars after `$` is always a syntactically valid event_id.
    OwnedEventId::try_from(s).expect("'$' + 43 url-safe-b64 chars is a valid event_id")
}

/// **Test fixtures only**: an event's id under the base room version, from its
/// canonical wire bytes.
///
/// Production code cannot name an event this way, and is not able to reach this
/// function: an event is named under the version of the room it belongs to
/// ([`RoomVersion::event_id`]), which raw bytes alone cannot say. It exists for
/// fixtures that hand-assemble an [`Event`](crate::Event) instead of going
/// through [`EventBuilder`](crate::event_builder::EventBuilder) and still want
/// an id that matches their bytes, so it is gated behind the `test-support`
/// feature (enabled as a dev-dependency by the crates whose tests need it).
#[cfg(any(test, feature = "test-support"))]
pub fn base_version_event_id(
    raw: &serde_json::value::RawValue,
) -> Result<OwnedEventId, EventIdError> {
    let parsed: CanonicalJsonValue = serde_json::from_str(raw.get())
        .map_err(|e| EventIdError::Scheme(format!("raw is not valid JSON: {e}")))?;
    let CanonicalJsonValue::Object(obj) = parsed else {
        return Err(EventIdError::Scheme(
            "raw JSON root is not an object".to_owned(),
        ));
    };
    crate::room_version::base_version().event_id(&obj)
}

/// How event ids are derived from event bytes.
///
/// v12 mandates the reference hash ([`ReferenceHashIds`], the base version's
/// scheme and the only one in this repository). The trait exists so another
/// room version can name events more cheaply — which version a room uses is
/// agreed mesh-wide because it rides in the create event, so this is a
/// [`RoomVersion`] field and never a per-deployment setting.
///
/// The load-bearing invariant is that an id stays a pure function of the event's
/// canonical bytes: nothing transmits an id, every receiver recomputes the same
/// one, and no side table exists. That is why the outbound and inbound halves
/// are split — [`stamp`](Self::stamp) may *add* the inputs an id is derived
/// from, but only [`derive`](Self::derive) turns bytes into an id, and both the
/// authoring and the receiving side call it.
pub trait EventIdScheme: Send + Sync + std::fmt::Debug {
    /// Outbound only: stamp any identity-bearing fields this scheme needs into
    /// `obj`. Runs *before* the content hash and the signature are computed, so
    /// both cover whatever is inserted. Default: insert nothing.
    fn stamp(&self, obj: &mut CanonicalJsonObject) -> Result<(), EventIdError> {
        let _ = obj;
        Ok(())
    }

    /// The event's id, from its canonical object alone. Pure — no side effects,
    /// no I/O, no dependence on room state or on what the receiver has seen.
    /// Reached through [`RoomVersion::event_id`], which is what supplies
    /// `version`: a scheme that reads the version's redaction rules (the
    /// reference hash does) gets the rules of the room the event is *in*, not
    /// of whichever version happens to hold this scheme.
    ///
    /// Three further obligations the reference hash meets for free, and which
    /// an implementor MUST uphold because subsystems depend on them:
    ///
    /// - **Redaction-invariant.** Receipt-check 3 redacts an event whose
    ///   content hash does not match and carries on with it, so the id must be
    ///   the same before and after. This is what the version's
    ///   [`RedactionKeys::added`](crate::room_version::RedactionKeys::added)
    ///   exists to guarantee: whatever `derive` reads must be listed there, or
    ///   redaction strips it.
    /// - **Signature-invariant.** A resident co-signing a join/leave/invite
    ///   must not rename the event, so `derive` must ignore `signatures`
    ///   (and `unsigned`, which is likewise not covered).
    /// - **Collision-free.** Two distinct events must never derive the same id.
    ///   Stores dedupe by id, so a reused id is a silent substitution: the
    ///   second event is discarded as a duplicate of the first. `invite`'s
    ///   response check also accepts the invitee's event on id equality alone.
    ///   A counter-based scheme satisfies this only if a counter value is never
    ///   reused for the life of the store.
    fn derive(
        &self,
        obj: &CanonicalJsonObject,
        version: &RoomVersion,
    ) -> Result<OwnedEventId, EventIdError>;
}

/// Failure modes for an [`EventIdScheme`].
#[derive(Debug, Error)]
pub enum EventIdError {
    /// The object violates ruma's redaction preconditions (missing `type`,
    /// non-object `content`/`hashes`/`signatures`) — only the reference-hash
    /// scheme can raise this.
    #[error("redaction precondition failed: {0}")]
    Redaction(CanonicalJsonFieldError),

    /// The scheme's own inputs are missing or malformed on this event.
    #[error("event id scheme: {0}")]
    Scheme(String),
}

/// The v12 scheme: `event_id = "$" + b64url(reference_hash(event))`.
///
/// Stamps nothing — the id is already a function of the bytes as they stand.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReferenceHashIds;

impl EventIdScheme for ReferenceHashIds {
    fn derive(
        &self,
        obj: &CanonicalJsonObject,
        version: &RoomVersion,
    ) -> Result<OwnedEventId, EventIdError> {
        let rh = reference_hash(obj, version).map_err(EventIdError::Redaction)?;
        Ok(event_id_from_hash(&rh))
    }
}

/// Derive a room_id from a create event's event_id.
///
/// Room v12 uses `RoomIdFormatVersion::V2`: the room_id is the create event's
/// event_id with the leading `$` swapped to `!`. The suffix is identical
/// (43 url-safe-b64 chars). Spec: <https://spec.matrix.org/v1.18/rooms/v12/#room-ids>.
pub fn room_id_from_create(create_event_id: &EventId) -> OwnedRoomId {
    let suffix = create_event_id
        .as_str()
        .strip_prefix('$')
        .expect("EventId by construction starts with '$'");
    OwnedRoomId::try_from(format!("!{suffix}"))
        .expect("'!' + valid event_id suffix is a valid room_id under format v2")
}

#[cfg(test)]
mod tests;
