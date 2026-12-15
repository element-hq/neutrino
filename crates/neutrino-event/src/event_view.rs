//! Conversions from the canonical [`Event`] struct to ruma's client-facing
//! `Raw<…>` shapes.
//!
//! `Event.raw` is the canonical v12 / MSC4242 wire bytes — by design those
//! bytes don't carry `event_id` (it's the computed reference hash, never on
//! the wire) and for `m.room.create` they don't carry `room_id` either
//! (derived from the event_id via sigil swap). Those two server-computed
//! fields live on the `Event` struct as sidecar fields; this module is the
//! single place that merges them back into the JSON before delivery to a
//! CSAPI client.
//!
//! Federation paths must continue to ship `Event.raw` verbatim — federation
//! peers verify the reference hash against those exact bytes.

use ruma::UserId;
use ruma::events::{
    AnyStrippedStateEvent, AnySyncStateEvent, AnySyncTimelineEvent, AnyTimelineEvent,
};
use ruma::serde::Raw;
use serde_json::value::{RawValue, to_raw_value};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::Event;

/// Failure mode for the `TryFrom<&Event>` impls into state-shaped client
/// views: an `Event` whose `state_key` is `None` cannot be represented as a
/// state event. The infallible `From<&Event>` impls (timeline targets) can't
/// fail; [`strip_state_event`] is intrinsically infallible (it just removes
/// non-canonical fields from a JSON value) — see its doc for why.
#[derive(Debug, Error)]
pub enum StateEventConversionError {
    #[error("event of type {event_type} has no state_key — cannot represent as a state event")]
    NotAStateEvent { event_type: String },
}

/// Policy for `room_id` placement when enriching a wire event for the CSAPI.
///
/// `OnlyOnCreate` matches Synapse's `/sync` shape: `room_id` is redundant on
/// non-create events because the response is already keyed by room id under
/// `rooms.join.<id>.…`. `Always` is for the full-event endpoints where the
/// event is delivered standalone (`/_matrix/client/v3/rooms/{}/event/{id}`).
#[derive(Copy, Clone)]
enum IncludeRoomId {
    OnlyOnCreate,
    Always,
}

/// Parse `Event.raw` once, merge `event_id` (always) and `room_id` (per the
/// `IncludeRoomId` policy). Strips a stray `room_id` on non-create events
/// when policy is `OnlyOnCreate`.
///
/// The two `.expect`s are justified by `Event` invariants: `parse_event`
/// already validated that `raw` is a JSON object, and re-serialising a
/// `serde_json::Map` back through `to_raw_value` is type-system-guaranteed
/// infallible.
fn enrich_for_client(ev: &Event, policy: IncludeRoomId) -> Box<RawValue> {
    to_raw_value(&Value::Object(enriched_map(ev, policy)))
        .expect("JSON object → RawValue is infallible")
}

fn enriched_map(ev: &Event, policy: IncludeRoomId) -> Map<String, Value> {
    let mut obj: Map<String, Value> = serde_json::from_str(ev.raw.get())
        .expect("Event.raw is a JSON object by parse_event invariant");
    obj.insert("event_id".into(), Value::String(ev.event_id.to_string()));
    let is_create = ev.event_type == "m.room.create";
    match (policy, is_create) {
        (IncludeRoomId::Always, _) | (IncludeRoomId::OnlyOnCreate, true) => {
            obj.insert("room_id".into(), Value::String(ev.room_id.to_string()));
        }
        (IncludeRoomId::OnlyOnCreate, false) => {
            obj.remove("room_id");
        }
    }
    obj
}

const UNSIGNED_FIELD: &str = "unsigned";
const TRANSACTION_ID_FIELD: &str = "transaction_id";

/// An event as delivered to `viewer`'s timeline. The event's sender alone
/// sees its `unsigned.transaction_id`, taken from `Event.transaction_id`
/// whatever the wire `unsigned` carries.
pub struct ViewedEvent<'a> {
    pub event: &'a Event,
    pub viewer: &'a UserId,
}

impl ViewedEvent<'_> {
    fn enrich(&self, policy: IncludeRoomId) -> Box<RawValue> {
        let mut obj = enriched_map(self.event, policy);
        if let Some(Value::Object(unsigned)) = obj.get_mut(UNSIGNED_FIELD) {
            unsigned.remove(TRANSACTION_ID_FIELD);
        }
        if let Some(txn_id) = &self.event.transaction_id
            && self.event.sender == self.viewer
            && let Value::Object(unsigned) = obj
                .entry(UNSIGNED_FIELD)
                .or_insert_with(|| Value::Object(Map::new()))
        {
            unsigned.insert(TRANSACTION_ID_FIELD.into(), Value::String(txn_id.clone()));
        }
        to_raw_value(&Value::Object(obj)).expect("JSON object → RawValue is infallible")
    }
}

impl From<ViewedEvent<'_>> for Raw<AnySyncTimelineEvent> {
    fn from(viewed: ViewedEvent<'_>) -> Self {
        Raw::from_json(viewed.enrich(IncludeRoomId::OnlyOnCreate))
    }
}

impl From<ViewedEvent<'_>> for Raw<AnyTimelineEvent> {
    fn from(viewed: ViewedEvent<'_>) -> Self {
        Raw::from_json(viewed.enrich(IncludeRoomId::Always))
    }
}

/// `/sync` `timeline.events` (v3) and v5 timeline. Both message and state
/// events are accepted (the umbrella type covers both); the conversion is
/// infallible by construction.
impl From<&Event> for Raw<AnySyncTimelineEvent> {
    fn from(ev: &Event) -> Self {
        Raw::from_json(enrich_for_client(ev, IncludeRoomId::OnlyOnCreate))
    }
}

/// Full event view for `/_matrix/client/v3/rooms/{}/event/{eventId}` and
/// similar endpoints that deliver an event standalone. Always carries
/// `event_id` *and* `room_id`.
impl From<&Event> for Raw<AnyTimelineEvent> {
    fn from(ev: &Event) -> Self {
        Raw::from_json(enrich_for_client(ev, IncludeRoomId::Always))
    }
}

/// `/sync` `state.events` (v3) and v5 `required_state`. Fails when the event
/// has no `state_key` — only state events are representable as state events.
impl TryFrom<&Event> for Raw<AnySyncStateEvent> {
    type Error = StateEventConversionError;
    fn try_from(ev: &Event) -> Result<Self, Self::Error> {
        if ev.state_key.is_none() {
            return Err(StateEventConversionError::NotAStateEvent {
                event_type: ev.event_type.clone(),
            });
        }
        Ok(Raw::from_json(enrich_for_client(
            ev,
            IncludeRoomId::OnlyOnCreate,
        )))
    }
}

/// `invite_state` / `knock_state` (MSC1772 stripped form). Keeps only the
/// four canonical fields: `type`, `state_key`, `sender`, `content`.
impl TryFrom<&Event> for Raw<AnyStrippedStateEvent> {
    type Error = StateEventConversionError;
    fn try_from(ev: &Event) -> Result<Self, Self::Error> {
        let state_key =
            ev.state_key
                .as_deref()
                .ok_or_else(|| StateEventConversionError::NotAStateEvent {
                    event_type: ev.event_type.clone(),
                })?;
        let content: Value = serde_json::from_str(ev.content.get())
            .expect("Event.content is canonical JSON by parse_event invariant");
        let stripped = Value::Object(Map::from_iter([
            ("type".to_string(), Value::String(ev.event_type.clone())),
            (
                "state_key".to_string(),
                Value::String(state_key.to_string()),
            ),
            ("sender".to_string(), Value::String(ev.sender.to_string())),
            ("content".to_string(), content),
        ]));
        Ok(Raw::from_json(
            to_raw_value(&stripped).expect("fixed-shape JSON → RawValue is infallible"),
        ))
    }
}

/// Strip a `Raw<AnySyncStateEvent>` down to MSC1772 stripped form (`type`,
/// `state_key`, `sender`, `content`). Free function because the orphan
/// rule forbids `impl TryFrom<Raw<_>> for Raw<_>` — both types are foreign.
///
/// Infallible: keeps whichever of the four canonical fields are present at
/// the root. Non-object / missing-field inputs yield `{}`. `Raw<T>` doesn't
/// validate bytes against `T` at construction, so structural validation is
/// the caller's job, via `.deserialize::<AnyStrippedStateEvent>()`.
pub fn strip_state_event(raw: &Raw<AnySyncStateEvent>) -> Raw<AnyStrippedStateEvent> {
    let parsed: Value = serde_json::from_str(raw.json().get())
        .expect("Raw<…> bytes are valid JSON by RawValue invariant");
    let mut stripped = Map::new();
    for field in ["type", "state_key", "sender", "content"] {
        if let Some(v) = parsed.get(field) {
            stripped.insert(field.to_string(), v.clone());
        }
    }
    Raw::from_json(
        to_raw_value(&Value::Object(stripped)).expect("fixed-shape JSON → RawValue is infallible"),
    )
}

#[cfg(test)]
mod tests;
