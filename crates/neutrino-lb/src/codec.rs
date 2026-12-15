//! Integer-key CBOR body transcoding between JSON and CBOR (port of Dendrite
//! `internal/lb`). Well-known Matrix object keys map to small integers and
//! event-id strings pack into raw 32 bytes; everything else passes through.
//! Empty input maps to empty output so a bodyless GET stays bodyless.

mod keys;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ciborium::value::Value as CborValue;

use keys::{int_to_key, key_to_int};

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("invalid JSON body: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid CBOR body: {0}")]
    CborDecode(String),
    #[error("CBOR encode failed: {0}")]
    CborEncode(String),
}

/// JSON bytes → integer-key CBOR bytes. Empty stays empty.
pub fn json_to_cbor(json: &[u8]) -> Result<Vec<u8>, CodecError> {
    if json.is_empty() {
        return Ok(Vec::new());
    }
    let value: serde_json::Value = serde_json::from_slice(json)?;
    let cbor_value = json_to_cbor_value(value)?;
    let mut out = Vec::new();
    ciborium::into_writer(&cbor_value, &mut out)
        .map_err(|e| CodecError::CborEncode(e.to_string()))?;
    Ok(out)
}

/// Integer-key CBOR bytes → JSON bytes. Empty stays empty.
pub fn cbor_to_json(cbor: &[u8]) -> Result<Vec<u8>, CodecError> {
    if cbor.is_empty() {
        return Ok(Vec::new());
    }
    let cbor_value: CborValue =
        ciborium::from_reader(cbor).map_err(|e| CodecError::CborDecode(e.to_string()))?;
    let json_value = cbor_value_to_json(cbor_value)?;
    Ok(serde_json::to_vec(&json_value)?)
}

/// Recursively convert a JSON value tree into its CBOR form, remapping known
/// object keys to integers and packing event-id strings to raw bytes.
fn json_to_cbor_value(value: serde_json::Value) -> Result<CborValue, CodecError> {
    use serde_json::Value as J;
    Ok(match value {
        J::Null => CborValue::Null,
        J::Bool(b) => CborValue::Bool(b),
        J::Number(n) => {
            if let Some(u) = n.as_u64() {
                CborValue::Integer(u.into())
            } else if let Some(i) = n.as_i64() {
                CborValue::Integer(i.into())
            } else if let Some(f) = n.as_f64() {
                CborValue::Float(f)
            } else {
                return Err(CodecError::CborEncode(format!(
                    "unrepresentable number: {n}"
                )));
            }
        }
        J::String(s) => string_to_cbor(s),
        J::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for element in arr {
                out.push(json_to_cbor_value(element)?);
            }
            CborValue::Array(out)
        }
        J::Object(map) => {
            let mut out = Vec::with_capacity(map.len());
            for (k, v) in map {
                let key = match key_to_int(&k) {
                    Some(code) => CborValue::Integer(code.into()),
                    // Not a well-known key: pack it like any string value, so an
                    // event-id-shaped key (e.g. partial_auth_chain_ids) rides as
                    // 32 raw bytes; everything else stays text.
                    None => string_to_cbor(k),
                };
                out.push((key, json_to_cbor_value(v)?));
            }
            CborValue::Map(out)
        }
    })
}

/// Pack an event-id string into 32 raw bytes; anything else stays text. A
/// `$`-prefixed string that fails to base64-decode to exactly 32 bytes falls
/// back to text (mirrors Dendrite — never lose data on a false-positive match).
fn string_to_cbor(s: String) -> CborValue {
    if is_event_id(&s)
        && let Ok(bytes) = URL_SAFE_NO_PAD.decode(&s[1..])
        && bytes.len() == 32
    {
        return CborValue::Bytes(bytes);
    }
    CborValue::Text(s)
}

/// Reverse of the event-id byte packing: a 32-byte CBOR byte string becomes
/// `$`+base64url; any other length is corruption (error, never panic).
fn bytes_to_event_id(b: &[u8]) -> Result<String, CodecError> {
    if b.len() != 32 {
        return Err(CodecError::CborDecode(format!(
            "expected 32-byte event-id bytes, got {}",
            b.len()
        )));
    }
    Ok(format!("${}", URL_SAFE_NO_PAD.encode(b)))
}

/// Recursively convert a CBOR value tree into JSON, restoring integer keys to
/// their strings and unpacking 32-byte byte strings to event ids.
fn cbor_value_to_json(value: CborValue) -> Result<serde_json::Value, CodecError> {
    use serde_json::Value as J;
    Ok(match value {
        CborValue::Null => J::Null,
        CborValue::Bool(b) => J::Bool(b),
        CborValue::Integer(i) => {
            let n = i128::from(i);
            if let Ok(v) = i64::try_from(n) {
                J::Number(v.into())
            } else if let Ok(v) = u64::try_from(n) {
                J::Number(v.into())
            } else {
                return Err(CodecError::CborDecode(format!(
                    "integer out of JSON range: {n}"
                )));
            }
        }
        CborValue::Float(f) => match serde_json::Number::from_f64(f) {
            Some(num) => J::Number(num),
            None => return Err(CodecError::CborDecode(format!("non-finite float: {f}"))),
        },
        CborValue::Bytes(b) => J::String(bytes_to_event_id(&b)?),
        CborValue::Text(s) => J::String(s),
        CborValue::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for element in arr {
                out.push(cbor_value_to_json(element)?);
            }
            J::Array(out)
        }
        CborValue::Map(entries) => {
            let mut map = serde_json::Map::with_capacity(entries.len());
            for (k, v) in entries {
                map.insert(cbor_key_to_string(k)?, cbor_value_to_json(v)?);
            }
            J::Object(map)
        }
        other => {
            return Err(CodecError::CborDecode(format!(
                "unsupported CBOR value: {other:?}"
            )));
        }
    })
}

/// Resolve a CBOR map key to its JSON string. Integer keys map back through the
/// table; an unknown integer becomes its decimal string (Dendrite parity).
fn cbor_key_to_string(key: CborValue) -> Result<String, CodecError> {
    match key {
        CborValue::Integer(i) => {
            let code = i128::from(i);
            match i64::try_from(code).ok().and_then(int_to_key) {
                Some(s) => Ok(s.to_owned()),
                None => Ok(code.to_string()),
            }
        }
        CborValue::Text(s) => Ok(s),
        // Event-id-shaped keys (e.g. partial_auth_chain_ids) ride as 32 raw
        // bytes, symmetric with event-id values.
        CborValue::Bytes(b) => bytes_to_event_id(&b),
        // Our encoder only ever emits Integer, Text, or Bytes keys. Anything
        // else is corruption: error rather than silently drop it (Dendrite drops
        // such keys; we prefer surfacing the fault over losing data).
        other => Err(CodecError::CborDecode(format!(
            "unsupported CBOR map key: {other:?}"
        ))),
    }
}

/// True if `s` is a v3+ Matrix event ID: `$` followed by exactly 43 url-safe
/// base64 characters (the unpadded base64url of a 32-byte reference hash).
/// Equivalent to Dendrite's `^\$[A-Za-z0-9_-]{43}$`, no regex needed.
fn is_event_id(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 44
        && b[0] == b'$'
        && b[1..]
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || *c == b'-' || *c == b'_')
}

#[cfg(test)]
mod tests;
