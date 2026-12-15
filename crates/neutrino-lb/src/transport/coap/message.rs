//! Mapping between `WireRequest`/`WireResponse` and `coap-lite` messages. The
//! body is carried verbatim (opaque CBOR). Forwardable headers travel as
//! `OPT_FWD_HEADER` options; the exact HTTP status as `OPT_HTTP_STATUS`; the
//! canonical X-Matrix credential is compacted to `origin,destination` under
//! `OPT_X_MATRIX_AUTH` and re-expanded to a full `authorization` header on
//! ingress.

use std::collections::LinkedList;
use std::net::SocketAddr;

use axum::http::Method;
use coap_lite::{CoapOption, CoapRequest, CoapResponse, RequestType};

use crate::headers::{GROUP_HEADER, is_forwardable};
use crate::transport::{WireRequest, WireResponse};

use super::{CBOR_CONTENT_FORMAT, OPT_FWD_HEADER, OPT_HTTP_STATUS, OPT_X_MATRIX_AUTH};

/// HTTP method -> CoAP request type. Federation only uses GET/POST/PUT.
fn to_coap_method(method: &Method) -> RequestType {
    match *method {
        Method::POST => RequestType::Post,
        Method::PUT => RequestType::Put,
        _ => RequestType::Get,
    }
}

/// CoAP request type -> HTTP method.
fn to_http_method(rt: &RequestType) -> Method {
    match rt {
        RequestType::Post => Method::POST,
        RequestType::Put => Method::PUT,
        _ => Method::GET,
    }
}

/// CoAP content-format option value, minimally encoded (RFC 7252 §3.2): the
/// shortest big-endian form, so anything under 256 — including the CBOR default
/// — costs a single byte in every block.
fn content_format_bytes(format: u16) -> Vec<u8> {
    match format {
        0 => Vec::new(),
        f if f < 256 => vec![f as u8],
        f => f.to_be_bytes().to_vec(),
    }
}

/// Read back [`content_format_bytes`]. An absent or over-long option means the
/// peer said nothing usable, which is the CBOR default.
fn parse_content_format(raw: Option<&Vec<u8>>) -> u16 {
    match raw.map(Vec::as_slice) {
        Some([]) => 0,
        Some(&[b]) => u16::from(b),
        Some(&[hi, lo]) => u16::from_be_bytes([hi, lo]),
        _ => CBOR_CONTENT_FORMAT,
    }
}

/// Egress: build a CoAP request from a `WireRequest`. The destination endpoint is
/// set by the client at send time; here we set method, path/query, options, body.
pub(crate) fn build_request(req: &WireRequest) -> CoapRequest<SocketAddr> {
    let mut out: CoapRequest<SocketAddr> = CoapRequest::new();
    out.set_method(to_coap_method(&req.method));

    let (path_segs, queries) = super::paths::encode(&req.path);
    for seg in path_segs {
        out.message
            .add_option(CoapOption::UriPath, seg.into_bytes());
    }
    for q in queries {
        out.message.add_option(CoapOption::UriQuery, q.into_bytes());
    }
    out.message.add_option(
        CoapOption::ContentFormat,
        content_format_bytes(req.content_format),
    );
    for (name, value) in &req.headers {
        if !is_forwardable(name) {
            continue;
        }
        // The X-Matrix credential is the heavy always-present header, so its
        // canonical form travels as bare `origin,destination` under a dedicated
        // option instead of the full `name` + scheme/param/quote framing.
        if name.eq_ignore_ascii_case("authorization")
            && let Some(compact) = compact_xmatrix(value)
        {
            out.message
                .add_option(CoapOption::Unknown(OPT_X_MATRIX_AUTH), compact);
            continue;
        }
        out.message.add_option(
            CoapOption::Unknown(OPT_FWD_HEADER),
            encode_header(name, value),
        );
    }
    out.message.payload = req.body.clone();
    out
}

/// Ingress: parse an inbound CoAP request into a `WireRequest`. `dest` is left
/// empty (unused on the ingress side, matching `transport::http`).
pub(crate) fn parse_request(req: &CoapRequest<SocketAddr>) -> WireRequest {
    let path_segs = option_values(req.message.get_option(CoapOption::UriPath));
    let queries = option_values(req.message.get_option(CoapOption::UriQuery));
    let path = super::paths::decode(&path_segs, &queries);
    let mut headers = decode_headers(req.message.get_option(CoapOption::Unknown(OPT_FWD_HEADER)));
    if let Some(auth) = req
        .message
        .get_first_option(CoapOption::Unknown(OPT_X_MATRIX_AUTH))
        .and_then(|raw| expand_xmatrix(raw))
    {
        // The compact credential is authoritative: drop any verbatim
        // `authorization` a peer also sent, so a second identity can't ride
        // past whichever gate reads the other copy (the ingress origin↔source
        // binding reads the first match — see `Hub::origin_binding_violation`).
        headers.retain(|(name, _)| !name.eq_ignore_ascii_case("authorization"));
        headers.push(auth);
    }
    // The Group option is the header's only source: a peer can't forward one.
    headers.retain(|(name, _)| !name.eq_ignore_ascii_case(GROUP_HEADER));
    if let Some(size) = coap::qblock::group_size(&req.message) {
        headers.push((GROUP_HEADER.to_owned(), size.to_string().into_bytes()));
    }
    WireRequest {
        dest: String::new(),
        method: to_http_method(req.get_method()),
        path,
        headers,
        body: req.message.payload.clone(),
        content_format: parse_content_format(
            req.message.get_first_option(CoapOption::ContentFormat),
        ),
        group_size: None,
    }
}

/// Ingress: write a `WireResponse` into a CoAP response message.
pub(crate) fn write_response(resp: &mut CoapResponse, wire: &WireResponse) {
    resp.message.add_option(
        CoapOption::Unknown(OPT_HTTP_STATUS),
        wire.status.to_be_bytes().to_vec(),
    );
    resp.message.add_option(
        CoapOption::ContentFormat,
        content_format_bytes(wire.content_format),
    );
    for (name, value) in &wire.headers {
        if is_forwardable(name) {
            resp.message.add_option(
                CoapOption::Unknown(OPT_FWD_HEADER),
                encode_header(name, value),
            );
        }
    }
    resp.message.payload = wire.body.clone();
}

/// Egress: parse a CoAP response into a `WireResponse`. A missing/short status
/// option defaults to a retryable 502 rather than panicking.
pub(crate) fn parse_response(resp: &CoapResponse) -> WireResponse {
    let status = resp
        .message
        .get_first_option(CoapOption::Unknown(OPT_HTTP_STATUS))
        .filter(|b| b.len() == 2)
        .map(|b| u16::from_be_bytes([b[0], b[1]]))
        .unwrap_or(502);
    let headers = decode_headers(resp.message.get_option(CoapOption::Unknown(OPT_FWD_HEADER)));
    WireResponse {
        status,
        headers,
        body: resp.message.payload.clone(),
        content_format: parse_content_format(
            resp.message.get_first_option(CoapOption::ContentFormat),
        ),
    }
}

/// Compact the canonical X-Matrix credential this project's federation client
/// sends — `X-Matrix origin="…",destination="…"` with no other auth-params (no
/// `key`/`sig`; trusted network, see neutrino-http's `federation::auth`) — to
/// bare `origin,destination` bytes. Server names contain no `,`/`"`, so the
/// join is unambiguous; `None` for any other shape (a signing peer's
/// `key`/`sig`, another scheme), which then travels verbatim as
/// `OPT_FWD_HEADER`.
fn compact_xmatrix(value: &[u8]) -> Option<Vec<u8>> {
    let params = std::str::from_utf8(value).ok()?.strip_prefix("X-Matrix ")?;
    let (origin, destination) = params.split_once(',')?;
    let origin = origin.strip_prefix("origin=\"")?.strip_suffix('"')?;
    let destination = destination
        .strip_prefix("destination=\"")?
        .strip_suffix('"')?;
    // A `,`/`"` inside a "value" means extra auth-params or a non-server-name
    // value — not the canonical form, and not representable compactly.
    if origin.contains([',', '"']) || destination.contains([',', '"']) {
        return None;
    }
    Some(format!("{origin},{destination}").into_bytes())
}

/// Re-synthesise the full `authorization` header from a compact
/// `origin,destination` option value. `None` (the request then asserts no
/// server identity) if the value is malformed, mirroring `decode_headers`
/// dropping separator-less entries.
fn expand_xmatrix(raw: &[u8]) -> Option<(String, Vec<u8>)> {
    let (origin, destination) = std::str::from_utf8(raw).ok()?.split_once(',')?;
    let value = format!("X-Matrix origin=\"{origin}\",destination=\"{destination}\"");
    Some(("authorization".to_owned(), value.into_bytes()))
}

/// `name` + 0x00 + `value`.
fn encode_header(name: &str, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(name.len() + 1 + value.len());
    out.extend_from_slice(name.as_bytes());
    out.push(0x00);
    out.extend_from_slice(value);
    out
}

/// Split each option value on its FIRST 0x00 into `(name, value)`. Entries with
/// no separator are dropped.
fn decode_headers(opt: Option<&LinkedList<Vec<u8>>>) -> Vec<(String, Vec<u8>)> {
    let mut headers = Vec::new();
    if let Some(values) = opt {
        for raw in values {
            if let Some(sep) = raw.iter().position(|b| *b == 0x00) {
                let name = String::from_utf8_lossy(&raw[..sep]).into_owned();
                headers.push((name, raw[sep + 1..].to_vec()));
            }
        }
    }
    headers
}

/// Flatten a multi-valued option into an ordered `Vec<Vec<u8>>`.
fn option_values(opt: Option<&LinkedList<Vec<u8>>>) -> Vec<Vec<u8>> {
    opt.map(|l| l.iter().cloned().collect()).unwrap_or_default()
}

#[cfg(test)]
mod tests;
