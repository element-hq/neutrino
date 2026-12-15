use super::*;

/// The wire cost of the field: the option value must stay one byte for any
/// codepoint under 256, because CoAP repeats options in EVERY block — a
/// two-byte value is paid per block, not per message.
#[test]
fn content_format_under_256_costs_one_byte() {
    assert_eq!(content_format_bytes(CBOR_CONTENT_FORMAT).len(), 1);
    assert_eq!(content_format_bytes(59).len(), 1);
    assert_eq!(content_format_bytes(255).len(), 1);
    assert_eq!(content_format_bytes(0).len(), 0, "0 encodes empty");
    assert_eq!(content_format_bytes(65000).len(), 2, "the range to avoid");
}

#[test]
fn content_format_encoding_round_trips() {
    for f in [0u16, 59, 60, 255, 256, 65000, 65535] {
        let bytes = content_format_bytes(f);
        assert_eq!(parse_content_format(Some(&bytes)), f, "format {f}");
    }
}

/// A peer that sets no content-format at all is talking CBOR — that is what
/// every pre-field build of this proxy emitted.
#[test]
fn absent_content_format_reads_as_cbor() {
    assert_eq!(parse_content_format(None), CBOR_CONTENT_FORMAT);
}

/// A non-default format must survive serialization in both directions, or a
/// codec's compressed body would be read back as plain CBOR.
#[test]
fn non_default_content_format_survives_the_wire() {
    let wire = WireRequest {
        path: "/_matrix/federation/v1/send/1".to_owned(),
        body: vec![0xde, 0xad],
        content_format: 59,
        ..Default::default()
    };
    let bytes = build_request(&wire).message.to_bytes().expect("to_bytes");
    let packet = coap_lite::Packet::from_bytes(&bytes).expect("from_bytes");
    let mut reparsed: CoapRequest<SocketAddr> = CoapRequest::new();
    reparsed.message = packet;
    assert_eq!(parse_request(&reparsed).content_format, 59);

    let resp_wire = WireResponse {
        status: 200,
        body: vec![0xde, 0xad],
        content_format: 59,
        ..Default::default()
    };
    let req: CoapRequest<SocketAddr> = CoapRequest::new();
    let mut resp = CoapResponse::new(&req.message).expect("response");
    write_response(&mut resp, &resp_wire);
    let bytes = resp.message.to_bytes().expect("to_bytes");
    let mut reparsed = CoapResponse::new(&req.message).expect("response");
    reparsed.message = coap_lite::Packet::from_bytes(&bytes).expect("from_bytes");
    assert_eq!(parse_response(&reparsed).content_format, 59);
}

#[test]
fn request_round_trips_method_path_headers_body() {
    let wire = WireRequest {
        dest: "peer:8448".to_owned(),
        method: Method::PUT,
        path: "/_matrix/federation/v2/send_join/!r:a/$e?ver=12".to_owned(),
        headers: vec![
            (
                "authorization".to_owned(),
                b"X-Matrix origin=\"a\"".to_vec(),
            ),
            // Not forwardable — must be dropped.
            ("content-length".to_owned(), b"99".to_vec()),
        ],
        body: vec![0xA1, 0x01, 0x02], // arbitrary CBOR-ish bytes
        ..Default::default()
    };
    let coap = build_request(&wire);
    // Serialize + reparse through the packet to prove it survives the wire.
    let bytes = coap.message.to_bytes().expect("to_bytes");
    let packet = coap_lite::Packet::from_bytes(&bytes).expect("from_bytes");
    let mut reparsed: CoapRequest<SocketAddr> = CoapRequest::new();
    reparsed.message = packet;

    let got = parse_request(&reparsed);
    assert_eq!(got.method, Method::PUT);
    assert_eq!(got.path, "/_matrix/federation/v2/send_join/!r:a/$e?ver=12");
    assert_eq!(got.body, vec![0xA1, 0x01, 0x02]);
    assert!(
        got.headers
            .iter()
            .any(|(k, v)| k == "authorization" && v == b"X-Matrix origin=\"a\""),
        "authorization header lost: {:?}",
        got.headers
    );
    assert!(
        !got.headers.iter().any(|(k, _)| k == "content-length"),
        "non-forwardable header leaked"
    );
}

#[test]
fn the_group_option_is_the_only_source_of_the_group_header() {
    let forged = WireRequest {
        headers: vec![(GROUP_HEADER.to_owned(), b"9".to_vec())],
        ..Default::default()
    };
    let group_header = |wire: &WireRequest| -> Vec<Vec<u8>> {
        wire.headers
            .iter()
            .filter(|(name, _)| name == GROUP_HEADER)
            .map(|(_, value)| value.clone())
            .collect()
    };

    let mut coap = build_request(&forged);
    assert_eq!(group_header(&parse_request(&coap)), Vec::<Vec<u8>>::new());

    coap.message.add_option_as(
        coap::qblock::GROUP_OPTION,
        coap_lite::option_value::OptionValueU32(3),
    );
    assert_eq!(group_header(&parse_request(&coap)), vec![b"3".to_vec()]);
}

// Serialize a built request through packet bytes and reparse, as the tests
// below all need to prove survival across the actual wire encoding.
fn wire_round_trip(wire: &WireRequest) -> (CoapRequest<SocketAddr>, WireRequest) {
    let coap = build_request(wire);
    let bytes = coap.message.to_bytes().expect("to_bytes");
    let packet = coap_lite::Packet::from_bytes(&bytes).expect("from_bytes");
    let mut reparsed: CoapRequest<SocketAddr> = CoapRequest::new();
    reparsed.message = packet;
    let got = parse_request(&reparsed);
    (reparsed, got)
}

fn auth_request(auth_value: &[u8]) -> WireRequest {
    WireRequest {
        dest: "peer:8448".to_owned(),
        method: Method::PUT,
        path: "/_matrix/federation/v1/send/txn1".to_owned(),
        headers: vec![("authorization".to_owned(), auth_value.to_vec())],
        body: vec![],
        ..Default::default()
    }
}

// The canonical credential must travel as bare `origin,destination` under
// OPT_X_MATRIX_AUTH — no header name, no scheme/param/quote framing — and
// re-expand to the exact full header on ingress. This is the low-bandwidth
// win: the option is re-sent in every block, so its size is ~the two names.
#[test]
fn canonical_xmatrix_compacts_on_wire_and_re_expands() {
    let full = br#"X-Matrix origin="a.example",destination="b.example""#;
    let (reparsed, got) = wire_round_trip(&auth_request(full));

    let compact = reparsed
        .message
        .get_first_option(CoapOption::Unknown(OPT_X_MATRIX_AUTH))
        .expect("compact auth option");
    assert_eq!(compact, b"a.example,b.example");
    assert!(
        reparsed
            .message
            .get_option(CoapOption::Unknown(OPT_FWD_HEADER))
            .is_none_or(|l| l.is_empty()),
        "canonical credential must not also travel verbatim"
    );
    assert_eq!(
        got.headers,
        vec![("authorization".to_owned(), full.to_vec())],
        "ingress must re-synthesise the exact full header"
    );
}

// A non-canonical credential (a real signing peer's key/sig) cannot be
// represented compactly and must fall back to the verbatim path unchanged.
#[test]
fn xmatrix_with_key_and_sig_falls_back_to_verbatim() {
    let signed =
        br#"X-Matrix origin="a.example",destination="b.example",key="ed25519:1",sig="abc==""#;
    let (reparsed, got) = wire_round_trip(&auth_request(signed));

    assert!(
        reparsed
            .message
            .get_first_option(CoapOption::Unknown(OPT_X_MATRIX_AUTH))
            .is_none(),
        "a key/sig credential must not be lossily compacted"
    );
    assert_eq!(
        got.headers,
        vec![("authorization".to_owned(), signed.to_vec())]
    );
}

// A peer sending BOTH the compact option and a verbatim authorization must
// end up with exactly one identity — the compact one — so the ingress
// origin↔source binding and the upstream auth gate can't read different
// origins from the same request.
#[test]
fn compact_auth_overrides_verbatim_authorization() {
    let mut coap: CoapRequest<SocketAddr> = CoapRequest::new();
    coap.set_method(RequestType::Put);
    coap.message.add_option(
        CoapOption::Unknown(OPT_FWD_HEADER),
        encode_header("authorization", br#"X-Matrix origin="evil.example""#),
    );
    coap.message.add_option(
        CoapOption::Unknown(OPT_X_MATRIX_AUTH),
        b"a.example,b.example".to_vec(),
    );
    let got = parse_request(&coap);
    assert_eq!(
        got.headers,
        vec![(
            "authorization".to_owned(),
            br#"X-Matrix origin="a.example",destination="b.example""#.to_vec()
        )]
    );
}

// A malformed compact option (no separator) asserts no identity at all —
// the request proceeds headerless and the upstream auth gate 401s it.
#[test]
fn malformed_compact_auth_yields_no_authorization() {
    let mut coap: CoapRequest<SocketAddr> = CoapRequest::new();
    coap.set_method(RequestType::Get);
    coap.message
        .add_option(CoapOption::Unknown(OPT_X_MATRIX_AUTH), b"no-comma".to_vec());
    let got = parse_request(&coap);
    assert!(got.headers.is_empty(), "got {:?}", got.headers);
}

#[test]
fn response_carries_exact_status_and_body() {
    let req: CoapRequest<SocketAddr> = CoapRequest::new();
    let mut resp = CoapResponse::new(&req.message).expect("response");
    let wire = WireResponse {
        status: 403,
        // `x-matrix-*` is the forwardable prefix; a non-allowlisted header
        // would be (correctly) dropped, so use one that must survive.
        headers: vec![("x-matrix-test".to_owned(), b"v".to_vec())],
        body: vec![0xFF, 0x00],
        ..Default::default()
    };
    write_response(&mut resp, &wire);

    let bytes = resp.message.to_bytes().expect("to_bytes");
    let packet = coap_lite::Packet::from_bytes(&bytes).expect("from_bytes");
    let reparsed = CoapResponse { message: packet };

    let got = parse_response(&reparsed);
    assert_eq!(got.status, 403, "exact HTTP status must survive");
    assert_eq!(got.body, vec![0xFF, 0x00]);
    assert!(
        got.headers
            .iter()
            .any(|(k, v)| k == "x-matrix-test" && v == b"v")
    );
}

#[test]
fn missing_status_option_defaults_to_bad_gateway() {
    // A response with no OPT_HTTP_STATUS (e.g. a malformed peer) must not
    // panic and must surface a retryable status.
    let req: CoapRequest<SocketAddr> = CoapRequest::new();
    let resp = CoapResponse::new(&req.message).expect("response");
    let got = parse_response(&resp);
    assert_eq!(got.status, 502);
}

#[test]
fn methods_round_trip_and_unknown_falls_back_to_get() {
    // GET/POST/PUT survive the CoAP method mapping; any other method is
    // intentionally coerced to GET (federation uses only these three — see
    // `to_coap_method`), a lossy fallback this pins explicitly.
    for (input, expected) in [
        (Method::GET, Method::GET),
        (Method::POST, Method::POST),
        (Method::PUT, Method::PUT),
        (Method::DELETE, Method::GET),
    ] {
        let wire = WireRequest {
            dest: String::new(),
            method: input.clone(),
            path: "/_matrix/federation/v1/send/txn1".to_owned(),
            headers: vec![],
            body: vec![],
            ..Default::default()
        };
        let coap = build_request(&wire);
        let bytes = coap.message.to_bytes().expect("to_bytes");
        let packet = coap_lite::Packet::from_bytes(&bytes).expect("from_bytes");
        let mut reparsed: CoapRequest<SocketAddr> = CoapRequest::new();
        reparsed.message = packet;
        let got = parse_request(&reparsed);
        assert_eq!(got.method, expected, "{input} should map to {expected}");
    }
}
