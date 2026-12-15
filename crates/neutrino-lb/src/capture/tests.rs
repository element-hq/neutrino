use super::*;
use std::sync::atomic::{AtomicU32, Ordering};

/// A unique temp path per test, no rng/clock (both are unavailable/forbidden).
fn temp_pcap() -> std::path::PathBuf {
    static SEQ: AtomicU32 = AtomicU32::new(0);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("neutrino-pcap-{}-{n}.pcap", std::process::id()))
}

/// Split a pcap file into its captured IPv4/TCP frames (skips the 24-byte
/// global header; walks 16-byte record headers).
fn frames_of(path: &std::path::Path) -> Vec<Vec<u8>> {
    let bytes = std::fs::read(path).unwrap();
    assert_eq!(
        u32::from_le_bytes(bytes[0..4].try_into().unwrap()),
        PCAP_MAGIC
    );
    assert_eq!(
        u32::from_le_bytes(bytes[20..24].try_into().unwrap()),
        LINKTYPE_RAW
    );
    let mut frames = Vec::new();
    let mut off = 24;
    while off + 16 <= bytes.len() {
        let incl = u32::from_le_bytes(bytes[off + 8..off + 12].try_into().unwrap()) as usize;
        off += 16;
        frames.push(bytes[off..off + incl].to_vec());
        off += incl;
    }
    frames
}

fn payload(frame: &[u8]) -> &[u8] {
    &frame[IP_TCP_OVERHEAD..]
}

fn ports(frame: &[u8]) -> (u16, u16) {
    (
        u16::from_be_bytes([frame[20], frame[21]]),
        u16::from_be_bytes([frame[22], frame[23]]),
    )
}

fn ips(frame: &[u8]) -> (&[u8], &[u8]) {
    (&frame[12..16], &frame[16..20])
}

fn flags(frame: &[u8]) -> u8 {
    frame[33]
}

fn seq(frame: &[u8]) -> u32 {
    u32::from_be_bytes(frame[24..28].try_into().unwrap())
}

/// The concatenated payload of every data-carrying frame, i.e. the
/// reassembled TCP stream in the direction the first data frame travels.
fn reassemble(frames: &[Vec<u8>]) -> Vec<u8> {
    frames
        .iter()
        .filter(|f| !payload(f).is_empty())
        .flat_map(|f| payload(f).to_vec())
        .collect()
}

fn auth_header() -> Vec<(String, Vec<u8>)> {
    vec![(
        "authorization".to_owned(),
        b"X-Matrix origin=\"a.example\",destination=\"b.example\"".to_vec(),
    )]
}

/// The whole point of moving the tap: the capture must hold the caller's
/// literal JSON bytes. A re-transcode through CBOR would reorder keys and
/// remap short names, hiding exactly the codec bugs this file is for.
#[test]
fn body_is_the_caller_s_literal_json() {
    // Key order here is deliberately not what a CBOR round-trip produces.
    let body = br#"{"z_last":1,"a_first":{"nested":[1,2,3]},"origin_server_ts":0}"#;
    let control = CaptureControl::new();
    let path = temp_pcap();

    control.start(path.to_str().unwrap()).unwrap();
    let ex = control
        .record_request(
            Leg::Egress,
            "peer.example",
            "PUT",
            "/_matrix/federation/v1/send/1",
            &auth_header(),
            body,
        )
        .unwrap();
    control.record_response(ex, 200, &[], br#"{"pdus":{}}"#);
    control.stop();

    let frames = frames_of(&path);
    let stream = reassemble(&frames);
    let text = String::from_utf8(stream).unwrap();
    assert!(
        text.contains(std::str::from_utf8(body).unwrap()),
        "the literal request JSON must appear byte-for-byte: {text}"
    );
    assert!(text.contains(r#"{"pdus":{}}"#), "response JSON must appear");
    std::fs::remove_file(&path).ok();
}

/// The synthesized HTTP must be well-formed enough for a dissector: request
/// line, Host, the forwarded credential, accurate Content-Length, and the
/// blank line before the body.
#[test]
fn request_is_well_formed_http() {
    let body = br#"{"a":1}"#;
    let head = request_head(
        "PUT",
        "/_matrix/federation/v1/send/1",
        "peer.example",
        &auth_header(),
        body.len(),
    );
    let text = String::from_utf8(head).unwrap();
    assert!(text.starts_with("PUT /_matrix/federation/v1/send/1 HTTP/1.1\r\n"));
    assert!(text.contains("Host: peer.example\r\n"));
    assert!(text.contains("authorization: X-Matrix origin=\"a.example\""));
    assert!(text.contains("Content-Type: application/json\r\n"));
    assert!(text.contains("Content-Length: 7\r\n"));
    assert!(text.ends_with("\r\n\r\n"), "headers end with a blank line");
}

/// An empty body must not claim a JSON content type, but must still carry an
/// accurate (zero) length — otherwise Wireshark waits for a body forever.
#[test]
fn empty_body_has_zero_length_and_no_content_type() {
    let head = response_head(404, &[], 0);
    let text = String::from_utf8(head).unwrap();
    assert!(text.starts_with("HTTP/1.1 404 Not Found\r\n"));
    assert!(!text.contains("Content-Type"));
    assert!(text.contains("Content-Length: 0\r\n"));
}

/// Non-forwardable headers are dropped (they would lie after re-serialization),
/// and a value carrying CR/LF must never be able to inject a header line.
#[test]
fn header_filter_matches_the_real_hop_and_rejects_injection() {
    let headers = vec![
        (
            "authorization".to_owned(),
            b"X-Matrix origin=\"a\"".to_vec(),
        ),
        ("content-length".to_owned(), b"99999".to_vec()),
        ("user-agent".to_owned(), b"curl".to_vec()),
        ("x-matrix-evil".to_owned(), b"a\r\nInjected: yes".to_vec()),
    ];
    let head = request_head("GET", "/x", "p", &headers, 4);
    let text = String::from_utf8(head).unwrap();
    assert!(text.contains("authorization: X-Matrix origin=\"a\""));
    assert!(!text.contains("user-agent"), "allowlist drops user-agent");
    assert!(!text.contains("Injected"), "CR/LF value must be dropped");
    assert_eq!(
        text.matches("Content-Length").count(),
        1,
        "only the synthesized Content-Length may appear"
    );
}

/// The previous CoAP-over-UDP capture silently skipped anything over 64 KiB,
/// so large send_join responses were missing from the captures taken to
/// investigate them. TCP segments instead of dropping.
#[test]
fn large_body_is_segmented_not_dropped() {
    let big = vec![b'x'; 200_000];
    let body = [br#"{"big":""#.to_vec(), big, br#""}"#.to_vec()].concat();
    let control = CaptureControl::new();
    let path = temp_pcap();

    control.start(path.to_str().unwrap()).unwrap();
    let ex = control
        .record_request(Leg::Egress, "peer.example", "PUT", "/send", &[], &body)
        .unwrap();
    control.record_response(ex, 200, &[], b"{}");
    control.stop();

    let frames = frames_of(&path);
    // Request direction only: client -> server carries the big body.
    let from_client: Vec<Vec<u8>> = frames
        .iter()
        .filter(|f| ips(f).0 == [10, 0, 0, 1])
        .cloned()
        .collect();
    let stream = reassemble(&from_client);
    assert!(
        stream.ends_with(&body),
        "the whole body must survive segmentation"
    );
    assert!(
        frames.len() > 100,
        "a 200 KB body must span many segments, got {}",
        frames.len()
    );
    // Sequence numbers must advance by exactly the payload carried.
    let data: Vec<&Vec<u8>> = from_client
        .iter()
        .filter(|f| !payload(f).is_empty())
        .collect();
    for pair in data.windows(2) {
        assert_eq!(
            seq(pair[1]),
            seq(pair[0]) + payload(pair[0]).len() as u32,
            "seq must advance by the bytes sent"
        );
    }
    std::fs::remove_file(&path).ok();
}

/// Direction identifies the leg: egress runs us -> peer, ingress peer -> us,
/// with port 80 always on the server side. This is what lets both legs share
/// a port without ambiguity.
#[test]
fn leg_decides_direction() {
    let control = CaptureControl::new();
    let path = temp_pcap();

    control.start(path.to_str().unwrap()).unwrap();
    let out = control
        .record_request(Leg::Egress, "peer.example", "GET", "/a", &[], b"")
        .unwrap();
    control.record_response(out, 200, &[], b"{}");
    let inb = control
        .record_request(Leg::Ingress, "peer.example", "GET", "/b", &[], b"")
        .unwrap();
    control.record_response(inb, 200, &[], b"{}");
    control.stop();

    let frames = frames_of(&path);
    let syns: Vec<&Vec<u8>> = frames.iter().filter(|f| flags(f) == SYN).collect();
    assert_eq!(syns.len(), 2, "one SYN per exchange");
    // Egress: we are the client, so us -> peer with 80 as the destination.
    assert_eq!(ips(syns[0]), (&[10, 0, 0, 1][..], &[10, 0, 0, 2][..]));
    assert_eq!(ports(syns[0]).1, SERVER_PORT);
    // Ingress: the peer is the client, so peer -> us.
    assert_eq!(ips(syns[1]), (&[10, 0, 0, 2][..], &[10, 0, 0, 1][..]));
    assert_eq!(ports(syns[1]).1, SERVER_PORT);
    std::fs::remove_file(&path).ok();
}

/// Each exchange is its own TCP stream, so concurrent exchanges to one peer
/// never contaminate each other's reassembly — and the same peer keeps one
/// address across both legs.
#[test]
fn each_exchange_is_its_own_stream() {
    let control = CaptureControl::new();
    let path = temp_pcap();

    control.start(path.to_str().unwrap()).unwrap();
    let a = control
        .record_request(Leg::Egress, "peer.example", "GET", "/a", &[], b"")
        .unwrap();
    let b = control
        .record_request(Leg::Egress, "peer.example", "GET", "/b", &[], b"")
        .unwrap();
    // Interleaved completion: b answers before a.
    control.record_response(b, 200, &[], b"{}");
    control.record_response(a, 200, &[], b"{}");
    control.stop();

    let frames = frames_of(&path);
    let syns: Vec<&Vec<u8>> = frames.iter().filter(|f| flags(f) == SYN).collect();
    assert_eq!(syns.len(), 2);
    assert_ne!(
        ports(syns[0]).0,
        ports(syns[1]).0,
        "distinct client ports = distinct streams"
    );
    // One peer, one address, regardless of how many exchanges.
    assert_eq!(ips(syns[0]).1, ips(syns[1]).1);
    std::fs::remove_file(&path).ok();
}

/// A response must acknowledge exactly the request bytes, or Wireshark shows
/// the stream as broken.
#[test]
fn response_acknowledges_the_request_bytes() {
    let control = CaptureControl::new();
    let path = temp_pcap();
    let body = br#"{"a":1}"#;

    control.start(path.to_str().unwrap()).unwrap();
    let ex = control
        .record_request(Leg::Egress, "p", "PUT", "/x", &[], body)
        .unwrap();
    let expected_ack = ex.req_len + 1;
    control.record_response(ex, 200, &[], b"{}");
    control.stop();

    let frames = frames_of(&path);
    let resp = frames
        .iter()
        .find(|f| ips(f).0 == [10, 0, 0, 2] && !payload(f).is_empty())
        .expect("a response data frame");
    let ack = u32::from_be_bytes(resp[28..32].try_into().unwrap());
    assert_eq!(ack, expected_ack, "response must ack every request byte");
    std::fs::remove_file(&path).ok();
}

/// Error responses must be recorded too — a dangling request with no
/// response is worst exactly when something has gone wrong.
#[test]
fn error_responses_are_recorded() {
    let control = CaptureControl::new();
    let path = temp_pcap();

    control.start(path.to_str().unwrap()).unwrap();
    let ex = control
        .record_request(Leg::Ingress, "p", "GET", "/nope", &[], b"")
        .unwrap();
    control.record_response(ex, 502, &[], b"");
    control.stop();

    let frames = frames_of(&path);
    let text = String::from_utf8(reassemble(&frames)).unwrap();
    assert!(text.contains("HTTP/1.1 502 Bad Gateway"));
    std::fs::remove_file(&path).ok();
}

/// Disarmed is genuinely free: no handle, so the caller records nothing.
#[test]
fn disarmed_records_nothing() {
    let control = CaptureControl::new();
    assert!(!control.is_active());
    assert!(
        control
            .record_request(Leg::Egress, "p", "GET", "/x", &[], b"")
            .is_none()
    );
}

/// Stopping mid-exchange must not resurrect the session or panic; the
/// already-flushed request half is all the file gets.
#[test]
fn response_after_stop_is_dropped() {
    let control = CaptureControl::new();
    let path = temp_pcap();

    control.start(path.to_str().unwrap()).unwrap();
    let ex = control
        .record_request(Leg::Egress, "p", "GET", "/x", &[], b"")
        .unwrap();
    control.stop();
    control.record_response(ex, 200, &[], b"{}"); // must be a no-op

    let text = String::from_utf8(reassemble(&frames_of(&path))).unwrap();
    assert!(text.contains("GET /x"), "the request half was flushed");
    assert!(!text.contains("HTTP/1.1 200"), "the response was dropped");
    std::fs::remove_file(&path).ok();
}

#[test]
fn frame_has_valid_ip_and_tcp_checksums() {
    let frame = ipv4_tcp_frame(
        Ipv4Addr::new(10, 0, 0, 1),
        49152,
        Ipv4Addr::new(10, 0, 0, 2),
        SERVER_PORT,
        1,
        1,
        PSH | ACK,
        b"hello",
    );
    assert_eq!(frame[0], 0x45);
    assert_eq!(frame[9], 6, "protocol = TCP");
    assert_eq!(
        u16::from_be_bytes([frame[2], frame[3]]) as usize,
        IP_TCP_OVERHEAD + 5
    );
    assert_eq!(ones_complement(&frame[..20]), 0, "IP checksum must verify");
    assert_eq!(
        tcp_checksum(
            Ipv4Addr::new(10, 0, 0, 1),
            Ipv4Addr::new(10, 0, 0, 2),
            &frame[20..]
        ),
        0,
        "TCP checksum must verify to zero"
    );
    assert_eq!(payload(&frame), b"hello");
}

#[test]
fn restart_rotates_file_and_resets_addresses() {
    let control = CaptureControl::new();

    let first = temp_pcap();
    control.start(first.to_str().unwrap()).unwrap();
    control.record_request(Leg::Egress, "peer-1", "GET", "/a", &[], b"");
    control.record_request(Leg::Egress, "peer-2", "GET", "/b", &[], b"");
    control.stop();

    // A second session must start a fresh file AND a fresh registry, so the
    // first peer seen is 10.0.0.2 again (no bleed from the prior session).
    let second = temp_pcap();
    control.start(second.to_str().unwrap()).unwrap();
    control.record_request(Leg::Egress, "peer-2", "GET", "/b", &[], b"");
    control.stop();

    let f1 = frames_of(&first);
    let syns1: Vec<&Vec<u8>> = f1.iter().filter(|f| flags(f) == SYN).collect();
    assert_eq!(ips(syns1[0]).1, &[10, 0, 0, 2]);
    assert_eq!(ips(syns1[1]).1, &[10, 0, 0, 3]);
    let f2 = frames_of(&second);
    let syns2: Vec<&Vec<u8>> = f2.iter().filter(|f| flags(f) == SYN).collect();
    assert_eq!(
        ips(syns2[0]).1,
        &[10, 0, 0, 2],
        "addresses reset per session"
    );
    std::fs::remove_file(&first).ok();
    std::fs::remove_file(&second).ok();
}

#[test]
fn stop_without_start_is_false() {
    let control = CaptureControl::new();
    assert!(!control.stop());
}
