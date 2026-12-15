use super::*;
use std::time::Duration;

// Defaults are the RFC 9177 §6.2 NON constants, matching coap-rs/libcoap.
#[test]
fn defaults_are_rfc9177_non_constants() {
    let t = QBlockTuning::default();
    assert_eq!(t.max_payloads, 10);
    assert_eq!(t.non_timeout, Duration::from_secs(2));
    assert_eq!(t.non_receive_timeout, Duration::from_secs(4));
    assert_eq!(t.non_max_retransmit, 4);
}

// Mapping copies the NON knobs through to the coap-rs config verbatim.
#[test]
fn maps_non_knobs_to_coap_config() {
    let t = QBlockTuning {
        max_payloads: 7,
        non_timeout: Duration::from_millis(500),
        non_receive_timeout: Duration::from_millis(900),
        non_max_retransmit: 2,
        response_slot: None,
    };
    let c = t.to_qblock_config(Some(512));
    assert_eq!(c.max_payloads, 7);
    assert_eq!(c.non_timeout, Duration::from_millis(500));
    assert_eq!(c.non_receive_timeout, Duration::from_millis(900));
    assert_eq!(c.non_max_retransmit, 2);
    // Closed deployment: peer Q-Block support is declared out of band, at
    // the wire's block size (falling back to coap-rs's 1024 B default).
    assert_eq!(c.assume_peer_block_size, Some(512));
    assert_eq!(t.to_qblock_config(None).assume_peer_block_size, Some(1024));
}
