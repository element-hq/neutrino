// Proves the `coap/q-block` feature is enabled and the fork's Q-Block API is
// linkable from neutrino-lb: if the feature were off (or the patch missing)
// `coap::qblock::QBlockConfig` would not resolve and this would not compile.
#[test]
fn qblock_config_type_is_reachable() {
    let cfg = coap::qblock::QBlockConfig::default();
    // 10 == coap-rs's QBlockConfig::default().max_payloads (RFC 9177 §6.2
    // MAX_PAYLOADS); a sanity check that the type resolved, not a contract.
    assert_eq!(cfg.max_payloads, 10);
}
