use super::*;

// The default profile: a full `Packet::MAX_SIZE` datagram budget on an
// authenticated, unmetered hop.
#[test]
fn default_profile_is_todays_assumptions() {
    let p = LinkProfile::default();
    assert_eq!(p.max_datagram, coap_lite::Packet::MAX_SIZE);
    assert!(p.authenticates_connections);
}

// MTU → block derivation: only the block-option framing is reserved (the
// per-request options are the medium's LinkCodec's business), so the full
// 1280 B datagram yields a 1024 B block (the SZX max); roomier links
// clamp to the coap-lite message cap; constrained links shrink by SZX
// powers of two; an MTU that cannot frame even a 16 B block errors
// instead of silently stalling on send.
#[test]
fn coap_qblock_for_mtu_derives_szx_block_sizes() {
    let block = |mtu: usize| match WireKind::coap_qblock_for_mtu(mtu) {
        Ok(WireKind::CoapQBlock { block1_size, .. }) => block1_size,
        other => panic!("unexpected wire kind: {other:?}"),
    };
    assert_eq!(block(coap_lite::Packet::MAX_SIZE), Some(1024));
    assert_eq!(block(100_000), Some(1024)); // clamped to Packet::MAX_SIZE
    assert_eq!(block(700), Some(512));
    assert_eq!(block(200), Some(128));
    assert_eq!(block(28), Some(16)); // smallest legal SZX still frames
    assert!(WireKind::coap_qblock_for_mtu(27).is_err());
}

/// A metered medium's timing is derived from its own service rate.
#[test]
fn pacing_derives_qblock_timing_from_the_links_service_rate() {
    let t = QBlockTuning::for_pacing(LinkPacing {
        datagram_interval: Duration::from_secs(1),
        max_queueing_delay: Duration::from_secs(5),
    });
    // Five datagrams clear the queue inside its bound, so that is the
    // widest burst whose tail is not shed on arrival.
    assert_eq!(t.max_payloads, 5);
    // ...and the pause between bursts covers that burst draining.
    assert_eq!(t.non_timeout, Duration::from_secs(5));
    assert_eq!(t.non_receive_timeout, Duration::from_secs(10));
    assert_eq!(
        t.non_max_retransmit,
        QBlockTuning::default().non_max_retransmit,
        "recovery rounds are a loss-tolerance choice, not a timing one"
    );
}

/// The two invariants that make the derived timing correct, over the whole
/// plausible range of link speeds rather than the one case above.
///
/// The receive timeout is the load-bearing one: coap-rs fires recovery on
/// time-since-last-activity, so a receive timeout at or below the sender's
/// own inter-burst pause turns that deliberate pause into phantom loss —
/// and the recovery traffic then competes for the very air time that made
/// the link slow.
#[test]
fn derived_qblock_timing_never_mistakes_the_senders_own_pause_for_loss() {
    for interval_ms in [50u64, 200, 500, 1_000, 2_000] {
        for delay_mult in [1u32, 3, 5, 10] {
            let interval = Duration::from_millis(interval_ms);
            let pacing = LinkPacing {
                datagram_interval: interval,
                max_queueing_delay: interval * delay_mult,
            };
            let t = QBlockTuning::for_pacing(pacing);
            assert!(
                t.non_receive_timeout > t.non_timeout,
                "{interval:?}/{delay_mult}x: receive timeout {:?} must outlast the \
                 sender's own inter-burst pause {:?}",
                t.non_receive_timeout,
                t.non_timeout,
            );
            assert!(
                interval * t.max_payloads <= pacing.max_queueing_delay,
                "{interval:?}/{delay_mult}x: a {}-block burst cannot clear a {:?} bound",
                t.max_payloads,
                pacing.max_queueing_delay,
            );
            assert!(t.max_payloads >= 1, "a burst of zero blocks sends nothing");
        }
    }
}

/// A paced link spreads responses to a shared request one datagram interval
/// apart; an unpaced one answers at once.
#[test]
fn pacing_sets_the_response_slot() {
    let pacing = LinkPacing {
        datagram_interval: Duration::from_millis(800),
        max_queueing_delay: Duration::from_secs(5),
    };
    let t = QBlockTuning::for_pacing(pacing);
    assert_eq!(t.response_slot, Some(Duration::from_millis(800)));
    assert_eq!(
        t.to_qblock_config(None).response_slot,
        Some(Duration::from_millis(800))
    );
    assert_eq!(QBlockTuning::default().response_slot, None);
}

/// A link that changes its pacing while running retunes the transfers
/// that start afterwards, and falls back to the configured timing once it
/// stops declaring any.
#[test]
fn a_link_retunes_qblock_timing_as_its_pacing_changes() {
    struct Retunable(std::sync::Mutex<Option<LinkPacing>>);
    #[async_trait::async_trait]
    impl DatagramLink for Retunable {
        async fn send(&self, _: &[u8], _: &[u8]) -> std::io::Result<()> {
            Ok(())
        }
        async fn recv(&self) -> Option<(LinkAddr, Vec<u8>)> {
            None
        }
        fn profile(&self) -> LinkProfile {
            LinkProfile {
                pacing: *self.0.lock().unwrap(),
                ..LinkProfile::default()
            }
        }
    }
    let pacing = |secs| LinkPacing {
        datagram_interval: Duration::from_secs(secs),
        max_queueing_delay: Duration::from_secs(5 * secs),
    };
    let link = Arc::new(Retunable(std::sync::Mutex::new(Some(pacing(1)))));
    let source = live_qblock(link.clone(), QBlockTuning::default(), None);
    assert_eq!(source.get().response_slot, Some(Duration::from_secs(1)));

    *link.0.lock().unwrap() = Some(pacing(2));
    let retuned = source.get();
    assert_eq!(retuned.response_slot, Some(Duration::from_secs(2)));
    assert_eq!(retuned.non_timeout, Duration::from_secs(10));

    *link.0.lock().unwrap() = None;
    assert_eq!(
        source.get().non_timeout,
        QBlockTuning::default().non_timeout
    );
}

/// An unmetered medium is left on the RFC defaults: the derivation exists
/// for links that withhold datagrams, and inventing pacing for a LAN would
/// make its loss recovery needlessly sluggish.
#[test]
fn an_unpaced_profile_keeps_the_default_timing() {
    let wire = WireKind::coap_qblock_for_profile(&LinkProfile::default()).expect("wire");
    match wire {
        WireKind::CoapQBlock { qblock, .. } => assert_eq!(qblock, QBlockTuning::default()),
        other => panic!("unexpected wire kind: {other:?}"),
    }
}
