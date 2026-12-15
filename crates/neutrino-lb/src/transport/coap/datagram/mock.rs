use super::*;

/// One end of an in-memory [`DatagramLink`] pair. `send(dst, bytes)` enqueues
/// onto the peer's inbound channel tagged with *this* end's link address, so
/// the peer's `recv` yields `(our_node, bytes)` — exactly the link contract
/// (recv's source address is authenticated by the medium; here it's just the
/// sender's known address).
pub struct MockLink {
    our_node: LinkAddr,
    peer_node: LinkAddr,
    to_peer: mpsc::UnboundedSender<NodeDatagram>,
    inbound: Mutex<mpsc::UnboundedReceiver<NodeDatagram>>,
}

impl MockLink {
    /// Build a connected pair `(a, b)` with the given link addresses.
    pub fn pair(node_a: LinkAddr, node_b: LinkAddr) -> (Arc<MockLink>, Arc<MockLink>) {
        let (a_to_b, b_in) = mpsc::unbounded_channel();
        let (b_to_a, a_in) = mpsc::unbounded_channel();
        let a = Arc::new(MockLink {
            our_node: node_a.clone(),
            peer_node: node_b.clone(),
            to_peer: a_to_b,
            inbound: Mutex::new(a_in),
        });
        let b = Arc::new(MockLink {
            our_node: node_b,
            peer_node: node_a,
            to_peer: b_to_a,
            inbound: Mutex::new(b_in),
        });
        (a, b)
    }
}

#[async_trait]
impl DatagramLink for MockLink {
    async fn send(&self, dst: &[u8], datagram: &[u8]) -> std::io::Result<()> {
        // The mock is a one-to-one link, so the only valid destination is the
        // configured peer; reject anything else so a mis-keyed test fails loud.
        if dst != self.peer_node.as_slice() {
            return Err(std::io::Error::other("mock link: unknown destination"));
        }
        self.to_peer
            .send((self.our_node.clone(), datagram.to_vec()))
            .map_err(|_| std::io::Error::other("mock link: peer gone"))
    }

    async fn recv(&self) -> Option<(LinkAddr, Vec<u8>)> {
        self.inbound.lock().await.recv().await
    }
}
