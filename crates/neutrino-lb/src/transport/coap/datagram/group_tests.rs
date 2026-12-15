use super::super::group::GATHER_TIMEOUT;
use super::*;
use axum::http::Method;
use std::sync::atomic::AtomicUsize;
use tokio::time::Instant;

const GROUP: &[u8] = b"group";
const SENDER: &str = "a";
const PATH: &str = "/_matrix/federation/v1/send/txn-g";

/// A broadcast medium: a send to [`GROUP`] reaches every other node, from
/// the sender's address. Records every datagram put on it.
#[derive(Default)]
struct Mesh {
    nodes: std::sync::Mutex<HashMap<LinkAddr, mpsc::UnboundedSender<NodeDatagram>>>,
    air: std::sync::Mutex<Vec<(LinkAddr, LinkAddr, Vec<u8>)>>,
    no_groups: bool,
}

impl Mesh {
    /// The requests `from` put on the air, by destination.
    fn requests_from(&self, from: &str) -> Vec<(LinkAddr, Packet)> {
        self.air
            .lock()
            .unwrap()
            .iter()
            .filter(|(src, _, _)| src == from.as_bytes())
            .map(|(_, dst, bytes)| (dst.clone(), Packet::from_bytes(bytes).unwrap()))
            .filter(|(_, p)| matches!(p.header.code, MessageClass::Request(_)))
            .collect()
    }

    fn sent_anything(&self, from: &str) -> bool {
        self.air
            .lock()
            .unwrap()
            .iter()
            .any(|(src, _, _)| src == from.as_bytes())
    }
}

struct MeshLink {
    node: LinkAddr,
    mesh: Arc<Mesh>,
    inbound: Mutex<mpsc::UnboundedReceiver<NodeDatagram>>,
}

impl MeshLink {
    fn join(mesh: &Arc<Mesh>, node: &str) -> Arc<MeshLink> {
        let (tx, rx) = mpsc::unbounded_channel();
        mesh.nodes
            .lock()
            .unwrap()
            .insert(node.as_bytes().to_vec(), tx);
        Arc::new(MeshLink {
            node: node.as_bytes().to_vec(),
            mesh: mesh.clone(),
            inbound: Mutex::new(rx),
        })
    }
}

#[async_trait]
impl DatagramLink for MeshLink {
    async fn send(&self, dst: &[u8], datagram: &[u8]) -> std::io::Result<()> {
        self.mesh
            .air
            .lock()
            .unwrap()
            .push((self.node.clone(), dst.to_vec(), datagram.to_vec()));
        for (node, tx) in self.mesh.nodes.lock().unwrap().iter() {
            if node == dst || (dst == GROUP && *node != self.node) {
                let _ = tx.send((self.node.clone(), datagram.to_vec()));
            }
        }
        Ok(())
    }

    async fn recv(&self) -> Option<(LinkAddr, Vec<u8>)> {
        self.inbound.lock().await.recv().await
    }

    fn group_addr(&self, dst: &[u8]) -> Option<LinkAddr> {
        let known = self.mesh.nodes.lock().unwrap().contains_key(dst);
        (known && !self.mesh.no_groups).then(|| GROUP.to_vec())
    }
}

#[derive(Clone, Copy)]
enum Answer {
    /// 200, with the peer's name as the body.
    Name,
    NotFound,
    Never,
}

struct Peer {
    name: &'static str,
    answer: Answer,
    handled: AtomicUsize,
}

#[async_trait]
impl WireHandler for Peer {
    async fn handle(&self, _req: WireRequest) -> WireResponse {
        self.handled.fetch_add(1, Ordering::Relaxed);
        match self.answer {
            Answer::Name => WireResponse {
                status: 200,
                body: self.name.as_bytes().to_vec(),
                ..Default::default()
            },
            Answer::NotFound => WireResponse {
                status: 404,
                ..Default::default()
            },
            Answer::Never => std::future::pending().await,
        }
    }
}

fn cfg() -> coap::qblock::QBlockConfig {
    coap::qblock::QBlockConfig {
        assume_peer_block_size: Some(64),
        non_timeout: Duration::from_millis(20),
        non_receive_timeout: Duration::from_millis(300),
        response_slot: Some(Duration::from_millis(20)),
        ..Default::default()
    }
}

struct Rig {
    client: LinkCoapWireClient,
    mesh: Arc<Mesh>,
    peers: Vec<Arc<Peer>>,
    _shutdown: tokio_util::sync::DropGuard,
}

/// The sender `a` and one server per peer, all on one mesh.
async fn rig(
    peers: &[(&'static str, Answer)],
    mesh: Mesh,
    qblock: coap::qblock::QBlockConfig,
) -> Rig {
    let mesh = Arc::new(mesh);
    let token = CancellationToken::new();
    let sender = Hub::new(MeshLink::join(&mesh, SENDER));
    let mut handlers = Vec::new();
    for &(name, answer) in peers {
        let peer = Arc::new(Peer {
            name,
            answer,
            handled: AtomicUsize::new(0),
        });
        let server =
            LinkCoapWireServer::with_qblock(Hub::new(MeshLink::join(&mesh, name)), qblock.clone());
        let (handler, token) = (peer.clone(), token.clone());
        tokio::spawn(async move { server.serve(handler, token).await });
        handlers.push(peer);
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    Rig {
        client: LinkCoapWireClient::with_qblock(sender, Some(64), qblock),
        mesh,
        peers: handlers,
        _shutdown: token.drop_guard(),
    }
}

fn grouped(dest: &str, body: &[u8], group_size: usize) -> WireRequest {
    WireRequest {
        dest: dest.to_owned(),
        method: Method::PUT,
        path: PATH.to_owned(),
        body: body.to_vec(),
        group_size: Some(group_size),
        ..Default::default()
    }
}

/// Sends `req` and returns its result with how long it took.
async fn timed(
    client: &LinkCoapWireClient,
    req: WireRequest,
) -> (Result<WireResponse, WireError>, Duration) {
    let start = Instant::now();
    let result = client.send(req).await;
    (result, start.elapsed())
}

fn body_of(result: &Result<WireResponse, WireError>) -> &[u8] {
    &result.as_ref().expect("send").body
}

#[tokio::test]
async fn a_group_puts_one_request_on_the_link() {
    let peers = [
        ("b", Answer::Name),
        ("c", Answer::Name),
        ("d", Answer::Name),
    ];
    let rig = rig(&peers, Mesh::default(), cfg()).await;
    let (b, c, d) = tokio::join!(
        rig.client.send(grouped("b", b"pdu", 3)),
        rig.client.send(grouped("c", b"pdu", 3)),
        rig.client.send(grouped("d", b"pdu", 3)),
    );
    assert_eq!(body_of(&b), b"b");
    assert_eq!(body_of(&c), b"c");
    assert_eq!(body_of(&d), b"d");

    let requests = rig.mesh.requests_from(SENDER);
    assert_eq!(requests.len(), 1, "one request datagram for the group");
    let (dst, packet) = &requests[0];
    assert_eq!(dst, GROUP);
    assert_eq!(coap::qblock::group_size(packet), Some(3));
}

#[tokio::test]
async fn a_body_that_fits_one_burst_goes_out_as_one_burst() {
    let peers = [("b", Answer::Name), ("c", Answer::Name)];
    let rig = rig(&peers, Mesh::default(), cfg()).await;
    let body = vec![7u8; 150];
    let (b, c) = tokio::join!(
        rig.client.send(grouped("b", &body, 2)),
        rig.client.send(grouped("c", &body, 2)),
    );
    assert_eq!(body_of(&b), b"b");
    assert_eq!(body_of(&c), b"c");

    let requests = rig.mesh.requests_from(SENDER);
    assert_eq!(requests.len(), 3, "a three-block burst");
    assert!(requests.iter().all(|(dst, _)| dst == GROUP));
}

#[tokio::test]
async fn every_block_of_a_group_request_is_non_confirmable() {
    let peers = [("b", Answer::Name), ("c", Answer::Name)];
    let rig = rig(&peers, Mesh::default(), cfg()).await;
    let body = vec![7u8; 150];
    let (b, c) = tokio::join!(
        rig.client.send(grouped("b", &body, 2)),
        rig.client.send(grouped("c", &body, 2)),
    );
    assert_eq!(body_of(&b), b"b");
    assert_eq!(body_of(&c), b"c");

    let requests = rig.mesh.requests_from(SENDER);
    assert_eq!(requests.len(), 3);
    for (dst, packet) in &requests {
        assert_eq!(dst, GROUP);
        assert_eq!(
            packet.header.get_type(),
            coap_lite::MessageType::NonConfirmable
        );
    }
}

#[tokio::test]
async fn a_body_larger_than_one_burst_goes_ordinary() {
    let peers = [("b", Answer::Name), ("c", Answer::Name)];
    let qblock = coap::qblock::QBlockConfig {
        max_payloads: 2,
        ..cfg()
    };
    let rig = rig(&peers, Mesh::default(), qblock).await;
    let body = vec![7u8; 150];
    let (b, c) = tokio::join!(
        rig.client.send(grouped("b", &body, 2)),
        rig.client.send(grouped("c", &body, 2)),
    );
    assert_eq!(body_of(&b), b"b");
    assert_eq!(body_of(&c), b"c");
    assert!(
        rig.mesh
            .requests_from(SENDER)
            .iter()
            .all(|(dst, _)| dst != GROUP)
    );
}

#[tokio::test]
async fn a_member_whose_body_differs_goes_ordinary() {
    let peers = [
        ("b", Answer::Name),
        ("c", Answer::Name),
        ("d", Answer::Name),
    ];
    let rig = rig(&peers, Mesh::default(), cfg()).await;
    let (b, c, d) = tokio::join!(
        rig.client.send(grouped("b", b"pdu", 3)),
        rig.client.send(grouped("c", b"pdu", 3)),
        rig.client.send(grouped("d", b"other", 3)),
    );
    assert_eq!(body_of(&b), b"b");
    assert_eq!(body_of(&c), b"c");
    assert_eq!(body_of(&d), b"d");

    let dsts: Vec<LinkAddr> = rig
        .mesh
        .requests_from(SENDER)
        .into_iter()
        .map(|(dst, _)| dst)
        .collect();
    assert_eq!(dsts.len(), 2);
    assert!(dsts.contains(&GROUP.to_vec()));
    assert!(dsts.contains(&b"d".to_vec()));
}

#[tokio::test]
async fn a_short_group_forms_at_the_gather_timeout() {
    let peers = [("b", Answer::Name), ("c", Answer::Name)];
    let rig = rig(&peers, Mesh::default(), cfg()).await;
    let ((b, waited), (c, _)) = tokio::join!(
        timed(&rig.client, grouped("b", b"pdu", 3)),
        timed(&rig.client, grouped("c", b"pdu", 3)),
    );
    assert_eq!(body_of(&b), b"b");
    assert_eq!(body_of(&c), b"c");
    assert!(waited >= GATHER_TIMEOUT, "{waited:?}");
    let requests = rig.mesh.requests_from(SENDER);
    assert_eq!(requests.len(), 1);
    assert_eq!(coap::qblock::group_size(&requests[0].1), Some(2));
}

#[tokio::test]
async fn a_lone_arrival_goes_ordinary_at_the_gather_timeout() {
    let rig = rig(&[("b", Answer::Name)], Mesh::default(), cfg()).await;
    let (b, waited) = timed(&rig.client, grouped("b", b"pdu", 3)).await;
    assert_eq!(body_of(&b), b"b");
    assert!(waited >= GATHER_TIMEOUT, "{waited:?}");
    let requests = rig.mesh.requests_from(SENDER);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].0, b"b");
}

#[tokio::test]
async fn a_late_arrival_goes_ordinary_without_waiting() {
    // `c` never answers, so the group exchange is still running when `d`
    // arrives.
    let peers = [
        ("b", Answer::Name),
        ("c", Answer::Never),
        ("d", Answer::Name),
    ];
    let rig = rig(&peers, Mesh::default(), cfg()).await;
    let late = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        timed(&rig.client, grouped("d", b"pdu", 2)).await
    };
    let (_, _, (d, waited)) = tokio::join!(
        rig.client.send(grouped("b", b"pdu", 2)),
        rig.client.send(grouped("c", b"pdu", 2)),
        late,
    );
    assert_eq!(body_of(&d), b"d");
    assert!(waited < GATHER_TIMEOUT, "{waited:?}");
    assert!(
        rig.mesh
            .requests_from(SENDER)
            .iter()
            .any(|(dst, _)| dst == b"d")
    );
}

#[tokio::test]
async fn a_destination_without_a_group_address_does_not_wait() {
    let peers = [("b", Answer::Name), ("c", Answer::Name)];
    let mesh = Mesh {
        no_groups: true,
        ..Default::default()
    };
    let rig = rig(&peers, mesh, cfg()).await;
    let ((b, waited), (c, _)) = tokio::join!(
        timed(&rig.client, grouped("b", b"pdu", 3)),
        timed(&rig.client, grouped("c", b"pdu", 3)),
    );
    assert_eq!(body_of(&b), b"b");
    assert_eq!(body_of(&c), b"c");
    assert!(waited < GATHER_TIMEOUT, "{waited:?}");
    assert!(
        rig.mesh
            .requests_from(SENDER)
            .iter()
            .all(|(dst, _)| dst != GROUP)
    );
}

#[tokio::test]
async fn a_non_member_answering_404_stays_silent() {
    let peers = [
        ("b", Answer::Name),
        ("c", Answer::Name),
        ("x", Answer::NotFound),
    ];
    let rig = rig(&peers, Mesh::default(), cfg()).await;
    let (b, c) = tokio::join!(
        rig.client.send(grouped("b", b"pdu", 2)),
        rig.client.send(grouped("c", b"pdu", 2)),
    );
    assert_eq!(body_of(&b), b"b");
    assert_eq!(body_of(&c), b"c");
    // Past any response delay `x` could have drawn.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(rig.peers[2].handled.load(Ordering::Relaxed), 1);
    assert!(!rig.mesh.sent_anything("x"));
}

#[tokio::test]
async fn a_silent_member_fails_after_head_and_leisure_alone() {
    let peers = [
        ("b", Answer::Name),
        ("c", Answer::Never),
        ("d", Answer::Name),
    ];
    let rig = rig(&peers, Mesh::default(), cfg()).await;
    let ((b, _), (c, waited), (d, _)) = tokio::join!(
        timed(&rig.client, grouped("b", b"pdu", 3)),
        timed(&rig.client, grouped("c", b"pdu", 3)),
        timed(&rig.client, grouped("d", b"pdu", 3)),
    );
    assert_eq!(body_of(&b), b"b");
    assert_eq!(body_of(&d), b"d");
    assert!(c.is_err());
    let head_and_leisure = cfg().non_receive_timeout + cfg().leisure(3);
    assert!(waited >= head_and_leisure, "{waited:?}");
}
