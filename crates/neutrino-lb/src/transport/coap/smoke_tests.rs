use coap::Server;
use coap::UdpCoAPClient;
use coap_lite::{CoapRequest, RequestType};
use std::net::SocketAddr;

// Confirms the coap-rs 0.27 client+server API and a basic CON round-trip.
// If this compiles and passes, the signatures the later tasks rely on hold.
// `Server` exposes no bound-address accessor, so grab a free port with a
// probe socket, drop it, and bind the server there.
#[tokio::test]
async fn coap_rs_client_server_roundtrip() {
    let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = probe.local_addr().unwrap();
    drop(probe);
    let server = Server::new_udp(addr).expect("bind udp server");

    tokio::spawn(async move {
        server
            .run(|mut request: Box<CoapRequest<SocketAddr>>| async move {
                if let Some(ref mut resp) = request.response {
                    resp.message.payload = b"pong".to_vec();
                }
                request
            })
            .await
            .ok();
    });

    let client = UdpCoAPClient::new(addr).await.expect("client");
    let mut req: CoapRequest<SocketAddr> = CoapRequest::new();
    req.set_method(RequestType::Get);
    req.set_path("/ping");
    let resp = client.send(req).await.expect("send");
    assert_eq!(resp.message.payload, b"pong");
}
