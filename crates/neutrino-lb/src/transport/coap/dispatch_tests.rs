use super::*;
use crate::transport::{WireHandler, WireRequest, WireResponse};
use coap_lite::{CoapRequest, CoapResponse};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

struct Spy(Arc<AtomicBool>);

#[async_trait]
impl WireHandler for Spy {
    async fn handle(&self, _req: WireRequest) -> WireResponse {
        self.0.store(true, Ordering::SeqCst);
        WireResponse {
            status: 200,
            headers: vec![],
            body: vec![],
            ..Default::default()
        }
    }
}

// No response slot (malformed / non-confirmable inbound): the handler must
// NOT run, so a side-effecting upstream forward with a discarded reply can't
// happen.
#[tokio::test]
async fn skips_handler_when_no_response_slot() {
    let ran = Arc::new(AtomicBool::new(false));
    let dispatch = CoapDispatch {
        handler: Arc::new(Spy(ran.clone())),
        max_body_bytes: MAX_WIRE_BODY_BYTES,
        node_binding: None,
        codec: None,
    };
    let mut request: Box<CoapRequest<SocketAddr>> = Box::new(CoapRequest::new());
    request.response = None;
    let _ = dispatch.handle(request).await;
    assert!(
        !ran.load(Ordering::SeqCst),
        "handler ran without a response slot"
    );
}

// With a response slot present, the handler runs and its reply is written.
#[tokio::test]
async fn runs_handler_when_response_slot_present() {
    let ran = Arc::new(AtomicBool::new(false));
    let dispatch = CoapDispatch {
        handler: Arc::new(Spy(ran.clone())),
        max_body_bytes: MAX_WIRE_BODY_BYTES,
        node_binding: None,
        codec: None,
    };
    let mut request: Box<CoapRequest<SocketAddr>> = Box::new(CoapRequest::new());
    request.response = Some(CoapResponse::new(&request.message).expect("response"));
    let out = dispatch.handle(request).await;
    assert!(
        ran.load(Ordering::SeqCst),
        "handler did not run with a response slot"
    );
    assert!(out.response.is_some());
}
