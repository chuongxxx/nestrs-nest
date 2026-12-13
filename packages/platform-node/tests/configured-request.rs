use nest_core::{AbstractHttpAdapter, adapters::HttpRequest};
use nest_platform_hyper::{NodeAdapter, NodeAdapterOptions, NodeRequest, NodeTrustProxy};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
fn request() -> HttpRequest {
    let mut r = HttpRequest::new("GET", "/items?x=%2B");
    r.ip = Some("::ffff:127.0.0.1".into());
    r.setHeader("host", "local:8000");
    r.setHeader("x-forwarded-host", "[::1]:8080, next");
    r.setHeader("x-forwarded-proto", "https, http");
    r.setHeader("x-forwarded-for", "192.0.2.1, 198.51.100.4, 10.0.0.1");
    r
}
#[test]
fn forwarded_chain_stops_at_first_untrusted_hop_and_preserves_url() {
    let adapter = NodeAdapter::new(NodeAdapterOptions {
        trustProxy: "loopback, uniquelocal".into(),
        ..Default::default()
    })
    .unwrap();
    let mut r = request();
    adapter.prepareRequest(&mut r).unwrap();
    adapter.prepareRequest(&mut r).unwrap();
    let n = NodeRequest::fromRequest(&r).unwrap();
    assert_eq!(n.ips, ["198.51.100.4", "10.0.0.1"]);
    assert_eq!(r.ip.as_deref(), Some("198.51.100.4"));
    assert_eq!(adapter.getRequestHostname(&r).as_deref(), Some("[::1]"));
    assert!(n.secure());
    assert_eq!(n.path, "/items");
    assert_eq!(adapter.getRequestUrl(&r), "/items?x=%2B");
}
#[test]
fn numeric_or_untrusted_peers_keep_transport_values() {
    for policy in [
        NodeTrustProxy::Numeric(3),
        "192.0.2.0/24".into(),
        false.into(),
    ] {
        let adapter = NodeAdapter::new(NodeAdapterOptions {
            trustProxy: policy,
            ..Default::default()
        })
        .unwrap();
        let mut r = request();
        adapter.prepareRequest(&mut r).unwrap();
        let n = NodeRequest::fromRequest(&r).unwrap();
        assert!(!n.secure());
        assert!(n.ips.is_empty());
        assert_eq!(n.hostname.as_deref(), Some("local"));
        assert_eq!(r.ip.as_deref(), Some("::ffff:127.0.0.1"));
    }
    assert!(
        NodeAdapter::new(NodeAdapterOptions {
            trustProxy: "wrong".into(),
            ..Default::default()
        })
        .is_err()
    );
}
#[test]
fn parser_and_trust_are_isolated_on_parallel_requests() {
    let count = Arc::new(AtomicUsize::new(0));
    let capture = count.clone();
    let adapter = NodeAdapter::new(NodeAdapterOptions {
        trustProxy: NodeTrustProxy::Function(Arc::new(|_, hop| hop == 0)),
        querystringParser: Some(Arc::new(move |s| {
            capture.fetch_add(1, Ordering::Relaxed);
            [("raw".to_owned(), s.into())].into()
        })),
    })
    .unwrap();
    std::thread::scope(|scope| {
        for i in 0..8 {
            let adapter = &adapter;
            scope.spawn(move || {
                let mut r = request();
                if i % 2 == 0 {
                    r.path = "/items".into();
                }
                adapter.prepareRequest(&mut r).unwrap();
                adapter.prepareRequest(&mut r).unwrap();
                assert_eq!(r.ip.as_deref(), Some("10.0.0.1"));
                assert_eq!(
                    r.query["raw"],
                    nest_core::adapters::HttpValue::from(if i % 2 == 0 { "" } else { "x=%2B" })
                );
            });
        }
    });
    assert_eq!(count.load(Ordering::Relaxed), 8);
}
