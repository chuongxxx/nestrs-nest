use crate::metadata_scanner::{MetadataScanner, PropertyDescriptor, PropertyKind, Prototype};
use std::{sync::Arc, thread};
fn property(name: &str, kind: PropertyKind) -> PropertyDescriptor {
    PropertyDescriptor {
        name: name.into(),
        kind,
    }
}
fn prototype() -> Arc<Prototype> {
    Arc::new(Prototype {
        properties: vec![
            property("constructor", PropertyKind::Method),
            property("hidden", PropertyKind::Getter),
            property("child", PropertyKind::Method),
            property("value", PropertyKind::Value),
        ],
        parent: Some(Arc::new(Prototype {
            properties: vec![
                property("hidden", PropertyKind::Method),
                property("parent", PropertyKind::Method),
                property("child", PropertyKind::Method),
                property("setter", PropertyKind::Setter),
            ],
            parent: None,
        })),
    })
}
#[test]
fn scans_methods_and_respects_shadowing() {
    let s = MetadataScanner::new();
    let p = prototype();
    assert_eq!(s.getAllMethodNames(Some(&p)).as_ref(), &["child", "parent"]);
    assert_eq!(s.getAllFilteredMethodNames(&p).collect::<Vec<_>>(), ["child", "parent"]);
    assert_eq!(s.scanFromPrototype(Some(&p), |name| (name != "child").then(|| name.to_owned())), ["parent"]);
}
#[test]
fn caches_by_identity() {
    let s = MetadataScanner::new();
    let p = prototype();
    let a = s.getAllMethodNames(Some(&p));
    let b = s.getAllMethodNames(Some(&p));
    assert!(Arc::ptr_eq(&a, &b));
    assert!(!Arc::ptr_eq(&a, &s.getAllMethodNames(Some(&prototype()))));
}
#[test]
fn compatibility_and_nil() {
    let s = MetadataScanner::new();
    let p = prototype();
    assert!(s.getAllMethodNames(None).is_empty());
    assert!(s.scanFromPrototype(None, |_| Some(1)).is_empty());
    assert_eq!(
        s.scanFromPrototype(Some(&p), |n| (n == "parent").then(|| n.to_string())),
        vec!["parent"]
    );
    assert_eq!(
        s.getAllFilteredMethodNames(&p).collect::<Vec<_>>(),
        vec!["child", "parent"]
    );
}
#[test]
fn concurrent_cache_publish_once() {
    let s = MetadataScanner::new();
    let p = prototype();
    thread::scope(|scope| {
        let handles = (0..16)
            .map(|_| scope.spawn(|| s.getAllMethodNames(Some(&p))))
            .collect::<Vec<_>>();
        let expected = s.getAllMethodNames(Some(&p));
        for h in handles {
            assert!(Arc::ptr_eq(&expected, &h.join().unwrap()));
        }
    });
}

#[test]
fn scan_callback_can_reenter_cached_metadata_lookup() {
    let scanner = MetadataScanner::new();
    let p = prototype();
    assert_eq!(
        scanner.scanFromPrototype(Some(&p), |name| {
            assert!(
                scanner
                    .getAllMethodNames(Some(&p))
                    .iter()
                    .any(|m| m == name)
            );
            Some(name.to_owned())
        }),
        vec!["child", "parent"]
    );
}

#[test]
fn cache_pruning_preserves_live_prototype_and_reader_snapshot() {
    let s = MetadataScanner::new();
    let live = prototype();
    let a = s.getAllMethodNames(Some(&live));
    let dead = prototype();
    let b = s.getAllMethodNames(Some(&dead));
    drop(dead);
    assert_eq!(s.pruneCache(), 1);
    assert_eq!(s.pruneCache(), 0);
    assert!(Arc::ptr_eq(&a, &s.getAllMethodNames(Some(&live))));
    assert_eq!(b.as_ref(), &["child", "parent"]);
}
