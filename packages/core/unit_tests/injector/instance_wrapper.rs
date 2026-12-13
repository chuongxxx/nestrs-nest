use crate::injector::constants::STATIC_CONTEXT;
use crate::injector::instance_wrapper::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};
fn wrapper(name: &str, scope: Scope, durable: Option<bool>) -> Arc<InstanceWrapper> {
    let mut m = InstanceWrapperMetadata::new(InjectionToken::named(name), name);
    m.scope = scope;
    m.durable = durable;
    InstanceWrapper::new(m)
}
#[test]
fn static_and_request_slots() {
    let static_wrapper = wrapper("static", Scope::DEFAULT, None);
    let request = wrapper("request", Scope::REQUEST, None);
    let c1 = ContextId::new();
    let c2 = ContextId::new();
    assert!(Arc::ptr_eq(
        &static_wrapper.getInstanceByContextId(&STATIC_CONTEXT, None),
        &static_wrapper.getInstanceByContextId(&c1, None)
    ));
    assert!(!Arc::ptr_eq(
        &request.getInstanceByContextId(&c1, None),
        &request.getInstanceByContextId(&c2, None)
    ));
    request.setInstanceByContextId(
        &c1,
        InstancePerContext {
            instance: Some(Arc::new(42u32)),
            isResolved: true,
            ..Default::default()
        },
        None,
    );
    assert_eq!(
        *request
            .getInstanceByContextId(&c1, None)
            .lock()
            .unwrap()
            .instance
            .clone()
            .unwrap()
            .downcast::<u32>()
            .unwrap(),
        42
    );
    assert!(
        request
            .getInstanceByContextId(&c2, None)
            .lock()
            .unwrap()
            .instance
            .is_none()
    );
    request.removeInstanceByContextId(&c1, None);
    assert!(request.getExistingInstancesByContextId(&c1).is_empty());
}
#[test]
fn transient_by_context_and_inquirer() {
    let t = wrapper("t", Scope::TRANSIENT, None);
    let c = ContextId::new();
    let d = ContextId::new();
    let a = t.getInstanceByInquirerId(&c, "a");
    let b = t.getInstanceByInquirerId(&c, "b");
    assert!(!Arc::ptr_eq(&a, &b));
    assert!(Arc::ptr_eq(&a, &t.getInstanceByContextId(&c, Some("a"))));
    assert!(!Arc::ptr_eq(&a, &t.getInstanceByContextId(&d, Some("a"))));
    assert_eq!(t.getExistingInstancesByContextId(&c).len(), 2);
    t.removeInstanceByInquirerId(&c, "a");
    assert_eq!(t.getExistingInstancesByContextId(&c).len(), 1);
}
#[test]
fn scope_tree_cycles_and_invalidation() {
    let a = wrapper("a", Scope::DEFAULT, None);
    let b = wrapper("b", Scope::DEFAULT, None);
    a.addCtorMetadata(0, b.clone());
    b.addCtorMetadata(0, a.clone());
    assert!(a.isDependencyTreeStatic());
    assert!(b.isDependencyTreeStatic());
    a.addCtorMetadata(1, wrapper("r", Scope::REQUEST, Some(true)));
    assert!(!a.isDependencyTreeStatic());
    assert!(!b.isDependencyTreeStatic());
    assert!(a.isDependencyTreeDurable());
    assert!(b.isDependencyTreeDurable());
    b.addEnhancerMetadata(wrapper("nondurable", Scope::REQUEST, Some(false)));
    assert!(!a.isDependencyTreeDurable());
    assert!(!b.isDependencyTreeDurable());
}
#[test]
fn property_metadata_replaces_and_scope_changes() {
    let a = wrapper("a", Scope::DEFAULT, None);
    a.addPropertiesMetadata("dep", wrapper("b", Scope::REQUEST, None));
    assert!(!a.isDependencyTreeStatic());
    a.addPropertiesMetadata("dep", wrapper("c", Scope::DEFAULT, None));
    assert!(a.isDependencyTreeStatic());
    assert_eq!(a.getPropertiesMetadata().len(), 1);
}
#[test]
fn scoped_flags_and_root_inquirer() {
    let t = wrapper("t", Scope::TRANSIENT, None);
    let r = wrapper("r", Scope::REQUEST, None);
    let s = wrapper("s", Scope::DEFAULT, None);
    let c = ContextId::new();
    assert!(t.isLazyTransient(&c, Some(&r)));
    assert!(t.isStatic(&STATIC_CONTEXT, Some(&s), None));
    assert!(t.isStatic(&STATIC_CONTEXT, Some(&t), Some(&s)));
    assert!(!t.isStatic(&STATIC_CONTEXT, Some(&r), None));
    assert!(t.isExplicitlyRequested(&c, Some(&t)));
    assert!(r.isInRequestScope(&c, None));
    t.attachRootInquirer(s.clone());
    assert!(Arc::ptr_eq(&t.getRootInquirer().unwrap(), &s));
}
#[test]
fn concurrent_slot_publication() {
    let w = wrapper("r", Scope::REQUEST, None);
    let c = ContextId::new();
    thread::scope(|s| {
        let workers = (0..32)
            .map(|_| s.spawn(|| w.getInstanceByContextId(&c, None)))
            .collect::<Vec<_>>();
        let expected = w.getInstanceByContextId(&c, None);
        for worker in workers {
            assert!(Arc::ptr_eq(&expected, &worker.join().unwrap()));
        }
    });
}
#[test]
fn concurrent_transient_publication() {
    let w = wrapper("r", Scope::TRANSIENT, None);
    let c = ContextId::new();
    thread::scope(|s| {
        let workers = (0..32)
            .map(|_| s.spawn(|| w.getInstanceByContextId(&c, Some("owner"))))
            .collect::<Vec<_>>();
        let expected = w.getInstanceByInquirerId(&c, "owner");
        for worker in workers {
            assert!(Arc::ptr_eq(&expected, &worker.join().unwrap()));
        }
    });
}
#[test]
fn request_drop_releases_instance() {
    struct DropCounter(Arc<AtomicUsize>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let counter = Arc::new(AtomicUsize::new(0));
    let w = wrapper("r", Scope::REQUEST, None);
    let c = ContextId::new();
    w.setInstanceByContextId(
        &c,
        InstancePerContext {
            instance: Some(Arc::new(DropCounter(counter.clone()))),
            isResolved: true,
            ..Default::default()
        },
        None,
    );
    drop(c);
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}
#[test]
fn constructor_called_only_for_static_transients() {
    let t = wrapper("t", Scope::TRANSIENT, None);
    t.setInstanceByInquirerId(
        &STATIC_CONTEXT,
        "a",
        InstancePerContext {
            isConstructorCalled: true,
            instance: Some(Arc::new(1)),
            ..Default::default()
        },
    );
    t.getInstanceByInquirerId(&STATIC_CONTEXT, "b");
    assert_eq!(t.getStaticTransientInstances().len(), 1);
}
#[test]
fn detach_removes_dependents_and_nested_transients() {
    let parent = wrapper("parent", Scope::DEFAULT, None);
    let child = wrapper("child", Scope::TRANSIENT, None);
    let c = ContextId::new();
    parent.addCtorMetadata(0, child.clone());
    child.getInstanceByInquirerId(&c, &format!("{}:nested", parent.id()));
    assert_eq!(child.getDependents().len(), 1);
    parent.detachFromDependencies();
    assert!(parent.isDetached());
    assert!(child.getDependents().is_empty());
    assert!(child.getExistingInstancesByContextId(&c).is_empty());
}
#[test]
fn merge_value_and_factory() {
    let w = wrapper("w", Scope::REQUEST, None);
    w.mergeWith(Provider::Value(Arc::new("v")));
    assert_eq!(w.scope(), Scope::DEFAULT);
    assert_eq!(*w.instance().unwrap().downcast::<&str>().unwrap(), "v");
    assert!(
        w.getInstanceByContextId(&STATIC_CONTEXT, None)
            .lock()
            .unwrap()
            .isResolved
    );
    w.mergeWith(Provider::Factory { inject: vec![] });
    assert!(w.isFactory());
    assert!(w.instance().is_none());
}
#[test]
fn cycle_edges_do_not_leak() {
    let a = wrapper("a", Scope::DEFAULT, None);
    let b = wrapper("b", Scope::DEFAULT, None);
    let weak_a = Arc::downgrade(&a);
    let weak_b = Arc::downgrade(&b);
    a.addCtorMetadata(0, b.clone());
    b.addCtorMetadata(0, a.clone());
    drop(a);
    drop(b);
    assert!(weak_a.upgrade().is_none());
    assert!(weak_b.upgrade().is_none());
}

#[test]
fn transient_runtime_identity_is_unique_even_if_graph_ids_match() {
    let mut metadata = InstanceWrapperMetadata::new(InjectionToken::named("consumer"), "consumer");
    metadata.id = Some("same-graph-id".into());
    let first = InstanceWrapper::new(metadata.clone());
    let second = InstanceWrapper::new(metadata);
    assert_eq!(first.id(), second.id());
    assert_ne!(first.runtime_inquirer_id(), second.runtime_inquirer_id());
    let leaf = wrapper("leaf", Scope::TRANSIENT, None);
    let ctx = ContextId::new();
    first.addCtorMetadata(0, leaf.clone());
    second.addCtorMetadata(0, leaf.clone());
    let a = leaf.getInstanceByInquirerId(&ctx, &first.runtime_inquirer_id());
    let b = leaf.getInstanceByInquirerId(&ctx, &second.runtime_inquirer_id());
    assert!(!Arc::ptr_eq(&a, &b));
    first.detachFromDependencies();
    assert_eq!(leaf.getExistingInstancesByContextId(&ctx).len(), 1);
    assert!(Arc::ptr_eq(
        &b,
        &leaf.getInstanceByInquirerId(&ctx, &second.runtime_inquirer_id())
    ));
}

#[test]
fn detaching_nested_consumer_removes_only_its_chain() {
    let mid = wrapper("middle", Scope::TRANSIENT, None);
    let leaf = wrapper("leaf", Scope::TRANSIENT, None);
    let ctx = ContextId::new();
    mid.addCtorMetadata(0, leaf.clone());
    let key = format!("root:{}:descendant", mid.runtime_inquirer_id());
    leaf.getInstanceByInquirerId(&ctx, &key);
    leaf.getInstanceByInquirerId(&ctx, "unrelated");
    mid.detachFromDependencies();
    assert_eq!(leaf.getExistingInstancesByContextId(&ctx).len(), 1);
}

#[test]
fn optional_forward_ref_descriptor_does_not_expose_uninitialized_value() {
    let target = wrapper("target", Scope::DEFAULT, None);
    let spec = DependencySpec::optionalForwardRef::<u32>(InjectionToken::named("target"));
    assert!(spec.optional && spec.isForwardRef());
    let reference = spec.deferred.unwrap()(Arc::downgrade(&target), None)
        .downcast::<ForwardRef<u32>>()
        .unwrap();
    assert!(reference.get().is_err());
    target.setInstanceByContextId(
        &STATIC_CONTEXT,
        InstancePerContext {
            instance: Some(Arc::new(42u32)),
            isResolved: true,
            ..Default::default()
        },
        None,
    );
    assert_eq!(*reference.get().unwrap(), 42);
    target.detachFromDependencies();
    assert!(reference.get().is_err());
}

#[test]
fn replaced_dependency_unlinks_only_when_last_reference_disappears() {
    let owner = wrapper("owner", Scope::DEFAULT, None);
    let old = wrapper("old", Scope::REQUEST, None);
    let new = wrapper("new", Scope::DEFAULT, None);
    owner.addCtorMetadata(0, old.clone());
    owner.addPropertiesMetadata("dep", old.clone());
    assert_eq!(old.getDependents().len(), 1);
    owner.addCtorMetadata(0, new.clone());
    assert_eq!(old.getDependents().len(), 1);
    owner.addPropertiesMetadata("dep", new.clone());
    assert!(old.getDependents().is_empty());
    assert_eq!(new.getDependents().len(), 1);
    assert!(owner.isDependencyTreeStatic());
    owner.removeCtorMetadata(0);
    assert_eq!(new.getDependents().len(), 1);
    owner.removePropertiesMetadata("dep", None);
    assert!(new.getDependents().is_empty());
}

#[test]
fn repeated_parallel_metadata_registration_keeps_one_reverse_edge() {
    let owner = wrapper("owner", Scope::DEFAULT, None);
    let dependency = wrapper("dependency", Scope::DEFAULT, None);
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..200 {
                    owner.addCtorMetadata(0, dependency.clone());
                    owner.addPropertiesMetadata("dep", dependency.clone());
                }
            });
        }
    });
    assert_eq!(dependency.getDependents().len(), 1);
    assert_eq!(owner.getCtorMetadata().len(), 1);
    assert_eq!(owner.getPropertiesMetadata().len(), 1);
    owner.detachFromDependencies();
    owner.addCtorMetadata(1, dependency.clone());
    owner.addPropertiesMetadata("new", dependency.clone());
    assert!(dependency.getDependents().is_empty());
    assert_eq!(owner.getCtorMetadata().len(), 1);
    assert_eq!(owner.getPropertiesMetadata().len(), 1);
}

#[test]
fn construction_duration_is_atomic_and_reset_on_override() {
    let w = wrapper("w", Scope::DEFAULT, None);
    assert!(w.initTime().is_none());
    w.set_initTime(std::time::Duration::ZERO);
    assert_eq!(w.initTime(), Some(std::time::Duration::ZERO));
    thread::scope(|scope| {
        for i in 1..=8 {
            let w = &w;
            scope.spawn(move || {
                w.set_initTime(std::time::Duration::from_nanos(i));
                assert!(w.initTime().is_some());
            });
        }
    });
    assert!((1..=8).contains(&w.initTime().unwrap().as_nanos()));
    w.mergeWith(Provider::Value(Arc::new(9usize)));
    assert!(w.initTime().is_none());
}

// CP18: upstream behavior contracts (native equivalents, not JS mock-call counts).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Edge {
    Constructor,
    Property,
    Enhancer,
}
fn attach(owner: &Arc<InstanceWrapper>, edge: Edge, index: usize, dep: Arc<InstanceWrapper>) {
    match edge {
        Edge::Constructor => owner.addCtorMetadata(index, dep),
        Edge::Property => owner.addPropertiesMetadata(format!("p{index}"), dep),
        Edge::Enhancer => owner.addEnhancerMetadata(dep),
    }
}
const EDGES: [Edge; 3] = [Edge::Constructor, Edge::Property, Edge::Enhancer];
#[test]
fn explicit_scope_static_and_durable_contracts() {
    for (scope, durability, static_tree, durable_tree) in [
        (Scope::DEFAULT, None, true, false),
        (Scope::TRANSIENT, None, true, false),
        (Scope::REQUEST, None, false, false),
        (Scope::REQUEST, Some(false), false, false),
        (Scope::REQUEST, Some(true), false, true),
    ] {
        let w = wrapper("scope", scope, durability);
        assert_eq!(
            w.isDependencyTreeStatic(),
            static_tree,
            "{scope:?} {durability:?}"
        );
        assert_eq!(w.isDependencyTreeDurable(), durable_tree);
    }
}
#[test]
fn static_tree_checks_every_dependency_collection() {
    for edge in EDGES {
        let owner = wrapper("owner", Scope::DEFAULT, None);
        attach(&owner, edge, 0, wrapper("static", Scope::DEFAULT, None));
        assert!(owner.isDependencyTreeStatic(), "{edge:?}");
        attach(&owner, edge, 1, wrapper("request", Scope::REQUEST, None));
        assert!(!owner.isDependencyTreeStatic(), "{edge:?}");
    }
    for request_edge in EDGES {
        let owner = wrapper("mixed", Scope::DEFAULT, None);
        for edge in EDGES {
            let scope = if edge == request_edge {
                Scope::REQUEST
            } else {
                Scope::DEFAULT
            };
            attach(&owner, edge, 0, wrapper("dependency", scope, None));
        }
        assert!(!owner.isDependencyTreeStatic(), "{request_edge:?}");
    }
}
#[test]
fn durable_dependency_collection_matrix() {
    for edge in EDGES {
        // Static root: every reachable request boundary must be durable.
        for (children, expected) in [
            (vec![(Scope::DEFAULT, None), (Scope::DEFAULT, None)], false),
            (vec![(Scope::DEFAULT, None), (Scope::REQUEST, None)], false),
            (
                vec![(Scope::DEFAULT, None), (Scope::REQUEST, Some(true))],
                true,
            ),
            (
                vec![
                    (Scope::DEFAULT, None),
                    (Scope::REQUEST, Some(true)),
                    (Scope::REQUEST, Some(false)),
                ],
                false,
            ),
        ] {
            let owner = wrapper("owner", Scope::DEFAULT, None);
            for (i, (scope, durable)) in children.into_iter().enumerate() {
                attach(&owner, edge, i, wrapper("dep", scope, durable));
            }
            assert_eq!(owner.isDependencyTreeDurable(), expected, "{edge:?}");
        }
        // Explicit request roots use their own flag, including durable roots
        // depending on non-durable providers; this is upstream's boundary rule.
        for (root_durable, child_scope, child_durable) in [
            (false, Scope::DEFAULT, None),
            (true, Scope::DEFAULT, None),
            (false, Scope::REQUEST, Some(true)),
            (true, Scope::REQUEST, None),
        ] {
            let owner = wrapper("request root", Scope::REQUEST, Some(root_durable));
            attach(
                &owner,
                edge,
                0,
                wrapper("child", child_scope, child_durable),
            );
            assert_eq!(owner.isDependencyTreeDurable(), root_durable, "{edge:?}");
        }
    }
}
#[test]
fn durable_mixed_collections_reject_any_nondurable_boundary() {
    for scopes in [
        [Some(false), Some(false), Some(true)],
        [Some(false), Some(true), Some(true)],
        [Some(false), Some(true), None],
        [None, Some(true), Some(false)],
        [Some(true), None, Some(false)],
    ] {
        let owner = wrapper("mixed", Scope::DEFAULT, None);
        for (edge, flag) in EDGES.into_iter().zip(scopes) {
            if let Some(flag) = flag {
                attach(
                    &owner,
                    edge,
                    0,
                    wrapper("request", Scope::REQUEST, Some(flag)),
                );
            }
        }
        assert!(!owner.isDependencyTreeDurable());
    }
}
#[test]
fn cycles_with_late_request_dependency_are_not_static() {
    for durability in [None, Some(false), Some(true)] {
        let a = wrapper("a", Scope::DEFAULT, None);
        let b = wrapper("b", Scope::DEFAULT, None);
        let c = wrapper("c", Scope::DEFAULT, None);
        a.addCtorMetadata(0, b.clone());
        b.addCtorMetadata(0, c.clone());
        c.addCtorMetadata(0, a.clone());
        for node in [&a, &b, &c] {
            assert!(node.isDependencyTreeStatic());
            assert!(!node.isDependencyTreeDurable());
        }
        a.addCtorMetadata(1, wrapper("request", Scope::REQUEST, durability));
        for node in [&a, &b, &c] {
            assert!(!node.isDependencyTreeStatic());
            assert_eq!(node.isDependencyTreeDurable(), durability == Some(true));
        }
    }
}
#[test]
fn graph_introspection_observes_transitive_replacements() {
    let root = wrapper("root", Scope::DEFAULT, None);
    let mid = wrapper("middle", Scope::DEFAULT, None);
    let leaf = wrapper("leaf", Scope::DEFAULT, None);
    root.addCtorMetadata(0, mid.clone());
    mid.addCtorMetadata(0, leaf.clone());
    assert!(root.isDependencyTreeStatic());
    leaf.addCtorMetadata(0, wrapper("durable", Scope::REQUEST, Some(true)));
    assert!(!root.isDependencyTreeStatic());
    assert!(root.isDependencyTreeDurable());
    leaf.addCtorMetadata(0, wrapper("nondurable", Scope::REQUEST, None));
    assert!(!root.isDependencyTreeDurable());
    leaf.addCtorMetadata(0, wrapper("static", Scope::DEFAULT, None));
    assert!(root.isDependencyTreeStatic());
    assert!(!root.isDependencyTreeDurable());
}
#[test]
fn graph_introspection_observes_previously_skipped_branch() {
    let root = wrapper("root", Scope::DEFAULT, None);
    let first = wrapper("first", Scope::DEFAULT, None);
    let second = wrapper("second", Scope::DEFAULT, None);
    first.addCtorMetadata(0, wrapper("r", Scope::REQUEST, None));
    root.addCtorMetadata(0, first.clone());
    root.addCtorMetadata(1, second.clone());
    assert!(!root.isDependencyTreeStatic());
    assert!(!root.isDependencyTreeDurable());
    second.addCtorMetadata(0, wrapper("static", Scope::DEFAULT, None));
    assert!(second.isDependencyTreeStatic());
    assert!(!root.isDependencyTreeStatic());
    second.addCtorMetadata(1, wrapper("new request", Scope::REQUEST, None));
    assert!(!second.isDependencyTreeStatic());
    second.removeCtorMetadata(1);
    second.addCtorMetadata(0, wrapper("durable", Scope::REQUEST, Some(true)));
    first.removeCtorMetadata(0);
    assert!(!root.isDependencyTreeStatic());
    assert!(root.isDependencyTreeDurable());
    second.addCtorMetadata(0, wrapper("nondurable", Scope::REQUEST, None));
    assert!(!root.isDependencyTreeDurable());
    second.removeCtorMetadata(0);
    assert!(root.isDependencyTreeStatic());
}
#[test]
fn deep_graph_scope_and_detach_are_iterative() {
    // Keep all Arc owners alive; this tests traversal, not recursive destruction
    // of a long chain of user-owned objects.
    let nodes = (0..4096)
        .map(|i| wrapper(&format!("node-{i}"), Scope::DEFAULT, None))
        .collect::<Vec<_>>();
    for pair in nodes.windows(2) {
        pair[0].addCtorMetadata(0, pair[1].clone());
    }
    let root = &nodes[0];
    let leaf = nodes.last().unwrap();
    let request = wrapper("request", Scope::REQUEST, Some(true));
    let transient = wrapper("transient", Scope::TRANSIENT, None);
    leaf.addCtorMetadata(0, request.clone());
    leaf.addCtorMetadata(1, transient.clone());
    let context = ContextId::new();
    transient.getInstanceByInquirerId(&context, &root.runtime_inquirer_id());
    let root_clone = root.clone();
    thread::Builder::new()
        .stack_size(128 * 1024)
        .spawn(move || {
            assert!(!root_clone.isDependencyTreeStatic());
            assert!(root_clone.isDependencyTreeDurable());
            root_clone.detachFromDependencies();
        })
        .unwrap()
        .join()
        .unwrap();
    assert!(
        transient
            .getExistingInstancesByContextId(&context)
            .is_empty()
    );
    leaf.removeCtorMetadata(0);
    assert!(root.isDependencyTreeStatic());
}
#[test]
fn concurrent_graph_reads_keep_scope_results_and_contexts_separate() {
    let root = wrapper("root", Scope::DEFAULT, None);
    let request = wrapper("request", Scope::REQUEST, Some(true));
    root.addCtorMetadata(0, request.clone());
    thread::scope(|s| {
        for i in 0..8u32 {
            let root = &root;
            s.spawn(move || {
                let context = ContextId::new();
                root.setInstanceByContextId(
                    &context,
                    InstancePerContext {
                        instance: Some(Arc::new(i)),
                        isResolved: true,
                        ..Default::default()
                    },
                    None,
                );
                for _ in 0..200 {
                    assert!(!root.isDependencyTreeStatic());
                    assert!(root.isDependencyTreeDurable());
                    let host = root.getInstanceByContextId(&context, None);
                    assert_eq!(
                        *host
                            .lock()
                            .unwrap()
                            .instance
                            .clone()
                            .unwrap()
                            .downcast::<u32>()
                            .unwrap(),
                        i
                    );
                }
            });
        }
    });
}
#[test]
fn scope_predicates_match_upstream_context_and_inquirer_cases() {
    let t = wrapper("transient", Scope::TRANSIENT, None);
    let s = wrapper("static", Scope::DEFAULT, None);
    let r = wrapper("request", Scope::REQUEST, None);
    let c = ContextId::new();
    assert!(r.isInRequestScope(&c, None));
    assert!(!r.isInRequestScope(&STATIC_CONTEXT, None));
    assert!(!t.isInRequestScope(&c, None));
    assert!(t.isLazyTransient(&c, Some(&r)));
    assert!(!t.isLazyTransient(&c, Some(&s)));
    assert!(!r.isLazyTransient(&STATIC_CONTEXT, Some(&t)));
    assert!(s.isStatic(&STATIC_CONTEXT, Some(&s), None));
    assert!(!r.isStatic(&c, Some(&s), None));
    assert!(!t.isStatic(&STATIC_CONTEXT, Some(&r), None));
    assert!(s.isExplicitlyRequested(&c, Some(&s)));
    assert!(s.isExplicitlyRequested(&c, Some(&t)));
    assert!(!s.isExplicitlyRequested(&STATIC_CONTEXT, None));
    let nested = wrapper("nested", Scope::TRANSIENT, None);
    assert!(t.isStatic(&STATIC_CONTEXT, Some(&nested), Some(&s)));
    assert!(!t.isStatic(&STATIC_CONTEXT, Some(&nested), Some(&t)));
    assert!(t.isStatic(&STATIC_CONTEXT, Some(&nested), None));
    nested.attachRootInquirer(t.clone());
    assert!(t.isStatic(&STATIC_CONTEXT, Some(&nested), Some(&s)));
    assert!(t.isStatic(&STATIC_CONTEXT, Some(&nested), None));
}
#[test]
fn attached_root_inquirer_is_transient_only_and_inherits_root() {
    let root = wrapper("root", Scope::DEFAULT, None);
    let mid = wrapper("middle", Scope::TRANSIENT, None);
    let leaf = wrapper("leaf", Scope::TRANSIENT, None);
    root.attachRootInquirer(mid.clone());
    assert!(root.getRootInquirer().is_none());
    mid.attachRootInquirer(root.clone());
    assert!(Arc::ptr_eq(&mid.getRootInquirer().unwrap(), &root));
    leaf.attachRootInquirer(mid.clone());
    assert!(Arc::ptr_eq(&leaf.getRootInquirer().unwrap(), &root));
    leaf.attachRootInquirer(leaf.clone());
    assert!(Arc::ptr_eq(&leaf.getRootInquirer().unwrap(), &root));
}
#[test]
fn property_metadata_replacement_preserves_other_keys_and_order() {
    let owner = wrapper("owner", Scope::DEFAULT, None);
    let first = wrapper("first", Scope::DEFAULT, None);
    let second = wrapper("second", Scope::DEFAULT, None);
    let other = wrapper("other", Scope::DEFAULT, None);
    owner.addPropertiesMetadata("key1", first);
    owner.addPropertiesMetadata("key2", other.clone());
    owner.addPropertiesMetadata("key1", second.clone());
    let properties = owner.getPropertiesMetadata();
    assert_eq!(
        properties
            .iter()
            .map(|p| p.key.as_str())
            .collect::<Vec<_>>(),
        ["key1", "key2"]
    );
    assert!(Arc::ptr_eq(&properties[0].wrapper, &second));
    assert!(Arc::ptr_eq(&properties[1].wrapper, &other));
    owner.addEnhancerMetadata(second.clone());
    assert!(Arc::ptr_eq(&owner.getEnhancersMetadata()[0], &second));
}
#[test]
fn context_set_remove_and_empty_inquirer_match_native_contract() {
    let w = wrapper("transient", Scope::TRANSIENT, None);
    let c = ContextId::new();
    let val = || InstancePerContext {
        instance: Some(Arc::new(7u32)),
        isResolved: true,
        ..Default::default()
    };
    w.setInstanceByContextId(&c, val(), Some("a"));
    assert!(Arc::ptr_eq(
        &w.getInstanceByInquirerId(&c, "a"),
        &w.getInstanceByContextId(&c, Some("a"))
    ));
    assert!(
        w.getInstanceByInquirerId(&c, "a")
            .lock()
            .unwrap()
            .isResolved
    );
    w.removeInstanceByContextId(&c, Some("a"));
    assert!(w.getExistingInstancesByContextId(&c).is_empty());
    assert!(
        !w.getInstanceByInquirerId(&c, "a")
            .lock()
            .unwrap()
            .isResolved
    );
    w.setInstanceByContextId(&c, val(), Some(""));
    assert!(Arc::ptr_eq(
        &w.getInstanceByContextId(&c, None),
        &w.getInstanceByContextId(&c, Some(""))
    ));
    w.removeInstanceByContextId(&c, Some(""));
    w.removeInstanceByInquirerId(&c, "nonexistent");
    assert_eq!(w.getExistingInstancesByContextId(&c).len(), 1);
    let req = wrapper("request", Scope::REQUEST, None);
    req.setInstanceByContextId(&c, val(), None);
    req.removeInstanceByContextId(&c, None);
    assert!(req.getExistingInstancesByContextId(&c).is_empty());
    assert!(
        !req.getInstanceByContextId(&c, None)
            .lock()
            .unwrap()
            .isResolved
    );
}
#[test]
fn instance_initialization_and_static_clone_preserve_value_identity() {
    let mut m = InstanceWrapperMetadata::new(InjectionToken::named("token"), "name");
    m.hostName = "module".into();
    m.id = Some("id".into());
    let value: Instance = Arc::new(9u32);
    m.instance = InstancePerContext {
        instance: Some(value.clone()),
        isResolved: true,
        ..Default::default()
    };
    let w = InstanceWrapper::new(m.clone());
    assert_eq!(w.name, "name");
    assert_eq!(w.token, InjectionToken::named("token"));
    assert_eq!(w.id(), "id");
    assert_eq!(w.host_name(), "module");
    assert_eq!(w.scope(), Scope::DEFAULT);
    assert!(
        w.getInstanceByContextId(&STATIC_CONTEXT, None)
            .lock()
            .unwrap()
            .isResolved
    );
    assert!(Arc::ptr_eq(&w.instance().unwrap(), &value));
    let ctx = ContextId::new();
    assert!(Arc::ptr_eq(
        &w.cloneStaticInstance(&ctx),
        &w.getInstanceByContextId(&STATIC_CONTEXT, None)
    ));
    m.scope = Scope::REQUEST;
    let req = InstanceWrapper::new(m);
    assert!(
        req.cloneStaticInstance(&ctx)
            .lock()
            .unwrap()
            .instance
            .is_none()
    );
    w.set_instance(value.clone());
    assert!(Arc::ptr_eq(&w.instance().unwrap(), &value));
}
fn class_meta<T: 'static>(prototype: Option<PrototypeFactory>) -> Metatype {
    Metatype::Class {
        type_id: std::any::TypeId::of::<T>(),
        prototype,
    }
}
#[test]
fn metatype_and_factory_flags_match_provider_shapes() {
    let w = wrapper("value", Scope::DEFAULT, None);
    assert!(w.isNotMetatype());
    assert!(!w.isFactory());
    assert!(!w.isTransient());
    assert!(!w.id().is_empty());
    w.mergeWith(Provider::Class {
        metatype: class_meta::<u32>(None),
        scope: Scope::TRANSIENT,
        durable: None,
    });
    assert!(!w.isNotMetatype());
    assert!(!w.isFactory());
    assert!(w.isTransient());
    assert_eq!(w.class_ref(), Some(std::any::TypeId::of::<u32>()));
    w.mergeWith(Provider::Factory { inject: vec![] });
    assert!(w.isFactory());
    assert!(w.isNotMetatype());
}
#[test]
fn merge_class_resets_value_factory_scope_and_durability() {
    let mut m = InstanceWrapperMetadata::new(InjectionToken::named("alias"), "alias");
    m.isAlias = true;
    m.inject = Some(vec![InjectionToken::named("old")]);
    m.instance = InstancePerContext {
        instance: Some(Arc::new(8u32)),
        isResolved: true,
        isPending: true,
        ..Default::default()
    };
    let w = InstanceWrapper::new(m);
    assert!(w.isDependencyTreeStatic());
    w.mergeWith(Provider::Class {
        metatype: class_meta::<u64>(None),
        scope: Scope::REQUEST,
        durable: Some(true),
    });
    assert!(!w.isAlias());
    assert!(w.inject().is_none());
    assert_eq!(w.class_ref(), Some(std::any::TypeId::of::<u64>()));
    assert_eq!(w.scope(), Scope::REQUEST);
    assert_eq!(w.durable(), Some(true));
    assert!(!w.isDependencyTreeStatic());
    assert!(w.isDependencyTreeDurable());
    let host = w.getInstanceByContextId(&STATIC_CONTEXT, None);
    let slot = host.lock().unwrap();
    assert!(slot.instance.is_none() && !slot.isResolved && !slot.isPending);
    drop(slot);
    w.mergeWith(Provider::Class {
        metatype: class_meta::<u32>(None),
        scope: Scope::DEFAULT,
        durable: None,
    });
    assert_eq!(w.scope(), Scope::DEFAULT);
    assert!(w.isDependencyTreeStatic());
    w.mergeWith(Provider::Class {
        metatype: class_meta::<u32>(None),
        scope: Scope::TRANSIENT,
        durable: None,
    });
    assert!(w.isTransient());
    assert!(
        !w.getInstanceByContextId(&STATIC_CONTEXT, Some("consumer"))
            .lock()
            .unwrap()
            .isResolved
    );
}
#[test]
fn merge_factory_and_value_reset_injection_and_resolution() {
    let w = wrapper("wrapper", Scope::REQUEST, None);
    for inject in [
        vec![InjectionToken::named("one"), InjectionToken::named("two")],
        vec![],
    ] {
        w.mergeWith(Provider::Value(Arc::new(42u32)));
        assert!(w.isNotMetatype());
        assert!(!w.isFactory());
        assert!(w.inject().is_none());
        assert_eq!(w.scope(), Scope::DEFAULT);
        assert_eq!(*w.instance().unwrap().downcast::<u32>().unwrap(), 42);
        assert!(
            w.getInstanceByContextId(&STATIC_CONTEXT, None)
                .lock()
                .unwrap()
                .isResolved
        );
        w.mergeWith(Provider::Factory {
            inject: inject.clone(),
        });
        assert!(w.isFactory());
        assert_eq!(w.inject(), Some(inject));
        let h = w.getInstanceByContextId(&STATIC_CONTEXT, None);
        let slot = h.lock().unwrap();
        assert!(slot.instance.is_none() && !slot.isResolved && !slot.isPending);
    }
}
#[test]
fn safe_native_prototype_contract_and_transient_constructor_filter() {
    struct Prototype;
    let mut m = InstanceWrapperMetadata::new(InjectionToken::of::<Prototype>(), "prototype");
    m.metatype = Some(class_meta::<Prototype>(Some(Arc::new(|| {
        Arc::new(Prototype)
    }))));
    let w = InstanceWrapper::new(m.clone());
    assert!(
        w.createPrototype(&STATIC_CONTEXT)
            .unwrap()
            .is::<Prototype>()
    );
    w.setInstanceByContextId(
        &STATIC_CONTEXT,
        InstancePerContext {
            instance: Some(Arc::new(Prototype)),
            isResolved: true,
            ..Default::default()
        },
        None,
    );
    assert!(w.createPrototype(&STATIC_CONTEXT).is_none());
    assert!(w.getStaticTransientInstances().is_empty());
    m.scope = Scope::TRANSIENT;
    let t = InstanceWrapper::new(m);
    let c = ContextId::new();
    let clone = t.cloneTransientInstance(&c, "consumer");
    assert!(
        clone
            .lock()
            .unwrap()
            .instance
            .as_ref()
            .unwrap()
            .is::<Prototype>()
    );
    assert!(!clone.lock().unwrap().isResolved);
    t.setInstanceByInquirerId(
        &STATIC_CONTEXT,
        "prototype only",
        InstancePerContext {
            instance: Some(Arc::new(Prototype)),
            isResolved: true,
            isConstructorCalled: false,
            ..Default::default()
        },
    );
    assert!(t.getStaticTransientInstances().is_empty());
    t.setInstanceByInquirerId(
        &STATIC_CONTEXT,
        "constructed",
        InstancePerContext {
            instance: Some(Arc::new(Prototype)),
            isResolved: true,
            isConstructorCalled: true,
            ..Default::default()
        },
    );
    assert_eq!(t.getStaticTransientInstances().len(), 1);
    t.mergeWith(Provider::Factory { inject: vec![] });
    assert!(t.createPrototype(&STATIC_CONTEXT).is_none());
}
#[test]
fn discarded_concurrent_prototype_can_reenter_cache() {
    use std::sync::{Barrier, OnceLock, Weak, mpsc};
    struct Reenter {
        owner: Weak<InstanceWrapper>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Reenter {
        fn drop(&mut self) {
            if let Some(w) = self.owner.upgrade() {
                let _ = w.getExistingInstancesByContextId(&STATIC_CONTEXT);
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    let owner = Arc::new(OnceLock::<Weak<InstanceWrapper>>::new());
    let ready = Arc::new(Barrier::new(2));
    let drops = Arc::new(AtomicUsize::new(0));
    let (owner_copy, ready_copy, drops_copy) = (owner.clone(), ready.clone(), drops.clone());
    let mut m = InstanceWrapperMetadata::new(InjectionToken::of::<Reenter>(), "probe");
    m.scope = Scope::TRANSIENT;
    m.metatype = Some(class_meta::<Reenter>(Some(Arc::new(move || {
        ready_copy.wait();
        Arc::new(Reenter {
            owner: owner_copy.get().unwrap().clone(),
            drops: drops_copy.clone(),
        })
    }))));
    let w = InstanceWrapper::new(m);
    owner.set(Arc::downgrade(&w)).ok().unwrap();
    let (tx, rx) = mpsc::channel();
    let mut workers = vec![];
    for _ in 0..2 {
        let (tx, w) = (tx.clone(), w.clone());
        workers.push(thread::spawn(move || {
            tx.send(w.getInstanceByInquirerId(&STATIC_CONTEXT, "consumer"))
                .unwrap()
        }));
    }
    let a = rx
        .recv_timeout(std::time::Duration::from_secs(3))
        .expect("cache publication deadlocked");
    let b = rx
        .recv_timeout(std::time::Duration::from_secs(3))
        .expect("losing prototype destructor deadlocked");
    for worker in workers {
        worker.join().unwrap();
    }
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
#[test]
fn context_payload_replacement_can_reenter_context() {
    use std::sync::mpsc;
    struct Reenter(ContextId, Arc<AtomicUsize>);
    impl Drop for Reenter {
        fn drop(&mut self) {
            assert!(self.0.payload().is_none());
            self.1.fetch_add(1, Ordering::SeqCst);
        }
    }
    let context = ContextId::new();
    let drops = Arc::new(AtomicUsize::new(0));
    context.set_payload(Some(Arc::new(Reenter(context.clone(), drops.clone()))));
    let (tx, rx) = mpsc::channel();
    let worker = thread::spawn(move || {
        context.set_payload(None);
        tx.send(()).unwrap();
    });
    rx.recv_timeout(std::time::Duration::from_secs(3))
        .expect("payload destructor deadlocked");
    worker.join().unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn two_node_cycle_respects_request_scope_boundary() {
    for durability in [None, Some(true)] {
        let a = wrapper("a", Scope::DEFAULT, None);
        let b = wrapper("b", Scope::REQUEST, durability);
        a.addCtorMetadata(0, b.clone());
        b.addCtorMetadata(0, a.clone());
        assert!(!a.isDependencyTreeStatic());
        assert!(!b.isDependencyTreeStatic());
        assert_eq!(a.isDependencyTreeDurable(), durability == Some(true));
        assert_eq!(b.isDependencyTreeDurable(), durability == Some(true));
    }
    let a = wrapper("a", Scope::DEFAULT, None);
    let b = wrapper("b", Scope::DEFAULT, None);
    a.addCtorMetadata(0, b.clone());
    b.addCtorMetadata(0, a.clone());
    assert!(a.isDependencyTreeStatic() && b.isDependencyTreeStatic());
    assert!(!a.isDependencyTreeDurable() && !b.isDependencyTreeDurable());
    a.addCtorMetadata(1, wrapper("request", Scope::REQUEST, None));
    b.addCtorMetadata(1, wrapper("durable", Scope::REQUEST, Some(true)));
    assert!(!a.isDependencyTreeStatic() && !b.isDependencyTreeStatic());
    assert!(!a.isDependencyTreeDurable() && !b.isDependencyTreeDurable());
}
#[test]
fn durable_recomputation_after_adding_and_replacing_dependencies() {
    let root = wrapper("root", Scope::DEFAULT, None);
    let dependency = wrapper("dep", Scope::DEFAULT, None);
    let old = wrapper("old", Scope::DEFAULT, None);
    let nested = wrapper("nested", Scope::DEFAULT, None);
    dependency.addCtorMetadata(0, old.clone());
    dependency.addCtorMetadata(0, nested.clone());
    root.addCtorMetadata(0, dependency.clone());
    root.addCtorMetadata(1, wrapper("durable", Scope::REQUEST, Some(true)));
    assert!(root.isDependencyTreeDurable());
    old.addCtorMetadata(0, wrapper("request", Scope::REQUEST, None));
    assert!(!old.isDependencyTreeStatic());
    assert!(root.isDependencyTreeDurable());
    nested.addCtorMetadata(0, wrapper("request", Scope::REQUEST, None));
    assert!(!root.isDependencyTreeDurable());
    nested.removeCtorMetadata(0);
    assert!(root.isDependencyTreeDurable());
    dependency.addCtorMetadata(1, wrapper("request", Scope::REQUEST, None));
    assert!(!root.isDependencyTreeDurable());
}
#[test]
fn durable_mixed_upstream_shapes() {
    // Explicitly exercise combinations of static, durable, and non-durable
    // wrappers in each of the three metadata collections.
    use Scope::{DEFAULT, REQUEST};
    type Dep = (Edge, Scope, Option<bool>);
    let cases: Vec<Vec<Dep>> = vec![
        vec![
            (Edge::Constructor, REQUEST, None),
            (Edge::Constructor, DEFAULT, None),
            (Edge::Property, DEFAULT, None),
            (Edge::Enhancer, DEFAULT, None),
        ],
        vec![
            (Edge::Constructor, REQUEST, None),
            (Edge::Constructor, DEFAULT, None),
            (Edge::Property, REQUEST, None),
            (Edge::Enhancer, DEFAULT, None),
        ],
        vec![
            (Edge::Constructor, REQUEST, None),
            (Edge::Constructor, DEFAULT, None),
            (Edge::Property, DEFAULT, None),
            (Edge::Property, REQUEST, Some(true)),
        ],
        vec![
            (Edge::Property, DEFAULT, None),
            (Edge::Property, REQUEST, Some(true)),
            (Edge::Enhancer, REQUEST, None),
        ],
        vec![
            (Edge::Constructor, REQUEST, Some(true)),
            (Edge::Enhancer, REQUEST, None),
        ],
    ];
    for case in cases {
        let owner = wrapper("mixed", DEFAULT, None);
        for (i, (edge, scope, durable)) in case.into_iter().enumerate() {
            attach(&owner, edge, i, wrapper("dep", scope, durable));
        }
        assert!(!owner.isDependencyTreeDurable());
    }
}

#[test]
fn metadata_initialization_and_class_ref_registration() {
    use crate::helpers::class_ref_registry::{getClassRef, registerClassRef};
    use std::any::TypeId;
    struct Host;
    struct OtherHost;
    struct Mixin;
    let value: Instance = Arc::new(Host);
    registerClassRef(TypeId::of::<Host>(), TypeId::of::<Mixin>());
    assert_eq!(getClassRef(&value), TypeId::of::<Mixin>());
    let mut metadata = InstanceWrapperMetadata::new(InjectionToken::of::<Host>(), "test");
    metadata.metatype = Some(class_meta::<Host>(None));
    metadata.scope = Scope::REQUEST;
    metadata.durable = Some(true);
    metadata.hostName = "HostModule".into();
    metadata.id = Some("host-id".into());
    metadata.instance.instance = Some(value.clone());
    metadata.instance.isResolved = true;
    let w = InstanceWrapper::new(metadata);
    assert_eq!(w.name, "test");
    assert_eq!(w.token, InjectionToken::of::<Host>());
    assert_eq!(w.id(), "host-id");
    assert_eq!(w.host_name(), "HostModule");
    assert_eq!(w.scope(), Scope::REQUEST);
    assert_eq!(w.durable(), Some(true));
    assert_eq!(w.class_ref(), Some(TypeId::of::<Host>()));
    assert!(
        matches!(w.metatype(), Some(Metatype::Class { type_id, .. }) if type_id == TypeId::of::<Host>())
    );
    assert_eq!(getClassRef(&value), TypeId::of::<Host>());
    assert!(Arc::ptr_eq(&w.instance().unwrap(), &value));
    let other: Instance = Arc::new(OtherHost);
    registerClassRef(TypeId::of::<OtherHost>(), TypeId::of::<Mixin>());
    w.mergeWith(Provider::Class {
        metatype: class_meta::<OtherHost>(None),
        scope: Scope::DEFAULT,
        durable: None,
    });
    assert_eq!(getClassRef(&other), TypeId::of::<OtherHost>());
    assert_eq!(w.class_ref(), Some(TypeId::of::<OtherHost>()));
    assert!(w.instance().is_none());
}

#[test]
fn explicit_absent_value_is_resolved_and_not_an_uninitialized_slot() {
    let w = wrapper("optional-value", Scope::REQUEST, None);
    let absent: Instance = Arc::new(None::<u32>);
    w.mergeWith(Provider::Value(absent.clone()));
    let h = w.getInstanceByContextId(&STATIC_CONTEXT, None);
    let slot = h.lock().unwrap();
    assert!(slot.isResolved);
    assert!(!slot.isPending);
    assert!(Arc::ptr_eq(slot.instance.as_ref().unwrap(), &absent));
    assert_eq!(
        *slot
            .instance
            .clone()
            .unwrap()
            .downcast::<Option<u32>>()
            .unwrap(),
        None
    );
    assert!(w.isNotMetatype());
    assert!(!w.isFactory());
    assert_eq!(w.inject(), None);
    assert_eq!(w.scope(), Scope::DEFAULT);
    assert!(w.metatype().is_none());
    drop(slot);
    assert!(Arc::ptr_eq(
        &h,
        &w.getInstanceByContextId(&ContextId::new(), None)
    ));
    let unresolved = wrapper("not-resolved", Scope::DEFAULT, None);
    let h2 = unresolved.getInstanceByContextId(&STATIC_CONTEXT, None);
    let slot = h2.lock().unwrap();
    assert!(!slot.isResolved);
    assert!(slot.instance.is_none());
}

#[test]
fn callable_override_preserves_native_factory_identity_and_removes_stale_constructor() {
    use crate::unit_tests::support::executor::block_on;
    let w = wrapper("replaceable", Scope::DEFAULT, None);
    let old = NativeConstructor::sync(vec![], |_| Ok(Arc::new(1u32)));
    w.set_native_constructor(old.clone());
    w.set_lifecycle(crate::hooks::NativeLifecycle {
        onModuleInit: Some(Arc::new(|_, _| Box::pin(async { Ok(()) }))),
        ..Default::default()
    });
    w.setInstanceByContextId(
        &STATIC_CONTEXT,
        InstancePerContext {
            instance: Some(Arc::new(1u32)),
            isResolved: true,
            isPending: true,
            ..Default::default()
        },
        None,
    );
    let dep = InjectionToken::named("value");
    let new = NativeConstructor::sync(vec![DependencySpec::required(dep.clone())], |args| {
        let n = args[0].clone().unwrap().downcast::<u32>().unwrap();
        Ok(Arc::new(*n + 2))
    });
    w.mergeWith(
        ProviderOverride::from(Provider::Factory {
            inject: vec![dep.clone()],
        })
        .with_constructor(new.clone()),
    );
    assert!(w.isFactory());
    assert!(matches!(w.metatype(), Some(Metatype::Factory)));
    assert_eq!(w.inject(), Some(vec![dep.clone()]));
    assert!(w.lifecycle().onModuleInit.is_none());
    let ctor = w.native_constructor().unwrap();
    assert!(Arc::ptr_eq(&ctor.factory, &new.factory));
    assert!(!Arc::ptr_eq(&ctor.factory, &old.factory));
    assert_eq!(ctor.dependencies[0].token, dep);
    let result = block_on((ctor.factory)(vec![Some(Arc::new(40u32))])).unwrap();
    assert_eq!(*result.downcast::<u32>().unwrap(), 42);
    let h = w.getInstanceByContextId(&STATIC_CONTEXT, None);
    let slot = h.lock().unwrap();
    assert!(slot.instance.is_none() && !slot.isPending && !slot.isResolved);
    drop(slot);
    let no_deps = NativeConstructor::sync(vec![], |_| Ok(Arc::new(99u32)));
    w.mergeWith(
        ProviderOverride::from(Provider::Factory { inject: vec![] })
            .with_constructor(no_deps.clone()),
    );
    assert_eq!(w.inject(), Some(vec![]));
    assert!(Arc::ptr_eq(
        &w.native_constructor().unwrap().factory,
        &no_deps.factory
    ));
    assert_eq!(
        *block_on((w.native_constructor().unwrap().factory)(vec![]))
            .unwrap()
            .downcast::<u32>()
            .unwrap(),
        99
    );
    w.mergeWith(Provider::Factory { inject: vec![] });
    assert!(w.native_constructor().is_none());
    w.set_native_constructor(old);
    let value: Instance = Arc::new(8u32);
    w.mergeWith(Provider::Value(value.clone()));
    assert!(w.native_constructor().is_none());
    assert!(Arc::ptr_eq(&w.instance().unwrap(), &value));
    assert!(w.isNotMetatype() && !w.isFactory());
    assert_eq!(w.inject(), None);
}

#[test]
fn native_override_flows_through_container_and_injector() {
    use crate::injector::{
        container::NestContainer, injector::Injector, module::ProviderRegistration,
    };
    use crate::interfaces::{ModuleDefinition, ModuleMetadata, NativeProvider};
    use crate::unit_tests::support::executor::block_on;
    #[derive(Default)]
    struct Root;
    struct First;
    struct Second(u32);
    let token = InjectionToken::named("override");
    let class = |meta| Provider::Class {
        metatype: meta,
        scope: Scope::DEFAULT,
        durable: None,
    };
    let original_calls = Arc::new(AtomicUsize::new(0));
    let old_calls = original_calls.clone();
    let original = NativeProvider::new(ProviderRegistration::custom(
        token.clone(),
        "override",
        class(class_meta::<First>(None)),
    ))
    .with_constructor(NativeConstructor::sync(vec![], move |_| {
        old_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(First))
    }));
    let c = Arc::new(NestContainer::default());
    let m = block_on(c.addModule(&ModuleDefinition::static_module(
        ModuleMetadata::new::<Root>("Root"),
    )))
    .unwrap()
    .moduleRef;
    c.addProvider(original, &m.token()).unwrap();
    let replacement = NativeProvider::new(ProviderRegistration::custom(
        token.clone(),
        "override",
        class(class_meta::<Second>(None)),
    ))
    .with_constructor(NativeConstructor::sync(vec![], |_| {
        Ok(Arc::new(Second(42)))
    }));
    c.replace(&token, replacement, true);
    let w = m.getProviderByKey(&token).unwrap();
    assert_eq!(w.class_ref(), Some(std::any::TypeId::of::<Second>()));
    let i = Injector::new(c);
    let got = block_on(i.loadPerContext(&w, &m, &STATIC_CONTEXT))
        .unwrap()
        .downcast::<Second>()
        .unwrap();
    assert_eq!(got.0, 42);
    assert_eq!(original_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn explicit_clone_replaces_host_while_get_preserves_single_publication() {
    struct Placeholder;
    let mut metadata =
        InstanceWrapperMetadata::new(InjectionToken::of::<Placeholder>(), "placeholder");
    metadata.metatype = Some(class_meta::<Placeholder>(Some(Arc::new(|| {
        Arc::new(Placeholder)
    }))));
    metadata.scope = Scope::REQUEST;
    let r = InstanceWrapper::new(metadata.clone());
    let c = ContextId::new();
    let first = r.getInstanceByContextId(&c, None);
    first.lock().unwrap().isResolved = true;
    let second = r.cloneStaticInstance(&c);
    assert!(!Arc::ptr_eq(&first, &second));
    assert!(!second.lock().unwrap().isResolved);
    assert!(Arc::ptr_eq(&second, &r.getInstanceByContextId(&c, None)));
    metadata.scope = Scope::TRANSIENT;
    let t = InstanceWrapper::new(metadata);
    let a = t.cloneTransientInstance(&c, "consumer");
    let b = t.cloneTransientInstance(&c, "consumer");
    assert!(!Arc::ptr_eq(&a, &b));
    let other = t.cloneTransientInstance(&ContextId::new(), "consumer");
    assert!(!Arc::ptr_eq(&b, &other));
    assert!(Arc::ptr_eq(&b, &t.getInstanceByInquirerId(&c, "consumer")));
    let s = wrapper("static", Scope::DEFAULT, None);
    assert!(Arc::ptr_eq(
        &s.cloneStaticInstance(&c),
        &s.cloneStaticInstance(&ContextId::new())
    ));
}

#[test]
fn prototype_requires_a_valid_native_value_of_declared_type() {
    struct Declared;
    let mut metadata = InstanceWrapperMetadata::new(InjectionToken::of::<Declared>(), "declared");
    metadata.metatype = Some(class_meta::<Declared>(None));
    let w = InstanceWrapper::new(metadata.clone());
    assert!(w.createPrototype(&STATIC_CONTEXT).is_none());
    metadata.metatype = Some(class_meta::<Declared>(Some(Arc::new(|| Arc::new(42u32)))));
    metadata.scope = Scope::TRANSIENT;
    let wrong = InstanceWrapper::new(metadata.clone());
    assert!(wrong.createPrototype(&STATIC_CONTEXT).is_none());
    assert!(
        wrong
            .cloneTransientInstance(&ContextId::new(), "consumer")
            .lock()
            .unwrap()
            .instance
            .is_none()
    );
    metadata.metatype = Some(class_meta::<Declared>(Some(Arc::new(|| {
        Arc::new(Declared)
    }))));
    let right = InstanceWrapper::new(metadata);
    assert!(
        right
            .createPrototype(&STATIC_CONTEXT)
            .unwrap()
            .is::<Declared>()
    );
}

#[test]
fn context_cleanup_uses_object_identity_even_with_equal_diagnostic_ids() {
    let first = ContextId::new();
    let mut second = ContextId::new();
    second.id = first.id;
    assert_ne!(first, second);
    let drops = Arc::new(AtomicUsize::new(0));
    struct Resource(Arc<AtomicUsize>);
    impl Drop for Resource {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let w = wrapper("request", Scope::REQUEST, None);
    for context in [&first, &second] {
        w.setInstanceByContextId(
            context,
            InstancePerContext {
                instance: Some(Arc::new(Resource(drops.clone()))),
                isResolved: true,
                ..Default::default()
            },
            None,
        );
    }
    assert!(!Arc::ptr_eq(
        &w.getInstanceByContextId(&first, None),
        &w.getInstanceByContextId(&second, None)
    ));
    drop(w);
    assert_eq!(drops.load(Ordering::SeqCst), 2);
}

#[test]
fn introspection_callback_registry_is_path_local_and_panic_safe() {
    use std::{
        collections::HashSet,
        panic::{AssertUnwindSafe, catch_unwind},
    };
    let owner = wrapper("owner", Scope::DEFAULT, None);
    let dep = wrapper("dep", Scope::DEFAULT, None);
    owner.addCtorMetadata(0, dep.clone());
    owner.addPropertiesMetadata("dep", dep.clone());
    owner.addEnhancerMetadata(dep);
    let mut registry = HashSet::from([u64::MAX]);
    let mut calls = 0;
    assert!(!owner.introspectDepsAttribute(
        &mut |children, path| {
            calls += 1;
            assert_eq!(children.len(), 1);
            assert_eq!(path.len(), 2);
            path.insert(u64::MAX - 1);
            false
        },
        &mut registry
    ));
    assert_eq!(calls, 3);
    assert_eq!(registry, HashSet::from([u64::MAX]));
    assert!(
        catch_unwind(AssertUnwindSafe(
            || owner.introspectDepsAttribute(&mut |_, _| panic!("probe"), &mut registry)
        ))
        .is_err()
    );
    assert_eq!(registry, HashSet::from([u64::MAX]));
    assert!(owner.introspectDepsAttribute(&mut |_, _| true, &mut registry));
}

#[test]
fn uncached_scope_algorithm_matches_independent_reachability_oracle() {
    // Every directed graph on 3 nodes, each with one of 3 scope states.
    // 512 * 27 = 13,824 graphs; 82,944 static/durable assertions.
    fn closure(mut reach: [[bool; 3]; 3]) -> [[bool; 3]; 3] {
        for (i, row) in reach.iter_mut().enumerate() {
            row[i] = true;
        }
        for k in 0..3 {
            let via = reach[k];
            for row in &mut reach {
                if row[k] {
                    for (cell, target) in row.iter_mut().zip(via) {
                        *cell |= target;
                    }
                }
            }
        }
        reach
    }
    for mask in 0u32..512 {
        let edges: [[bool; 3]; 3] =
            std::array::from_fn(|i| std::array::from_fn(|j| mask & (1 << (3 * i + j)) != 0));
        for config in 0u32..27 {
            let states = [config % 3, (config / 3) % 3, config / 9];
            let nodes: [Arc<InstanceWrapper>; 3] = std::array::from_fn(|i| {
                let mut meta = InstanceWrapperMetadata::new(
                    InjectionToken::named(format!("n{i}")),
                    format!("n{i}"),
                );
                meta.id = Some(format!("n{i}"));
                if states[i] != 0 {
                    meta.scope = Scope::REQUEST;
                    meta.durable = Some(states[i] == 1);
                }
                InstanceWrapper::new(meta)
            });
            for (i, row) in edges.iter().enumerate() {
                for (j, edge) in row.iter().enumerate() {
                    if *edge {
                        nodes[i].addCtorMetadata(j, nodes[j].clone());
                    }
                }
            }
            let static_reach = closure(edges);
            let durable_reach = closure(std::array::from_fn(|i| {
                if states[i] == 0 { edges[i] } else { [false; 3] }
            }));
            for i in 0..3 {
                let expected_static = !(0..3).any(|j| static_reach[i][j] && states[j] != 0);
                let expected_durable = (0..3).any(|j| durable_reach[i][j] && states[j] == 1)
                    && !(0..3).any(|j| durable_reach[i][j] && states[j] == 2);
                assert_eq!(
                    nodes[i].isDependencyTreeStatic(),
                    expected_static,
                    "mask={mask} config={config} node={i}"
                );
                assert_eq!(
                    nodes[i].isDependencyTreeDurable(),
                    expected_durable,
                    "mask={mask} config={config} node={i}"
                );
            }
        }
    }
}

#[test]
fn uninspected_ancestor_chain_and_repeated_edge_have_no_stale_scope() {
    let root = wrapper("root", Scope::DEFAULT, None);
    let middle = wrapper("middle", Scope::DEFAULT, None);
    let leaf = wrapper("leaf", Scope::DEFAULT, None);
    root.addCtorMetadata(0, middle.clone());
    middle.addCtorMetadata(0, leaf.clone());
    let request = wrapper("req", Scope::REQUEST, Some(true));
    leaf.addCtorMetadata(0, request.clone());
    assert!(!root.isDependencyTreeStatic());
    assert!(root.isDependencyTreeDurable());
    let slot_count = leaf.getCtorMetadata().len();
    leaf.addCtorMetadata(0, request.clone());
    assert_eq!(leaf.getCtorMetadata().len(), slot_count);
    assert_eq!(request.getDependents().len(), 3);
    assert!(!root.isDependencyTreeStatic());
    assert!(root.isDependencyTreeDurable());
    leaf.addCtorMetadata(0, wrapper("static", Scope::DEFAULT, None));
    assert!(root.isDependencyTreeStatic());
    assert!(!root.isDependencyTreeDurable());
    assert!(request.getDependents().is_empty());
}

#[test]
fn static_transient_access_routes_to_exact_inquirer_slot() {
    let w = wrapper("t", Scope::TRANSIENT, None);
    let a = w.getInstanceByContextId(&STATIC_CONTEXT, Some("a"));
    assert!(Arc::ptr_eq(
        &a,
        &w.getInstanceByInquirerId(&STATIC_CONTEXT, "a")
    ));
    assert!(!Arc::ptr_eq(
        &a,
        &w.getInstanceByContextId(&STATIC_CONTEXT, None)
    ));
    let value: Instance = Arc::new(12u32);
    w.setInstanceByContextId(
        &STATIC_CONTEXT,
        InstancePerContext {
            instance: Some(value.clone()),
            isResolved: true,
            ..Default::default()
        },
        Some("b"),
    );
    let b = w.getInstanceByInquirerId(&STATIC_CONTEXT, "b");
    assert!(Arc::ptr_eq(
        b.lock().unwrap().instance.as_ref().unwrap(),
        &value
    ));
    assert!(Arc::ptr_eq(
        &b,
        &w.getInstanceByContextId(&STATIC_CONTEXT, Some("b"))
    ));
    assert!(a.lock().unwrap().instance.is_none());
}

#[test]
fn context_parent_and_hierarchy_are_explicit_native_metadata() {
    let child = ContextId::new();
    let parent = ContextId::new();
    let token = InjectionToken::named("tenant");
    let info = HostComponentInfo {
        token: token.clone(),
        isTreeDurable: true,
    };
    assert!(child.getParent(&info).is_none());
    let expected = parent.clone();
    child.set_parent_resolver(Some(Arc::new(move |info| {
        assert_eq!(info.token, token);
        assert!(info.isTreeDurable);
        expected.clone()
    })));
    assert_eq!(child.getParent(&info), Some(parent));
    let w = wrapper("tenant", Scope::DEFAULT, None);
    assert_eq!(w.hierarchyLevel(), 0);
    thread::scope(|s| {
        for n in 1..=8 {
            let w = w.clone();
            s.spawn(move || {
                w.set_hierarchyLevel(n);
                assert!((1..=8).contains(&w.hierarchyLevel()));
            });
        }
    });
    w.set_hierarchyLevel(99);
    assert_eq!(w.hierarchyLevel(), 99);
}

#[test]
fn retired_dependency_destructor_can_reenter_metadata_registration() {
    use std::sync::{Weak, mpsc};
    struct Reenter {
        owner: Weak<InstanceWrapper>,
        count: Arc<AtomicUsize>,
    }
    impl Drop for Reenter {
        fn drop(&mut self) {
            if let Some(owner) = self.owner.upgrade() {
                owner.addCtorMetadata(1, wrapper("reentered", Scope::DEFAULT, None));
                self.count.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    let owner = wrapper("owner", Scope::DEFAULT, None);
    let count = Arc::new(AtomicUsize::new(0));
    let dep = wrapper("dep", Scope::DEFAULT, None);
    dep.set_instance(Arc::new(Reenter {
        owner: Arc::downgrade(&owner),
        count: count.clone(),
    }));
    owner.addCtorMetadata(0, dep);
    let (tx, rx) = mpsc::channel();
    let copy = owner.clone();
    let work = thread::spawn(move || {
        copy.addCtorMetadata(0, wrapper("replacement", Scope::DEFAULT, None));
        tx.send(()).unwrap();
    });
    rx.recv_timeout(std::time::Duration::from_secs(3))
        .expect("dependency destructor deadlocked");
    work.join().unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert_eq!(
        owner.getCtorMetadata()[1].as_ref().unwrap().name,
        "reentered"
    );
}

#[test]
fn transient_hosts_follow_registration_order_after_removal() {
    let w = wrapper("ordered", Scope::TRANSIENT, None);
    for ctx in [STATIC_CONTEXT.clone(), ContextId::new()] {
        let mut hosts = Vec::new();
        for name in ["z","a","c","b"] {
            let host = w.getInstanceByInquirerId(&ctx,name);
            host.lock().unwrap().isConstructorCalled = true;
            hosts.push(host);
        }
        w.removeInstanceByContextId(&ctx,Some("a"));
        let live = w.getExistingInstancesByContextId(&ctx);
        let expected = [&hosts[0],&hosts[2],&hosts[3]];
        let actual = if ctx == *STATIC_CONTEXT {
            assert_eq!(live.len(),4);
            assert!(Arc::ptr_eq(&live[0],&w.getInstanceByContextId(&ctx,None)));
            w.getStaticTransientInstances()
        } else { live };
        assert_eq!(actual.len(),3);
        for (actual, expected) in actual.iter().zip(expected) {
            assert!(Arc::ptr_eq(actual, expected));
        }
    }
}

#[test]
fn missing_static_read_is_resolved_empty_and_retry_allocates_once() {
    let w = wrapper("removed", Scope::DEFAULT, None);
    w.removeInstanceByContextId(&STATIC_CONTEXT, None);
    let missing = w.getInstanceByContextId(&STATIC_CONTEXT, None);
    let value = missing.lock().unwrap();
    assert!(value.isResolved && !value.isPending && value.instance.is_none());
    assert!(w.getExistingInstancesByContextId(&STATIC_CONTEXT).is_empty());
    let retry = w.host_for_load(&STATIC_CONTEXT, None);
    assert!(!retry.lock().unwrap().isResolved);
    assert!(Arc::ptr_eq(&retry, &w.getInstanceByContextId(&STATIC_CONTEXT, None)));
}
