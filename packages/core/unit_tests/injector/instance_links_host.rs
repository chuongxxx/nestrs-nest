use crate::injector::instance_links_host::*;
use crate::injector::instance_wrapper::{InjectionToken, Provider};
use crate::injector::module::{Module, ProviderRegistration};
use crate::injector::modules_container::ModulesContainer;
use std::sync::Arc;
#[test]
fn last_strict_each_and_missing() {
    let c = ModulesContainer::new();
    let a = Module::new::<u8>("A");
    let b = Module::new::<u16>("B");
    let t = InjectionToken::named("shared");
    a.addProvider(ProviderRegistration::custom(
        t.clone(),
        "shared",
        Provider::Value(Arc::new(1u32)),
    ));
    b.addProvider(ProviderRegistration::custom(
        t.clone(),
        "shared",
        Provider::Value(Arc::new(2u32)),
    ));
    c.set("a", a.clone());
    c.set("b", b.clone());
    let links = InstanceLinksHost::new(&c);
    match links.get(&t, InstanceLinksHostOptions::default()).unwrap() {
        InstanceLinks::One(l) => assert_eq!(l.moduleId, b.id()),
        _ => panic!("expected one"),
    }
    match links
        .get(
            &t,
            InstanceLinksHostOptions {
                moduleId: Some(a.id()),
                each: false,
            },
        )
        .unwrap()
    {
        InstanceLinks::One(l) => assert_eq!(l.moduleId, a.id()),
        _ => panic!("expected one"),
    }
    match links
        .get(
            &t,
            InstanceLinksHostOptions {
                moduleId: None,
                each: true,
            },
        )
        .unwrap()
    {
        InstanceLinks::Each(l) => assert_eq!(l.len(), 2),
        _ => panic!("expected many"),
    }
    assert!(
        links
            .get(&InjectionToken::named("missing"), Default::default())
            .is_err()
    );
}

fn value(token: InjectionToken, number: u32) -> ProviderRegistration {
    ProviderRegistration::custom(
        token,
        format!("value-{number}"),
        Provider::Value(Arc::new(number)),
    )
}
fn one(host: &InstanceLinksHost, token: &InjectionToken, module: Option<&str>) -> InstanceLink {
    match host
        .get(
            token,
            InstanceLinksHostOptions {
                moduleId: module,
                each: false,
            },
        )
        .unwrap()
    {
        InstanceLinks::One(link) => link,
        InstanceLinks::Each(_) => panic!("expected one link"),
    }
}
fn each(
    host: &InstanceLinksHost,
    token: &InjectionToken,
    module: Option<&str>,
) -> Vec<InstanceLink> {
    match host
        .get(
            token,
            InstanceLinksHostOptions {
                moduleId: module,
                each: true,
            },
        )
        .unwrap()
    {
        InstanceLinks::Each(links) => links,
        InstanceLinks::One(_) => panic!("expected all links"),
    }
}

#[test]
fn all_three_collections_preserve_module_order_and_precedence() {
    use crate::injector::module::HostCollection;
    let registry = ModulesContainer::new();
    let a = Module::new::<u8>("A");
    let b = Module::new::<u16>("B");
    let token = InjectionToken::named("shared");
    for (module, start) in [(&a, 1), (&b, 4)] {
        module.addProvider(value(token.clone(), start));
        module.addInjectable(value(token.clone(), start + 1), None);
        module.addController(value(token.clone(), start + 2));
    }
    registry.set("a", a.clone());
    registry.set("b", b.clone());
    let host = InstanceLinksHost::new(&registry);
    let links = each(&host, &token, None);
    assert_eq!(links.len(), 6);
    assert_eq!(
        links.iter().map(|l| l.collection).collect::<Vec<_>>(),
        vec![
            HostCollection::Providers,
            HostCollection::Injectables,
            HostCollection::Controllers,
            HostCollection::Providers,
            HostCollection::Injectables,
            HostCollection::Controllers
        ]
    );
    for (i, link) in links.iter().enumerate() {
        assert_eq!(link.moduleId, if i < 3 { a.id() } else { b.id() });
        assert_eq!(link.token, token);
        assert!(Arc::ptr_eq(link.owner(), if i < 3 { &a } else { &b }));
        let expected = link.owner().getWrapper(&token, link.collection).unwrap();
        assert!(Arc::ptr_eq(&expected, &link.wrapperRef));
        assert_eq!(
            *link
                .wrapperRef
                .instance()
                .unwrap()
                .downcast::<u32>()
                .unwrap(),
            (i + 1) as u32
        );
    }
    assert!(Arc::ptr_eq(
        &one(&host, &token, None).wrapperRef,
        &links[5].wrapperRef
    ));
    assert!(Arc::ptr_eq(
        &one(&host, &token, Some(a.id())).wrapperRef,
        &links[0].wrapperRef
    ));
    assert!(Arc::ptr_eq(
        &one(&host, &token, Some(b.id())).wrapperRef,
        &links[3].wrapperRef
    ));
    assert!(Arc::ptr_eq(
        &one(&host, &token, Some("")).wrapperRef,
        &links[5].wrapperRef
    ));
    assert_eq!(each(&host, &token, Some("unknown module")).len(), 6);
}

#[test]
fn absent_token_and_absent_module_return_unknown_element_exception() {
    let registry = ModulesContainer::new();
    let a = Module::new::<u8>("A");
    let token = InjectionToken::named("present");
    a.addProvider(value(token.clone(), 1));
    registry.set("a", a);
    let host = InstanceLinksHost::new(&registry);
    for (token, expected) in [
        (InjectionToken::named("missing"), "missing"),
        (InjectionToken::of::<ModulesContainer>(), "ModulesContainer"),
        (token, "present"),
    ] {
        let result = host.get(
            &token,
            InstanceLinksHostOptions {
                moduleId: Some("missing module"),
                each: false,
            },
        );
        let Err(error) = result else {
            panic!("expected UnknownElementException")
        };
        assert_eq!(
            error.to_string(),
            format!(
                "Nest could not find {expected} element (this provider does not exist in the current context)"
            )
        );
    }
    let result = host.get(
        &InjectionToken::named("absent"),
        InstanceLinksHostOptions {
            moduleId: None,
            each: true,
        },
    );
    assert!(result.is_err());
}

#[test]
fn named_typed_and_symbol_tokens_are_not_conflated() {
    let registry = ModulesContainer::new();
    let module = Module::new::<u8>("A");
    let named = InjectionToken::named("Symbol(77)");
    let symbol = InjectionToken::Symbol(77);
    let typed = InjectionToken::of::<u64>();
    for (token, n) in [(&named, 1), (&symbol, 2), (&typed, 3)] {
        module.addProvider(value(token.clone(), n));
    }
    registry.set("a", module);
    let host = InstanceLinksHost::new(&registry);
    for (token, n) in [(&named, 1), (&symbol, 2), (&typed, 3)] {
        assert_eq!(
            *one(&host, token, None)
                .wrapperRef
                .instance()
                .unwrap()
                .downcast::<u32>()
                .unwrap(),
            n
        );
    }
    let Err(error) = host.get(
        &typed,
        InstanceLinksHostOptions {
            moduleId: Some("absent"),
            each: false,
        },
    ) else {
        panic!("expected error")
    };
    assert!(error.to_string().contains("u64"));
    assert!(
        host.get(&InjectionToken::Symbol(78), Default::default())
            .is_err()
    );
    assert!(
        host.get(&InjectionToken::of::<i64>(), Default::default())
            .is_err()
    );
}

#[test]
fn collection_snapshot_is_live_while_link_index_is_a_snapshot() {
    use crate::injector::module::HostCollection;
    let registry = ModulesContainer::new();
    let module = Module::new::<u8>("A");
    let first = InjectionToken::named("first");
    let later = InjectionToken::named("later");
    module.addProvider(value(first.clone(), 1));
    registry.set("a", module.clone());
    let host = InstanceLinksHost::new(&registry);
    let link = one(&host, &first, None);
    assert_eq!(link.collection, HostCollection::Providers);
    module.addProvider(value(later.clone(), 2));
    assert!(link.collection_snapshot().iter().any(|(t, _)| t == &later));
    assert!(host.get(&later, Default::default()).is_err());
    assert!(
        InstanceLinksHost::new(&registry)
            .get(&later, Default::default())
            .is_ok()
    );
    module.addProvider(value(first.clone(), 3));
    let replacement = link
        .collection_snapshot()
        .into_iter()
        .find(|(t, _)| t == &first)
        .unwrap()
        .1;
    assert!(!Arc::ptr_eq(&link.wrapperRef, &replacement));
    assert_eq!(
        *link
            .wrapperRef
            .instance()
            .unwrap()
            .downcast::<u32>()
            .unwrap(),
        1
    );
    assert_eq!(
        *replacement.instance().unwrap().downcast::<u32>().unwrap(),
        3
    );
}

#[test]
fn host_accepts_container_and_does_not_include_other_applications() {
    use crate::injector::container::NestContainer;
    let a = NestContainer::default();
    let b = NestContainer::default();
    let module_a = Module::new::<u8>("A");
    let module_b = Module::new::<u8>("B");
    let token = InjectionToken::named("shared");
    module_a.addProvider(value(token.clone(), 1));
    module_b.addProvider(value(token.clone(), 2));
    a.getModules().set("a", module_a.clone());
    b.getModules().set("b", module_b.clone());
    let host_a = InstanceLinksHost::from_container(&a);
    let host_b = InstanceLinksHost::from_container(&b);
    assert_eq!(each(&host_a, &token, None).len(), 1);
    assert_eq!(each(&host_b, &token, None).len(), 1);
    assert_eq!(one(&host_a, &token, None).moduleId, module_a.id());
    assert_eq!(one(&host_b, &token, None).moduleId, module_b.id());
}

#[test]
fn concurrent_reads_preserve_wrapper_identity_and_order() {
    let registry = ModulesContainer::new();
    let token = InjectionToken::named("shared");
    let mut expected = Vec::new();
    for i in 0..32 {
        let module = Module::new::<u8>(format!("module-{i}"));
        module.addProvider(value(token.clone(), i));
        expected.push(module.id().to_owned());
        registry.set(format!("m-{i}"), module);
    }
    let host = InstanceLinksHost::new(&registry);
    let wrapper = one(&host, &token, None).wrapperRef;
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                for _ in 0..128 {
                    assert_eq!(
                        each(&host, &token, None)
                            .iter()
                            .map(|l| l.moduleId.clone())
                            .collect::<Vec<_>>(),
                        expected
                    );
                    assert!(Arc::ptr_eq(&one(&host, &token, None).wrapperRef, &wrapper));
                    assert!(Arc::ptr_eq(
                        &one(&InstanceLinksHost::new(&registry), &token, None).wrapperRef,
                        &wrapper
                    ));
                }
            });
        }
    });
}

#[test]
fn retained_link_keeps_owner_collection_alive_without_a_cycle() {
    let registry = ModulesContainer::new();
    let module = Module::new::<u8>("A");
    let token = InjectionToken::named("a");
    module.addProvider(value(token.clone(), 1));
    let weak = Arc::downgrade(&module);
    registry.set("a", module.clone());
    let host = InstanceLinksHost::new(&registry);
    let link = one(&host, &token, None);
    drop(module);
    drop(registry);
    drop(host);
    assert!(weak.upgrade().is_some());
    assert!(link.collection_snapshot().iter().any(|(t, _)| t == &token));
    drop(link);
    assert!(weak.upgrade().is_none());
}
