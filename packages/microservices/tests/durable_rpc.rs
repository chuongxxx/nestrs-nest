use nest_core::{
    Injectable, Module, NestFactory, NestFactoryOptions, helpers::context_id_factory::*,
    injector::instance_wrapper::ContextId, interfaces::module_definition_interface::NativeModule,
};
use nest_microservices::*;
use std::sync::Arc;
struct Strategy(ContextId);
impl ContextIdStrategy for Strategy {
    fn attach(&self, id: &ContextId, _: &RequestContext) -> Option<Resolver> {
        let parent = self.0.clone();
        let current = id.clone();

        Some(Resolver::WithPayload(ContextIdResolver {
            payload: Arc::new(String::from("tenant-a")),
            resolve: Arc::new(move |info| {
                if info.isTreeDurable {
                    parent.clone()
                } else {
                    current.clone()
                }
            }),
        }))
    }
}
struct Tenant(Arc<String>);
#[Injectable(scope=REQUEST,durable=true)]
impl Tenant {
    #[Inject]
    fn new(#[Inject("REQUEST")] tenant: Arc<String>) -> Self {
        Self(tenant)
    }
}
#[derive(Default)]
#[Module(providers=[Tenant])]
struct Root;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_rpc_resolves_shared_parent_and_strategy_payload() {
    let app =
        NestFactory::createApplicationContext(&Root::definition(), NestFactoryOptions::embedded())
            .await
            .unwrap();
    let binding = RpcContextCreator::<Tenant>::new(&app, "tenant").unwrap();
    ContextIdFactory::apply(Arc::new(Strategy(ContextIdFactory::create())));
    let make = || {
        binding
            .getContextId(RequestContextHost::create(
                "t".into(),
                1.into(),
                RpcContext {
                    transport: Transport::TCP,
                    pattern: "t".into(),
                    peer: None,
                    args: Default::default(),
                    metadata: Default::default(),
                },
            ))
            .unwrap()
    };
    let a = make();
    let b = make();
    ContextIdFactory::clear_strategy();
    let (first, second) = tokio::join!(binding.resolve(&a), binding.resolve(&b));
    a.set_parent_resolver(None);
    b.set_parent_resolver(None);
    let (a, b) = (first.unwrap(), second.unwrap());
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(&*a.0, "tenant-a");
    app.close(None).await.unwrap();
}
