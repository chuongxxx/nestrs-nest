use crate::{MicroserviceOptions, Server, ServerFactory};
pub use nest_core::NativeMicroservice as NestMicroservice;
use std::sync::Arc;
pub fn createMicroservice(
    context: nest_core::NestApplicationContext,
    registry: Arc<Server>,
    options: MicroserviceOptions,
) -> Result<NestMicroservice, String> {
    NestMicroservice::fromApplicationContext(context, ServerFactory::create(registry, options))
}

pub async fn createMicroserviceAsync<F, Fut>(
    context: nest_core::NestApplicationContext,
    registry: Arc<Server>,
    inject: Vec<nest_core::injector::instance_wrapper::InjectionToken>,
    useFactory: F,
) -> Result<NestMicroservice, String>
where
    F: FnOnce(Vec<nest_common::Instance>) -> Fut,
    Fut: std::future::Future<Output = Result<MicroserviceOptions, String>>,
{
    let args = inject
        .iter()
        .map(|token| {
            context
                .get(
                    token,
                    Some(nest_core::injector::module_ref::ModuleRefGetOrResolveOpts {
                        strict: false,
                        each: false,
                    }),
                )?
                .one()
        })
        .collect::<Result<Vec<_>, String>>()?;
    createMicroservice(context, registry, useFactory(args).await?)
}
