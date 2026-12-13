use super::{
    MULTER_MODULE_ID, MULTER_MODULE_OPTIONS, MulterModuleAsyncOptions, MulterModuleOptions,
};
use nest_core::{
    ModuleRef,
    injector::{
        instance_wrapper::{InjectionToken, Provider},
        module::ProviderRegistration,
    },
    interfaces::{ModuleDefinition, ModuleMetadata, NativeProvider},
    middleware::{Middleware, MiddlewareBuilder, NestModule},
};
use std::sync::Arc;
#[derive(Default)]
pub struct MulterModule;
impl MulterModule {
    fn metadata() -> ModuleMetadata {
        let mut m = ModuleMetadata::new::<Self>("MulterModule").withMiddleware::<Self>();
        let id = nest_core::inspector::uuid_factory::UuidFactory::get(&format!(
            "MulterModule:{}",
            m.dynamicIdentity
        ));
        m.dynamicFingerprint = Some(id.clone());
        m.providers
            .push(NativeProvider::new(ProviderRegistration::custom(
                InjectionToken::named(MULTER_MODULE_ID),
                MULTER_MODULE_ID,
                Provider::Value(Arc::new(id)),
            )));
        m.exports.push(InjectionToken::named(MULTER_MODULE_OPTIONS));
        m
    }
    pub fn register(options: MulterModuleOptions) -> ModuleDefinition {
        let mut m = Self::metadata();
        m.providers
            .push(NativeProvider::new(ProviderRegistration::custom(
                InjectionToken::named(MULTER_MODULE_OPTIONS),
                MULTER_MODULE_OPTIONS,
                Provider::Value(Arc::new(options)),
            )));
        ModuleDefinition::dynamic_module(m)
    }
    pub fn registerAsync(options: MulterModuleAsyncOptions) -> ModuleDefinition {
        Self::metadata().registerAsync(InjectionToken::named(MULTER_MODULE_OPTIONS), options)
    }
}
impl NestModule for MulterModule {
    fn configure(&self, consumer: &mut MiddlewareBuilder, module: ModuleRef) -> Result<(), String> {
        let options = module
            .get(
                &InjectionToken::named(MULTER_MODULE_OPTIONS),
                Default::default(),
            )?
            .one()?
            .downcast::<MulterModuleOptions>()
            .map_err(|_| "Invalid multer module options")?;
        let middleware: Middleware = Arc::new(move |req, _, next| {
            req.extensions.insertShared(options.clone());
            Box::pin(async move { next().await })
        });
        consumer.apply(middleware).forRoutes("*")?;
        Ok(())
    }
}
