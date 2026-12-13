use nest_core::{
    AbstractHttpAdapter, NativeMicroservice, NativeTransport, NestApplication,
    NestApplicationContext,
};
use std::{ops::Deref, sync::Arc};

pub struct TestingModule {
    context: NestApplicationContext,
}
impl TestingModule {
    pub(crate) fn new(context: NestApplicationContext) -> Self {
        Self { context }
    }
    pub fn createNestApplication(self) -> NestApplication {
        self.createNestApplicationWithAdapter(Arc::new(nest_platform_hyper::NodeAdapter))
    }
    pub fn createNestApplicationWithAdapter(
        self,
        adapter: Arc<dyn AbstractHttpAdapter>,
    ) -> NestApplication {
        NestApplication::new(self.context, adapter)
    }
    pub fn createNestMicroservice(
        self,
        driver: Arc<dyn NativeTransport>,
    ) -> Result<NativeMicroservice, String> {
        NativeMicroservice::fromApplicationContext(self.context, driver)
    }
}
impl Deref for TestingModule {
    type Target = NestApplicationContext;
    fn deref(&self) -> &Self::Target {
        &self.context
    }
}
