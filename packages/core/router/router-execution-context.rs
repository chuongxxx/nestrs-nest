use crate::helpers::handler_metadata_storage::HandlerObservableNotifier;
use crate::{
    adapters::{AbstractHttpAdapter, HttpRequest, HttpResponse, ResponseRef},
    exceptions::base_exception_filter::HttpError,
    guards::guards_consumer::{Guard, GuardsConsumer},
    helpers::{
        context_utils::{ContextUtils, CustomParamFactory},
        cookies::cookie_signer::CookieSigner,
        destroy_unsent_body::destroyUnsentBody,
        execution_context_host::ContextArgument,
    },
    injector::instance_wrapper::{ContextId, Instance},
    interceptors::interceptors_consumer::{
        CallHandler, InterceptorFuture, InterceptorsConsumer, NestInterceptor,
    },
    pipes::{
        params_token_factory::RouteParamtypes,
        pipes_consumer::{ArgumentMetadata, PipeTransform, PipesConsumer},
    },
    router::{
        rejected_by_pipes::markRejectedByPipes,
        route_params_factory::{NextAction, NextCallback, NextControl, RouteParamsFactory},
        router_response_controller::{CustomHeader, RedirectResponse, RouterResponseController},
    },
};
use futures_util::stream::{FuturesUnordered, StreamExt};
pub use nest_common::decorators::http::ParamProperties;
use std::{
    any::TypeId,
    sync::{Arc, Mutex},
};

#[derive(Default, Clone)]
struct RouteHandlerObservableNotifier {
    state: Arc<Mutex<(bool, Option<Arc<dyn Fn() + Send + Sync>>)>>,
}
impl RouteHandlerObservableNotifier {
    fn next(&self) {
        let listener = {
            let mut state = self.state.lock().unwrap();
            state.0 = true;
            state.1.clone()
        };
        if let Some(listener) = listener {
            listener();
        }
    }
    fn unsubscribe(&self) {
        let old = self.state.lock().unwrap().1.take();
        drop(old);
    }
}
impl HandlerObservableNotifier for RouteHandlerObservableNotifier {
    type Subscription = Self;
    fn subscribe(&self, listener: Arc<dyn Fn() + Send + Sync>) -> Self {
        let (emitted, old) = {
            let mut state = self.state.lock().unwrap();
            let emitted = state.0;
            (emitted, state.1.replace(listener.clone()))
        };
        drop(old);
        if emitted {
            listener();
        }
        self.clone()
    }
}

type WeakBody = std::sync::Weak<dyn std::any::Any + Send + Sync>;
#[derive(Default)]
struct HandlerStreams {
    bodies: Mutex<Vec<WeakBody>>,
    streamed: std::sync::atomic::AtomicBool,
}
impl HandlerStreams {
    fn trackHandlerStream(&self, value: &Instance) {
        if crate::router::streaming_body::isStreamingBody(value) {
            self.streamed
                .store(true, std::sync::atomic::Ordering::Release);
        } else if !value.is::<nest_common::StreamableFile>() {
            return;
        }
        let mut bodies = self.bodies.lock().unwrap();
        if bodies.len() == bodies.capacity() {
            bodies.retain(|body| body.strong_count() != 0);
        }
        bodies.push(Arc::downgrade(value));
    }
    fn observeHandlerResult(
        self: &Arc<Self>,
        value: Instance,
        notifier: &RouteHandlerObservableNotifier,
    ) -> Result<Instance, String> {
        if let Some(stream) = value.downcast_ref::<crate::NativeResultStream>() {
            notifier.next();
            let tracker = self.clone();
            return Ok(Arc::new(
                stream.tap(move |item| tracker.trackHandlerStream(item))?,
            ));
        }
        self.trackHandlerStream(&value);
        Ok(value)
    }
    fn pickStreamingBody(&self, result: &Instance) -> Option<Instance> {
        use crate::router::streaming_body::{getSource, isStreamingBody, isStreamingBodyConsumed};
        if isStreamingBody(result) {
            return Some(result.clone());
        }
        if !self.streamed.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        // An ordered list preserves insertion order. BTreeMap follows key order.
        let first = if let Some(fields) = result.downcast_ref::<Vec<(String, Instance)>>() {
            fields.iter().map(|(_, v)| v).find(|v| isStreamingBody(v))?
        } else {
            result
                .downcast_ref::<std::collections::BTreeMap<String, Instance>>()?
                .values()
                .find(|v| isStreamingBody(v))?
        };
        let body = getSource(first);
        (!body.is_some_and(isStreamingBodyConsumed)).then(|| first.clone())
    }
    fn discard(&self) {
        let pending = std::mem::take(&mut *self.bodies.lock().unwrap());
        Self::release(pending);
    }
    fn releaseOnceResponseIsOver(&self, req: &HttpRequest, result: &Instance) {
        let mut bodies = std::mem::take(&mut *self.bodies.lock().unwrap());
        let sent = Arc::downgrade(result);
        bodies.retain(|body| !body.ptr_eq(&sent) && body.strong_count() != 0);
        if !bodies.is_empty() {
            req.cancellation().onClose(move || Self::release(bodies));
        }
    }
    fn release(bodies: Vec<WeakBody>) {
        for body in bodies.into_iter().filter_map(|body| body.upgrade()) {
            crate::helpers::destroy_unsent_body::discardBody(&body);
        }
    }
}
impl Drop for HandlerStreams {
    fn drop(&mut self) {
        Self::release(std::mem::take(self.bodies.get_mut().unwrap()));
    }
}
pub type HandlerCallback = Arc<
    dyn Fn(Arc<HttpRequest>, ResponseRef, ContextId, Vec<Instance>) -> InterceptorFuture
        + Send
        + Sync,
>;
pub type ParamDecoder = fn(Instance) -> Result<Instance, String>;
#[derive(Clone, Default)]
pub struct NativeHttpEnhancers {
    pub guards: Vec<Guard>,
    pub pipes: Vec<PipeTransform>,
    pub interceptors: Vec<NestInterceptor>,
    pub filters:
        Vec<crate::router::interfaces::exceptions_filter_interface::ExceptionFilterMetadata>,
    pub bindings: Vec<crate::helpers::context_utils::native_enhancers::Binding>,
}
impl NativeHttpEnhancers {
    pub fn append(&mut self, mut next: Self) {
        use crate::helpers::context_utils::native_enhancers::Binding;
        let g = self.guards.len()
            + self
                .bindings
                .iter()
                .filter(|b| matches!(b, Binding::Guard(..)))
                .count();
        let p = self.pipes.len()
            + self
                .bindings
                .iter()
                .filter(|b| matches!(b, Binding::Pipe(None, ..)))
                .count();
        let i = self.interceptors.len()
            + self
                .bindings
                .iter()
                .filter(|b| matches!(b, Binding::Interceptor(..)))
                .count();
        let f = self.filters.len()
            + self
                .bindings
                .iter()
                .filter(|b| {
                    matches!(
                        b,
                        Binding::Filter(..)
                            | Binding::SelectedFilter(..)
                            | Binding::InitializedFilter(..)
                    )
                })
                .count();
        for b in &mut next.bindings {
            match b {
                Binding::Guard(index, _) => *index += g,
                Binding::Pipe(None, index, _) => *index += p,
                Binding::Interceptor(index, _) => *index += i,
                Binding::Filter(index, _)
                | Binding::SelectedFilter(index, _)
                | Binding::InitializedFilter(index, _) => *index += f,
                Binding::Pipe(Some(_), ..) => {}
            }
        }
        nest_common::UseGuards(&mut self.guards, next.guards);
        nest_common::UsePipes(&mut self.pipes, next.pipes);
        nest_common::UseInterceptors(&mut self.interceptors, next.interceptors);
        nest_common::UseFilters(&mut self.filters, next.filters);
        self.bindings.append(&mut next.bindings);
    }
}
#[derive(Clone)]
pub struct HandlerMetadata {
    pub methodName: String,
    pub hostMatcher: Option<super::interfaces::resolved_route_interface::HostMatcher>,
    pub controller: Option<TypeId>,
    pub handler: HandlerCallback,
    pub params: Vec<ParamProperties>,
    pub customParams: std::collections::BTreeMap<usize, CustomParamFactory>,
    /// Explicit native schema objects supplied to parameter pipes (upstream schema metadata).
    pub parameterSchemas: std::collections::BTreeMap<usize, Instance>,
    /// Rust-only typed DTO conversion after application pipes, before invocation.
    pub parameterDecoders: std::collections::BTreeMap<usize, ParamDecoder>,
    /// Native type checks/conversions after pipes and DTO decoding. Unlike
    /// application handler errors these failures are rejected client inputs.
    pub parameterValidators: std::collections::BTreeMap<usize, ParamDecoder>,
    /// Native validation hints for generated transport bindings.
    #[doc(hidden)]
    pub parameterValidation: std::collections::BTreeMap<usize, nest_common::NativeDtoValidation>,
    /// Local class/method layers are retained for explicit metadata inheritance.
    pub nativeEnhancerLayers: Option<(NativeHttpEnhancers, NativeHttpEnhancers)>,
    pub enhancerBindings: Vec<crate::helpers::context_utils::native_enhancers::Binding>,
    pub guards: Vec<Guard>,
    pub pipes: Vec<PipeTransform>,
    pub interceptors: Vec<NestInterceptor>,
    pub status: Option<u16>,
    pub headers: Vec<CustomHeader>,
    pub responseHandled: bool,
    pub responsePassthrough: bool,
    pub redirect: Option<RedirectResponse>,
    pub renderTemplate: Option<String>,
    pub sse: bool,
    /// Pending producer-data budget, not a per-event size cap; zero disables it.
    pub sseMaxPendingDataLength: Option<usize>,
}
impl HandlerMetadata {
    pub fn setNativeEnhancerLayers(
        &mut self,
        class: NativeHttpEnhancers,
        method: NativeHttpEnhancers,
        filters: &mut Vec<
            crate::router::interfaces::exceptions_filter_interface::ExceptionFilterMetadata,
        >,
    ) {
        use crate::helpers::context_utils::native_enhancers::Binding;
        self.nativeEnhancerLayers = Some((class.clone(), method.clone()));
        let mut combined = class;
        combined.append(method);
        self.enhancerBindings
            .retain(|b| matches!(b, Binding::Pipe(Some(_), ..)));
        self.enhancerBindings.extend(combined.bindings);
        self.guards = combined.guards;
        self.pipes = combined.pipes;
        self.interceptors = combined.interceptors;
        *filters = combined.filters;
    }
    pub fn new(methodName: impl Into<String>, handler: HandlerCallback) -> Self {
        Self {
            methodName: methodName.into(),
            hostMatcher: None,
            controller: None,
            handler,
            params: vec![],
            customParams: Default::default(),
            parameterSchemas: Default::default(),
            parameterDecoders: Default::default(),
            parameterValidators: Default::default(),
            parameterValidation: Default::default(),
            nativeEnhancerLayers: None,
            enhancerBindings: vec![],
            guards: vec![],
            pipes: vec![],
            interceptors: vec![],
            status: None,
            headers: vec![],
            responseHandled: false,
            responsePassthrough: false,
            redirect: None,
            renderTemplate: None,
            sse: false,
            sseMaxPendingDataLength: None,
        }
    }
}
pub struct RouterExecutionContext {
    adapter: Arc<dyn AbstractHttpAdapter>,
    config: Option<Arc<crate::application_config::ApplicationConfig>>,
}
impl RouterExecutionContext {
    pub fn new(adapter: Arc<dyn AbstractHttpAdapter>) -> Self {
        Self {
            adapter,
            config: None,
        }
    }
    pub fn withConfig(mut self, config: Arc<crate::application_config::ApplicationConfig>) -> Self {
        self.config = Some(config);
        self
    }
    pub async fn create(
        &self,
        metadata: Arc<HandlerMetadata>,
        req: Arc<HttpRequest>,
        res: ResponseRef,
        context: ContextId,
    ) -> Result<(), HttpError> {
        if self
            .createWithContinuation(metadata, req, res, context)
            .await?
        {
            return Err(HttpError::Unknown(
                "route next requires application dispatch".into(),
            ));
        }
        Ok(())
    }
    /// Native Next is a one-shot signal: continuation occurs after the current
    /// handler/interceptor chain returns, not recursively during its execution.
    pub(crate) async fn createWithContinuation(
        &self,
        metadata: Arc<HandlerMetadata>,
        req: Arc<HttpRequest>,
        res: ResponseRef,
        context: ContextId,
    ) -> Result<bool, HttpError> {
        Self::validateMetadata(&metadata).map_err(HttpError::Unknown)?;
        let _close = super::router_response_controller::requestClose(&req);
        struct NextLease(NextControl);
        impl Drop for NextLease {
            fn drop(&mut self) {
                self.0.take();
            }
        }
        let continuation = NextControl::new();
        let _lease = NextLease(continuation.clone());
        let next = continuation.callback();
        let args: Vec<ContextArgument> = vec![req.clone(), res.clone(), Arc::new(next.clone())];
        self.createGuardsFn(&metadata, args.clone()).await?;
        let responseController = RouterResponseController::new(self.adapter.clone());
        let status = Self::reflectHttpStatusCode(&metadata)
            .unwrap_or_else(|| responseController.getStatusByMethod(&req.method));
        responseController
            .setStatus(&res, status)
            .map_err(HttpError::Unknown)?;
        responseController
            .setHeaders(&res, Self::reflectResponseHeaders(&metadata))
            .map_err(HttpError::Unknown)?;
        let signer = self
            .config
            .as_ref()
            .and_then(|config| config.getCookieSigner());
        // Existing interceptor contracts return String. Track only errors emitted
        // by the native decoder in this invocation, so an unrelated handler
        // error remains a server error. No DTO values or serde internals leak.
        let input_errors = Arc::new(Mutex::new(std::collections::HashSet::<String>::new()));
        let tracking = (!Self::usesSse(&metadata)).then(|| {
            (
                Arc::new(HandlerStreams::default()),
                RouteHandlerObservableNotifier::default(),
            )
        });
        let handler: CallHandler = {
            let tracking = tracking.clone();
            let input_errors = input_errors.clone();
            let metadata = metadata.clone();
            let req = req.clone();
            let res = res.clone();
            let control = continuation.clone();
            Arc::new(move || {
                let metadata = metadata.clone();
                let req = req.clone();
                let res = res.clone();
                let context = context.clone();
                let next = next.clone();
                let control = control.clone();
                let signer = signer.clone();
                let input_errors = input_errors.clone();
                let tracking = tracking.clone();
                Box::pin(async move {
                    let req = if let Some(fields) = req.extensions.get::<crate::adapters::upload_storage::MultipartFields>() {
                        let mut request = (*req).clone();
                        request.body = fields.body.clone();
                        request.file = fields.file.clone();
                        request.files = fields.files.clone();
                        Arc::new(request)
                    } else { req };
                    let values = match Self::createPipesFn(
                        &metadata,
                        &req,
                        &res,
                        &next,
                        &control,
                        signer,
                        &input_errors,
                    )
                    .await
                    {
                        Ok(values) => values,
                        Err(crate::pipes::pipes_consumer::PipeInvocationError::Legacy(error)) => {
                            return Err(error);
                        }
                        Err(crate::pipes::pipes_consumer::PipeInvocationError::Typed(error)) => {
                            return Ok(Arc::new(RouteFailure(error)) as Instance);
                        }
                    };
                    let value = (metadata.handler)(req, res, context, values).await?;
                    match tracking {
                        Some((tracker, notifier)) => tracker.observeHandlerResult(value, &notifier),
                        None => Ok(value),
                    }
                })
            })
        };
        let invocation = async {
            let result = InterceptorsConsumer
                .intercept(
                    metadata.interceptors.clone(),
                    args,
                    metadata.controller,
                    Some(metadata.methodName.clone()),
                    handler,
                    Some("http"),
                )
                .await
                .map_err(|error| {
                    if input_errors.lock().unwrap().contains(&error) {
                        HttpError::new(400, error)
                    } else {
                        HttpError::Unknown(error)
                    }
                })?;
            // Even manual responses must subscribe to the result stream; a lazy
            // interceptor can defer the actual handler (and its call to Next).
            let result = if !Self::usesSse(&metadata) {
                responseController
                    .resolveResult(result)
                    .await
                    .map_err(|error| {
                        if input_errors.lock().unwrap().contains(&error) {
                            HttpError::new(400, error)
                        } else {
                            HttpError::Unknown(error)
                        }
                    })?
            } else {
                result
            };
            Ok::<_, HttpError>(result)
        };
        let result = if let Some((tracker, notifier)) = &tracking {
            let ready = Arc::new(tokio::sync::Notify::new());
            let signal = ready.clone();
            let subscription = notifier.subscribe(Arc::new(move || signal.notify_one()));
            let cancellation = req.cancellation();
            let disconnect = async {
                ready.notified().await;
                cancellation.cancelled().await;
            };
            let outcome = tokio::select! {
                biased;
                _ = disconnect => None,
                value = invocation => Some(value),
            };
            let emitted = subscription.state.lock().unwrap().0;
            subscription.unsubscribe();
            let Some(value) = outcome else {
                tracker.discard();
                return Ok(false);
            };
            let value = match value {
                Ok(value) => value,
                Err(error) => {
                    tracker.discard();
                    return Err(error);
                }
            };
            if emitted && cancellation.isCancelled() {
                tracker.discard();
                destroyUnsentBody(&value).await;
                return Ok(false);
            }
            if let Some(failure) = value.downcast_ref::<RouteFailure>() {
                tracker.discard();
                return Err(failure.0.clone());
            }
            let value = if !Self::isResponseHandled(&metadata)
                && Self::reflectRedirect(&metadata).is_none()
                && Self::reflectRenderTemplate(&metadata).is_none()
            {
                tracker.pickStreamingBody(&value).unwrap_or(value)
            } else {
                value
            };
            tracker.releaseOnceResponseIsOver(&req, &value);
            value
        } else {
            invocation.await?
        };
        let next_state = continuation.take();
        // Typed native handler failures survive the type-erased interceptor value.
        // Interceptors may deliberately inspect/recover this marker using RouteFailure.
        if let Some(failure) = result.downcast_ref::<RouteFailure>() {
            return Err(failure.0.clone());
        }
        match next_state {
            NextAction::Error(error) => {
                destroyUnsentBody(&result).await;
                return Err(error);
            }
            NextAction::Duplicate => {
                destroyUnsentBody(&result).await;
                return Err(HttpError::Unknown("route continuation called twice".into()));
            }
            NextAction::Continue => {
                if self.adapter.isHeadersSent(&res) {
                    self.createHandleResponseFn(&metadata, result, &req, &res, status)
                        .await?;
                    return Ok(false);
                }
                destroyUnsentBody(&result).await;
                return Ok(true);
            }
            _ => {}
        }
        self.createHandleResponseFn(&metadata, result, &req, &res, status)
            .await
            .map_err(|error| match error {
                HttpError::Unknown(message) if input_errors.lock().unwrap().contains(&message) => {
                    HttpError::new(400, message)
                }
                other => other,
            })?;
        if Self::manualResponse(&metadata) && !self.adapter.isHeadersSent(&res) {
            return Err(HttpError::Unknown(
                "manual response handler completed without sending or calling next".into(),
            ));
        }
        Ok(false)
    }
    /// Route discovery has already materialized the descriptor. Keep the
    /// shared registration immutable when binding per-request enhancers.
    pub fn getMetadata(
        route: &super::interfaces::resolved_route_interface::ResolvedRoute,
    ) -> Arc<HandlerMetadata> {
        route.handler.clone()
    }
    pub fn exchangeKeysForValues<'a>(
        keys: &[usize],
        metadata: &'a HandlerMetadata,
    ) -> Result<Vec<&'a ParamProperties>, String> {
        let params: std::collections::HashMap<_, _> = metadata
            .params
            .iter()
            .map(|param| (param.index, param))
            .collect();
        keys.iter()
            .map(|index| {
                params
                    .get(index)
                    .copied()
                    .ok_or_else(|| format!("unknown route parameter {index}"))
            })
            .collect()
    }
    pub fn reflectRedirect(metadata: &HandlerMetadata) -> Option<&RedirectResponse> {
        metadata.redirect.as_ref()
    }
    pub fn reflectHttpStatusCode(metadata: &HandlerMetadata) -> Option<u16> {
        metadata.status
    }
    pub fn reflectResponseHeaders(metadata: &HandlerMetadata) -> &[CustomHeader] {
        &metadata.headers
    }
    pub fn reflectRenderTemplate(metadata: &HandlerMetadata) -> Option<&str> {
        metadata.renderTemplate.as_deref()
    }
    pub fn reflectSse(metadata: &HandlerMetadata) -> bool {
        metadata.sse
    }
    fn usesSse(metadata: &HandlerMetadata) -> bool {
        Self::reflectSse(metadata)
            && Self::reflectRedirect(metadata).is_none()
            && Self::reflectRenderTemplate(metadata).is_none()
    }
    fn manualResponse(metadata: &HandlerMetadata) -> bool {
        Self::isResponseHandled(metadata)
            && !Self::reflectSse(metadata)
            && Self::reflectRedirect(metadata).is_none()
            && Self::reflectRenderTemplate(metadata).is_none()
    }
    pub fn reflectSseOptions(metadata: &HandlerMetadata) -> Option<usize> {
        metadata.sseMaxPendingDataLength
    }
    pub fn getParamsMetadata(metadata: &HandlerMetadata) -> &[ParamProperties] {
        &metadata.params
    }
    pub async fn createGuardsFn(
        &self,
        metadata: &HandlerMetadata,
        args: Vec<ContextArgument>,
    ) -> Result<(), HttpError> {
        let request = args.first().and_then(|arg| arg.clone().downcast::<HttpRequest>().ok());
        if GuardsConsumer
            .tryActivate(
                &metadata.guards,
                args,
                metadata.controller,
                Some(metadata.methodName.clone()),
                Some("http"),
            )
            .await
            .map_err(HttpError::Unknown)?
        {
            Ok(())
        } else {
            if let Some(failure) = request.and_then(|req| req.extensions.remove::<nest_common::contracts::native_response::RouteFailure>()) {
                return Err(failure.0.clone());
            }
            Err(nest_common::ForbiddenException::new(crate::guards::FORBIDDEN_MESSAGE).into())
        }
    }
    async fn extractValue(
        metadata: &HandlerMetadata,
        param: &ParamProperties,
        req: &Arc<HttpRequest>,
        res: &ResponseRef,
        next: &NextCallback,
        control: &NextControl,
        signer: Option<&CookieSigner>,
    ) -> Result<Instance, String> {
        if param.kind == RouteParamtypes::Next && param.data.as_deref() == Some("control") {
            return Ok(Arc::new(control.clone()));
        }
        if let Some(factory) = metadata.customParams.get(&param.index) {
            let utils = ContextUtils;
            let contextFactory = utils.getContextFactory(
                "http",
                metadata.controller,
                Some(metadata.methodName.clone()),
            );
            let extract =
                utils.getCustomFactory(factory.clone(), param.data.clone(), contextFactory);
            extract(vec![req.clone(), res.clone(), Arc::new(next.clone())]).await
        } else {
            RouteParamsFactory.exchangeKeyForValueWithSigner(
                param.kind,
                param.data.as_deref(),
                req,
                res,
                next,
                signer,
            )
        }
    }
    pub async fn getParamValue(
        value: Instance,
        metadata: ArgumentMetadata,
        pipes: &[PipeTransform],
    ) -> Result<Instance, String> {
        if pipes.is_empty() {
            Ok(value)
        } else {
            PipesConsumer::default().apply(value, metadata, pipes).await
        }
    }
    /// Independent parameters are polled concurrently. Each individual pipe chain
    /// is sequential. Report the first rejection without stopping siblings
    /// on a running asynchronous executor. Stop background work on disconnect.
    async fn createPipesFn(
        metadata: &Arc<HandlerMetadata>,
        req: &Arc<HttpRequest>,
        res: &ResponseRef,
        next: &NextCallback,
        control: &NextControl,
        signer: Option<Arc<CookieSigner>>,
        input_errors: &Arc<Mutex<std::collections::HashSet<String>>>,
    ) -> Result<Vec<Instance>, crate::pipes::pipes_consumer::PipeInvocationError> {
        use crate::pipes::pipes_consumer::PipeInvocationError;
        let mut values =
            Self::createNullArray(Self::getArgumentsLength(Self::getParamsMetadata(metadata))?);
        let mut pending = FuturesUnordered::new();
        for index in 0..metadata.params.len() {
            let (metadata, req, res, next, control, signer, input_errors) = (
                metadata.clone(),
                req.clone(),
                res.clone(),
                next.clone(),
                control.clone(),
                signer.clone(),
                input_errors.clone(),
            );
            pending.push(async move {
                let param = &metadata.params[index];
                let value = Self::extractValue(
                    &metadata,
                    param,
                    &req,
                    &res,
                    &next,
                    &control,
                    signer.as_deref(),
                )
                .await?;
                // A custom parameter factory may return the native response handle.
                // As in upstream, do not transform or decode that response as input.
                let response: Instance = res.clone();
                if Arc::ptr_eq(&value, &response) {
                    return Ok((param.index, value));
                }
                let value = if Self::isPipeable(param.kind) {
                    let mut pipes = metadata.pipes.clone();
                    pipes.extend(param.pipes.clone());
                    nest_common::withRouteDtoValidation(
                        metadata.parameterValidation.get(&param.index).copied(),
                        Self::getParamValue(
                            value,
                            ArgumentMetadata {
                                metatype: param.metatype,
                                r#type: param.kind,
                                data: param.data.clone(),
                                schema: metadata.parameterSchemas.get(&param.index).cloned().or_else(||param.schema.clone()),
                            },
                            &pipes,
                        ),
                    )
                    .await
                    .inspect_err(|_| markRejectedByPipes(Some(&req.rejected)))?
                } else {
                    value
                };
                if let Some(error) = value.downcast_ref::<RouteFailure>() {
                    markRejectedByPipes(Some(&req.rejected));
                    return Err(PipeInvocationError::Typed(error.0.clone()));
                }
                let value = if let Some(decode) = metadata.parameterDecoders.get(&param.index) {
                    decode(value).map_err(|_| {
                        markRejectedByPipes(Some(&req.rejected));
                        let message = format!("Invalid JSON parameter at index {}", param.index);
                        input_errors.lock().unwrap().insert(message.clone());
                        message
                    })?
                } else {
                    value
                };
                let value = if let Some(validate) = metadata.parameterValidators.get(&param.index) {
                    validate(value).map_err(|_| {
                        markRejectedByPipes(Some(&req.rejected));
                        let message = format!("Invalid parameter at index {}", param.index);
                        input_errors.lock().unwrap().insert(message.clone());
                        message
                    })?
                } else {
                    value
                };
                Ok((param.index, value))
            });
        }
        while let Some(result) = pending.next().await {
            let (index, value) = match result {
                Ok(pair) => pair,
                Err(error) => {
                    if !pending.is_empty()
                        && let Ok(runtime) = tokio::runtime::Handle::try_current()
                    {
                        let closed = req.cancellation();
                        runtime.spawn(async move {
                            tokio::select! {
                                biased;
                                _=closed.cancelled()=>{},
                                _=async move{while pending.next().await.is_some(){}}=>{},
                            }
                        });
                    }
                    return Err(error);
                }
            };
            values[index] = value;
        }
        Ok(values)
    }
    async fn createHandleResponseFn(
        &self,
        metadata: &HandlerMetadata,
        result: Instance,
        req: &HttpRequest,
        res: &ResponseRef,
        status: u16,
    ) -> Result<(), HttpError> {
        if Self::manualResponse(metadata) || self.adapter.isHeadersSent(res) {
            // A manually published body belongs to the transport, not the discarded result.
            let published = res
                .lock()
                .unwrap()
                .body
                .as_ref()
                .is_some_and(|body| Arc::ptr_eq(body, &result));
            if !published {
                destroyUnsentBody(&result).await;
            }
            return Ok(());
        }
        let controller = RouterResponseController::new(self.adapter.clone());
        let result = if let Some(template) = Self::reflectRenderTemplate(metadata) {
            let Some(renderer) = self
                .config
                .as_ref()
                .and_then(|config| config.getViewRenderer())
            else {
                destroyUnsentBody(&result).await;
                return Err(HttpError::Unknown("no view renderer configured".into()));
            };
            controller
                .render(renderer, template, result, res, status)
                .await
        } else if let Some(default) = Self::reflectRedirect(metadata) {
            destroyUnsentBody(&result).await;
            let redirect = RouterResponseController::redirectResult(&result);
            controller.redirect(redirect, res, default.clone()).await
        } else if Self::reflectSse(metadata) {
            return controller
                .sseValueWithLimitTyped(
                    result,
                    res,
                    req,
                    Some(status),
                    Self::reflectSseOptions(metadata),
                )
                .await;
        } else if crate::router::streaming_body::isStreamingBody(&result) {
            controller.stream(result, res, req, Some(status)).await
        } else {
            // HEAD uses GET representation metadata; final dispatch strips the body.
            controller.apply(Some(result), res, Some(status)).await
        };
        result.map_err(HttpError::Unknown)
    }
    pub fn bindEnhancers(
        metadata: &mut HandlerMetadata,
        context: &ContextId,
    ) -> Result<(), String> {
        use crate::helpers::context_utils::native_enhancers::Binding;
        fn insert<T>(list: &mut Vec<T>, index: usize, value: T) -> Result<(), String> {
            if index > list.len() {
                return Err("invalid class enhancer position".into());
            }
            list.insert(index, value);
            Ok(())
        }
        for binding in &metadata.enhancerBindings {
            match binding {
                Binding::Guard(i, bind) => insert(&mut metadata.guards, *i, bind(context))?,
                Binding::Pipe(None, i, bind) => insert(&mut metadata.pipes, *i, bind(context))?,
                Binding::Pipe(Some(p), i, bind) => {
                    let param = metadata
                        .params
                        .iter_mut()
                        .find(|x| x.index == *p)
                        .ok_or("invalid class pipe parameter")?;
                    insert(&mut param.pipes, *i, bind(context))?;
                }
                Binding::Interceptor(i, bind) => {
                    insert(&mut metadata.interceptors, *i, bind(context))?
                }
                Binding::Filter(..)
                | Binding::SelectedFilter(..)
                | Binding::InitializedFilter(..) => {}
            }
        }
        Ok(())
    }
    pub fn validateMetadata(metadata: &HandlerMetadata) -> Result<(), String> {
        Self::getArgumentsLength(&metadata.params)?;
        if !metadata.sse
            && metadata
                .params
                .iter()
                .any(|p| p.kind == RouteParamtypes::SseSignal)
        {
            return Err("SseSignal requires an SSE route".into());
        }
        if metadata.params.iter().any(|p| {
            p.kind == RouteParamtypes::Custom && !metadata.customParams.contains_key(&p.index)
        }) {
            return Err("missing custom route parameter factory".into());
        }
        if metadata
            .renderTemplate
            .as_ref()
            .is_some_and(|template| template.trim().is_empty())
        {
            return Err("invalid render template".into());
        }
        for param in &metadata.params {
            if (param.kind == RouteParamtypes::Custom)
                != metadata.customParams.contains_key(&param.index)
            {
                return Err(format!(
                    "custom parameter descriptor mismatch at index {}",
                    param.index
                ));
            }
        }
        if metadata.params.iter().any(|p|p.schema.is_some() && !Self::isPipeable(p.kind))
            || metadata.parameterSchemas.keys().any(|index| {
            !metadata
                .params
                .iter()
                .any(|p| p.index == *index && Self::isPipeable(p.kind))
        }) {
            return Err("parameter schema requires a pipeable route parameter".into());
        }
        if metadata.parameterValidation.keys().any(|index| {
            !metadata
                .params
                .iter()
                .any(|p| p.index == *index && Self::isPipeable(p.kind))
        }) {
            return Err("DTO validation requires a pipeable route parameter".into());
        }
        if metadata
            .parameterDecoders
            .keys()
            .any(|index| !metadata.params.iter().any(|p| p.index == *index))
        {
            return Err("parameter decoder has no corresponding parameter".into());
        }
        if metadata
            .parameterValidators
            .keys()
            .any(|index| !metadata.params.iter().any(|p| p.index == *index))
        {
            return Err("parameter validator has no corresponding parameter".into());
        }
        if metadata
            .customParams
            .keys()
            .any(|index| !metadata.params.iter().any(|p| p.index == *index))
        {
            return Err("custom parameter factory has no corresponding parameter".into());
        }
        Ok(())
    }
    pub fn getArgumentsLength(params: &[ParamProperties]) -> Result<usize, String> {
        ContextUtils::getArgumentsLength(params)
    }
    pub fn createNullArray(length: usize) -> Vec<Instance> {
        ContextUtils::createNullArray(length)
    }
    pub fn isPipeable(kind: RouteParamtypes) -> bool {
        matches!(
            kind,
            RouteParamtypes::Body
                | RouteParamtypes::RawBody
                | RouteParamtypes::Query
                | RouteParamtypes::Param
                | RouteParamtypes::File
                | RouteParamtypes::Files
                | RouteParamtypes::Custom
                | RouteParamtypes::Cookies
                | RouteParamtypes::SignedCookies
        )
    }
    pub fn isResponseHandled(metadata: &HandlerMetadata) -> bool {
        !metadata.responsePassthrough
            && (metadata.responseHandled
                || metadata
                    .params
                    .iter()
                    .any(|p| matches!(p.kind, RouteParamtypes::Next | RouteParamtypes::Response)))
    }
    pub fn emptyResponse() -> ResponseRef {
        Arc::new(Mutex::new(HttpResponse::default()))
    }
}

pub use nest_common::contracts::native_response::{
    IntoNativeResponse, RouteFailure, nativeOptionalRouteArgument, nativeRouteArgument,
    validateNativeRouteArgument, validateOptionalNativeRouteArgument,
};
impl nest_common::utils::extend_metadata::ParamArgsMetadata for HandlerMetadata {
    type Parameter = ParamProperties;
    fn paramArgsMetadata(&self) -> &[ParamProperties] {
        RouterExecutionContext::getParamsMetadata(self)
    }
}

#[cfg(test)]
mod upstream_contract {
    use super::*;

    #[test]
    fn notifier_replays_replaces_and_unsubscribes_without_holding_state() {
        let notifier = RouteHandlerObservableNotifier::default();
        let log = Arc::new(Mutex::new(Vec::new()));
        notifier.next();
        for label in ["first", "second"] {
            let log = log.clone();
            notifier.subscribe(Arc::new(move || log.lock().unwrap().push(label)));
        }
        notifier.next();
        notifier.unsubscribe();
        notifier.next();
        let current = notifier.clone();
        let copy = log.clone();
        notifier.subscribe(Arc::new(move || {
            current.unsubscribe();
            copy.lock().unwrap().push("last");
        }));
        notifier.next();
        assert_eq!(*log.lock().unwrap(), ["first", "second", "second", "last"]);
    }

    #[test]
    fn response_metadata_and_passthrough_are_independent() {
        use RouterExecutionContext as R;
        let mut meta =
            HandlerMetadata::new("show", Arc::new(|_, _, _, _| panic!("reflection only")));
        assert!(R::reflectResponseHeaders(&meta).is_empty());
        assert!(R::reflectHttpStatusCode(&meta).is_none());
        assert!(!R::isResponseHandled(&meta));
        meta.status = Some(201);
        meta.headers.push(CustomHeader {
            name: "X-Page".into(),
            value: Arc::new(|| "1".into()),
        });
        meta.renderTemplate = Some("show".into());
        meta.redirect = Some(RedirectResponse {
            url: "/next".into(),
            statusCode: Some(307),
        });
        meta.sse = true;
        assert_eq!(R::reflectHttpStatusCode(&meta), Some(201));
        assert_eq!(R::reflectResponseHeaders(&meta)[0].name, "X-Page");
        assert_eq!(R::reflectRenderTemplate(&meta), Some("show"));
        assert_eq!(R::reflectRedirect(&meta).unwrap().url, "/next");
        assert!(R::reflectSse(&meta));
        assert!(!R::usesSse(&meta));
        meta.responseHandled = true;
        assert!(R::isResponseHandled(&meta));
        meta.responsePassthrough = true;
        assert!(!R::isResponseHandled(&meta));
        assert!(R::isPipeable(RouteParamtypes::SignedCookies));
        assert!(!R::isPipeable(RouteParamtypes::Response));
    }
}
