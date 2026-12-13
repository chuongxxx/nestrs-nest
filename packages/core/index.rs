#![allow(non_snake_case)]
#![deny(unsafe_code)]
extern crate self as nest_core;
pub use nest_common as common;
pub use nest_macros::{
    Catch, Controller, Global, Injectable, Module, controller, global, injectable, module,
};
#[path = "constants.rs"]
pub mod constants;
#[path = "metadata-scanner.rs"]
pub mod metadata_scanner;
pub mod errors {
    #[path = "exception-handler.rs"]
    pub mod exception_handler;
    #[path = "exceptions/index.rs"]
    pub mod exceptions;
    #[path = "exceptions-zone.rs"]
    pub mod exceptions_zone;
    #[path = "messages.rs"]
    pub mod messages;
}
#[path = "guards/index.rs"]
pub mod guards;
#[path = "helpers/index.rs"]
pub mod helpers;
#[path = "hooks/index.rs"]
pub mod hooks;
#[path = "injector/index.rs"]
pub mod injector;
#[path = "inspector/index.rs"]
pub mod inspector;
#[path = "pipes/index.rs"]
pub mod pipes;
#[path = "router/index.rs"]
pub mod router;
pub use constants::{APP_FILTER, APP_GUARD, APP_INTERCEPTOR, APP_PIPE};
pub use metadata_scanner::MetadataScanner;

pub use helpers::context_id_factory::{
    ContextIdFactory, ContextIdResolver, ContextIdResolverFn, ContextIdStrategy, RequestContext,
    createContextId,
};
pub use injector::instance_wrapper::ForwardRef;
pub use injector::{ContextId, HostComponentInfo, INQUIRER, ModulesContainer};
pub use inspector::initialize_on_preview_allowlist::InitializeOnPreviewAllowlist;
pub use router::REQUEST;
pub use router::router_proxy::{RouterExceptionCallback, RouterProxyCallback, RouterProxyFuture};
pub use router::router_response_controller::ViewRenderer;

#[path = "interfaces/index.rs"]
pub mod interfaces;

#[path = "application-config.rs"]
pub mod application_config;

#[path = "scanner.rs"]
pub mod scanner;

#[path = "services/index.rs"]
pub mod services;

#[path = "nest-application-context.rs"]
pub mod nest_application_context;

#[path = "nest-factory.rs"]
pub mod nest_factory;

pub use nest_application_context::NestApplicationContext;
pub use nest_factory::{NestFactory, NestFactoryOptions};
pub use injector::opaque_key_factory::deep_hashed_module_opaque_key_factory::OpaqueValue;

#[path = "discovery/index.rs"]
pub mod discovery;

#[path = "interceptors/index.rs"]
pub mod interceptors;

#[path = "adapters/index.rs"]
pub mod adapters;

#[path = "exceptions/index.rs"]
pub mod exceptions;

#[path = "middleware/index.rs"]
pub mod middleware;

#[path = "nest-application.rs"]
pub mod nest_application;

pub use nest_application::{NestApplication, NativeModuleLoaders, NativeMicroservicesModule, OptionalModuleLoader};

pub mod security {
    #[path = "cors.rs"]
    pub mod cors;
    #[path = "cross-origin-protection.rs"]
    pub mod cross_origin_protection;
    #[path = "http-security-hook.rs"]
    pub mod http_security_hook;
    #[path = "security-headers.rs"]
    pub mod security_headers;
}

#[path = "internal.rs"]
pub mod internal;

#[path = "repl/index.rs"]
pub mod repl;
pub use repl::repl::repl;
pub use repl::{ReplOptions, ReplServer};

pub use adapters::{
    AbstractHttpAdapter, HttpAdapter, HttpAdapterBinding, CompressionOptions, ConnectionClosedHook, ConnectionCompletion,
    ConnectionOutcome, DecompressionOptions, DeferredHttpBody, DeferredState, HttpBodyDecoder,
    HttpBodyParserOptions, HttpBoundAddress, HttpDispatch, HttpDispatchFuture, HttpListenFuture,
    HttpListenTarget, HttpListenerInfo, HttpRouteMatchingOptions, HttpRouterHooks,
    HttpSecurityRouteMatchingOptions, HttpServerOptions, HttpWireHooks, HyperHttpAdapter,
    MultipartOptions, RequestCancellation, RequestExtensions, RequestHook, RequestLifetime,
    RequestSession, ResponseBodyCompletion, ResponseBodyFinishedHook, ResponseBodyOutcome,
    ResponsePreparedHook, RouteTriggeredHook, StaticAssetsFallbackOptions, StaticAssetsMount, StaticAssetsOptions,
    TransformIndexHtml,
};
pub use application_config::{
    ApplicationConfig, CustomVersionExtractor, ExcludeRouteMetadata, GlobalPrefixOptions,
    ViewDirectories, ViewEngine,
    RouteConflictPolicy, RouteConflictPolicyLevel, RouteResolutionStrategy, VersioningOptions,
    VersioningType,
};
pub use discovery::{
    DiscoverableDecorator, DiscoveryModule, DiscoveryOptions, DiscoveryService, FilterByInclude,
    FilterByMetadataKey,
};
pub use exceptions::base_exception_filter::{BaseExceptionFilter, HttpError, TypedHttpError};
pub use exceptions::external_exceptions_handler::{ExternalFilterMetadata, SelectedExternalFilter};
pub use helpers::context_utils::{
    CustomParamFactory, NativeParamDecorator, ParamDecoratorEnhancer, ParameterMetadataEnhancer,
    createParamDecorator, createTransportParamDecorator, customParamWithData,
};
pub use helpers::external_context_creator::{
    CallHandlerWithArgs, ExternalContextCreator, ExternalContextDefinition, ExternalContextOptions,
    ExternalEnhancers, ExternalExceptionFilterClass, ExternalParameterFactory,
    NativeExternalEnhancerMetadata, ParamsFactory,
};
pub use helpers::http_adapter_host::HttpAdapterHost;
pub use helpers::json_value::Json;
pub use injector::module_ref::{ModuleRef, ModuleRefGetOrResolveOpts};
pub use injector::{ContextOptions, GraphReadGuard, LazyModuleLoader, NestContainer};
pub use inspector::partial_graph_host::PartialGraphHost;
pub use inspector::{GraphInspector, SerializedGraph, SerializedGraphStatus};
pub use interceptors::interceptors_consumer::{NativeResultStream, NativeValueStream};
pub use interfaces::native_transport_interface::{
    ConnectedMicroservice, ConnectedTransport, HybridApplicationOptions, NativeMicroservice, NativeTransport,
    NativeWebSocketAdapter, CommonWebSocketAdapter, TransportState,
};
pub use middleware::{controller, AsyncNestModule, MiddlewareBuilder, NestMiddleware, NestModule};
pub use nest_factory::IEntryNestModule;
pub use router::interfaces::exceptions_filter_interface::{
    ExceptionFilterMetadata, ExceptionFilterSelector, ExceptionsFilter, SelectedExceptionFilter,
};
pub use router::interfaces::resolved_route_interface::{HostCaptures, HostMatcher};
pub use router::sse_stream::{
    DEFAULT_MAX_PENDING_DATA_LENGTH, EventSource, MessageEvent, SsePushReceiver, SsePushSender,
    SseReceiver, SseSender,
};
pub use router::streaming_body::{BodyAbortSignal, BodySource, StreamingBody, WebResponse};
pub use router::{
    ConflictKind, MountConflictPolicy, NestedRoutes, ResolvedRoute, ResolvedRouteHandler,
    RouteConflict, RouteConflictKind, RouteObserver, RouteResolutionOptions, RouteTree,
    RouteTreeChild, RouteTreeEntry, RouteTreeNode, RouterModule, Routes,
};
pub use security::cors::{CorsOptions, CorsOrigins};
pub use services::{
    CreateDecoratorOptions, MetadataTarget, MetadataTransform, MetadataValue,
    OptionalMetadataTransform, ReflectableDecorator, Reflector, TypedReflectableDecorator,
};

#[cfg(test)]
mod unit_tests;

pub use router::route_params_factory::{NextCallback, NextControl};
pub use router::router_execution_context::{IntoNativeResponse, RouteFailure};

pub use hooks::shutdown_signals::{ShutdownSignal, ShutdownSubscription, defaultShutdownSignals};

pub use adapters::{
    StoredUpload, StoredUploads, StreamingUploadStorage, StreamingUploadStorageSelector,
    TemporaryUploadFile, TemporaryUploadStorage, UploadBeginFuture, UploadMetadata, UploadStorage,
    UploadStorageResult, UploadStorageSelector, UploadStoreFuture, UploadStream, UploadWriteFuture,
};
