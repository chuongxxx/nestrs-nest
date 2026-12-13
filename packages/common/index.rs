#![allow(non_snake_case)]
#![forbid(unsafe_code)]

//! Native decorators, contracts, pipes and utilities for Nest applications.

pub mod constants;
#[doc(hidden)]
#[path = "contracts/index.rs"]
pub mod contracts;
#[path = "decorators/index.rs"]
pub mod decorators;
#[path = "enums/index.rs"]
pub mod enums;
#[path = "exceptions/index.rs"]
pub mod exceptions;
#[path = "file-stream/index.rs"]
pub mod file_stream;
#[path = "interfaces/index.rs"]
pub mod interfaces;
pub mod internal;
#[path = "module-utils/index.rs"]
pub mod module_utils;
#[path = "pipes/index.rs"]
pub mod pipes;
#[path = "serializer/index.rs"]
pub mod serializer;
#[path = "services/index.rs"]
pub mod services;
#[path = "utils/index.rs"]
pub mod utils;

pub use contracts::enhancers::InterceptorClass;
pub use contracts::{
    execution_context_host::ExecutionContextHost,
    http::{
        Headers, HttpRequest, HttpResponse, HttpValue, RequestCancellation, RequestLifetime,
        ResponseRef,
    },
    http_error::{HttpError, TypedHttpError},
    instance::Instance,
    interceptor::{NativeResultStream, NativeValueStream},
    json_value::Json,
    metadata::{MetadataReader, MetadataTarget, MetadataValue, NativeMetadataEntry},
    native_response::{IntoNativeResponse, RouteFailure},
    streaming_body::{BodyAbortSignal, BodySource, StreamingBody, WebResponse},
};
pub use decorators::*;
pub use enums::*;
pub use exceptions::*;
pub use file_stream::*;
pub use interfaces::modules::{ClassProvider, ExistingProvider, FactoryProvider, ValueProvider};
pub use interfaces::{
    Abstract, ArgumentMetadata, ArgumentsHost, BeforeApplicationShutdown, CallHandler, CallHandlerExt, CanActivate,
    ContentSecurityPolicyDirectiveValue, ContentSecurityPolicyOptions, ContextType,
    CookieSerializeOptions, CookiesOptions, CorsOptions, CorsOptionsDelegate, CorsSetting,
    CsrfProtectionOptions, DynamicModule, ExceptionFilter, ExceptionFilterClass, ExecutionContext,
    ForwardReference, GetOrResolveOptions, GlobalPrefixOptions, HttpArgumentsHost,
    HttpExceptionBody, HttpExceptionBodyMessage, HttpRedirectResponse, HttpResponseWriter, HttpServer, HttpsOptions,
    INestApplication, INestApplicationContext, INestMicroservice, ITransportServer, InjectionToken,
    IntrospectionResult, MessageEvent, MiddlewareConsumer, ModuleMetadata, NativeController,
    NativeInjectable, NativeModule, NestApplicationOptions, NestHybridApplicationOptions,
    NestInterceptor, NestMiddleware, NestModule, OnApplicationBootstrap, OnApplicationShutdown,
    OnModuleDestroy, OnModuleInit, OptionalFactoryDependency, Paramtype, PipeTransform,
    PipeTransformClass, PreRequestHook, Provider, RawBodyRequest, ReferrerPolicyToken,
    RouteConflictPolicy, RouteConflictPolicyLevel, RouteResolutionStrategy, RpcArgumentsHost,
    RpcExceptionFilter, Scope, ScopeOptions, SecurityHeadersOptions, SelectOptions,
    ShutdownHooksOptions, Type, VERSION_NEUTRAL, VersioningOptions, WebSocketAdapter, WebSocketLifecycle,
    WsArgumentsHost, WsExceptionFilter, WsMessageHandler,
};
pub use module_utils::*;
pub use pipes::*;
pub use serializer::*;
pub use services::*;
pub use utils::*;
