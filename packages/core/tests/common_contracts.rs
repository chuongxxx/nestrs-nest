#![allow(non_snake_case)]
use nest_common::pipes::ArrayItemType;
use nest_common::{
    BadRequestException, ClassSerializerContextOptions, ClassSerializerInterceptor,
    ConfigurableModuleAsyncOptions, ConfigurableModuleBuilder, ConfigurableModuleBuilderOptions,
    ConsoleLogger, ConsoleLoggerOptions, Controller, FileTypeValidatorOptions,
    HttpExceptionOptions, HttpStatus, InjectionToken, MaxFileSizeValidatorOptions, Module,
    OptionalFactoryDependency, ParseArrayOptions, ParseArrayPipe, ParseBoolPipe, ParseDatePipe,
    ParseEnumPipe, ParseFileOptions, ParseFilePipeBuilder, ParseFloatPipe, ParseIntPipe,
    ParseUUIDPipe, PipeOptions, RedactOptions, SerializeOptions, StandardSchema,
    StandardSchemaIssue, StandardSchemaValidationPipe, StandardSchemaValidationPipeOptions,
    StreamableFile, StreamableFileOptions, ValidationPipe, ValidationPipeOptions, filterLogLevels,
};
use nest_core::{
    HttpError, Json, NestFactory, NestFactoryOptions,
    adapters::{HttpRequest, HttpResponse, HttpValue, HyperHttpAdapter, MemoryHttpAdapter},
    helpers::json_value::to_json,
    injector::instance_wrapper::Instance,
    interfaces::module_definition_interface::{ModuleMetadata, NativeModule},
    pipes::pipes_consumer::PipeArgumentMetadata,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    any::TypeId,
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn responseBody(response: HttpResponse) -> Value {
    let response = response.body.expect("response body");
    if let Some(value) = response.downcast_ref::<Value>() {
        return value.clone();
    }
    to_json(response.downcast_ref::<HttpValue>().expect("HTTP value")).unwrap()
}

#[derive(Default)]
struct CommonController;

struct FailingFile;
impl nest_core::BodySource for FailingFile {
    fn next(&mut self) -> nest_core::router::streaming_body::ChunkFuture<'_> {
        Box::pin(async { Err("read failed".into()) })
    }
    fn cancel(&mut self) {}
}

fn schemaSerializer() -> nest_common::NestInterceptor {
    let schema = StandardSchema::new(|value, _| async move {
        let value = value.downcast_ref::<HttpValue>().unwrap();
        let mut visible = BTreeMap::new();
        if let Some(name) = value.property("name") {
            visible.insert("name".into(), name);
        }
        Ok(Arc::new(HttpValue::Object(visible)) as Instance)
    });
    nest_common::StandardSchemaSerializerInterceptor::withOptions(
        Arc::new(nest_core::Reflector::new()),
        nest_common::StandardSchemaSerializerInterceptorOptions {
            schema: Some(schema),
            validateOptions: None,
        },
    )
    .interceptor()
}
#[Controller(path = "common")]
impl CommonController {
    #[Get("schema")]
    #[UseInterceptors(schemaSerializer())]
    fn withSchema(&self) -> Json<Value> {
        Json(json!({"name":"visible","secret":true}))
    }

    #[Get("bad-file")]
    fn failingFile(&self) -> StreamableFile {
        StreamableFile::fromStream(
            nest_core::StreamingBody::new(FailingFile),
            StreamableFileOptions::default(),
        )
        .setErrorLogger(Arc::new(|_| {}))
    }

    #[Get("number/:id")]
    #[UsePipes(ParseIntPipe::new(PipeOptions {
        errorHttpStatusCode: Some(HttpStatus::UNPROCESSABLE_ENTITY),
        ..Default::default()
    }).pipe())]
    fn number(&self, #[Param("id")] id: i64) -> i64 {
        id
    }

    #[Get("visible")]
    #[UseInterceptors(Di(ClassSerializerInterceptor))]
    #[SetMetadata("class_serializer:options", SerializeOptions(ClassSerializerContextOptions {
        excludePrefixes: vec!["_".into()],
        ..Default::default()
    }))]
    fn visible(&self) -> Json<Value> {
        Json(json!({"name":"visible","_secret":"private","children":[{"_internal":true,"id":1}]}))
    }

    #[Get("file")]
    #[HttpCode(202)]
    #[Header("Content-Type", "text/plain")]
    fn file(&self) -> StreamableFile {
        StreamableFile::new(
            b"hello".to_vec(),
            StreamableFileOptions {
                disposition: vec!["attachment; filename=common.txt".into()],
                ..Default::default()
            },
        )
    }

    #[Get("exception")]
    fn exception(&self) -> Result<String, HttpError> {
        Err(BadRequestException::withOptions(
            "invalid",
            "Bad Request",
            HttpExceptionOptions {
                errorCode: Some("E_COMMON".into()),
                ..Default::default()
            },
        )
        .into())
    }
}
#[derive(Default)]
#[Module(controllers = [CommonController])]
struct TestModule;

#[tokio::test]
async fn common_pipes_exceptions_and_metadata_use_the_live_router() {
    let app = NestFactory::create(
        &TestModule::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let schema = app
        .dispatch(HttpRequest::new("GET", "/common/schema"))
        .await
        .unwrap();
    assert_eq!(responseBody(schema), json!({"name":"visible"}));
    let failed_file = app
        .dispatch(HttpRequest::new("GET", "/common/bad-file"))
        .await
        .unwrap();
    assert_eq!(failed_file.status, Some(400));
    // Nest's default StreamableFile handler hides the underlying I/O error.
    assert_eq!(responseBody(failed_file), "Bad Request");
    let ok = app
        .dispatch(HttpRequest::new("GET", "/common/number/12"))
        .await
        .unwrap();
    assert_eq!(ok.status, Some(200));
    assert_eq!(responseBody(ok), json!(12));
    let rejected = app
        .dispatch(HttpRequest::new("GET", "/common/number/1e2"))
        .await
        .unwrap();
    assert_eq!(rejected.status, Some(422));
    assert_eq!(
        responseBody(rejected),
        json!({
            "message": "Validation failed (numeric string is expected)",
            "error": "Unprocessable Entity",
            "statusCode": 422
        })
    );
    let serialized = app
        .dispatch(HttpRequest::new("GET", "/common/visible"))
        .await
        .unwrap();
    assert_eq!(
        responseBody(serialized),
        json!({"name":"visible","children":[{"id":1}]})
    );
    let exception = app
        .dispatch(HttpRequest::new("GET", "/common/exception"))
        .await
        .unwrap();
    assert_eq!(exception.status, Some(400));
    assert_eq!(responseBody(exception)["errorCode"], "E_COMMON");
    app.close().await.unwrap();
}

#[tokio::test]
async fn streamable_file_preserves_status_and_declared_headers_on_the_wire() {
    let app = NestFactory::create(
        &TestModule::definition(),
        NestFactoryOptions::default(),
        Arc::new(HyperHttpAdapter),
    )
    .await
    .unwrap();
    let address = app
        .listenWithOptions(0, "127.0.0.1", nest_core::HttpServerOptions::default())
        .await
        .unwrap();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket
        .write_all(b"GET /common/file HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 202"));
    assert!(headers.contains("content-disposition: attachment; filename=common.txt"));
    assert!(headers.contains("content-type: text/plain"));
    assert!(headers.contains("content-length: 5"));
    assert_eq!(body, "hello");
    app.close().await.unwrap();
}

#[tokio::test]
async fn scalar_and_array_pipes_follow_upstream_input_rules() {
    let text = |value: &str| HttpValue::String(value.into());
    assert!(ParseFloatPipe::default().transform(&text(" 12")).is_err());
    assert_eq!(
        ParseFloatPipe::default().transform(&text("1.2e2")).unwrap(),
        HttpValue::Number(120.0)
    );
    assert!(ParseBoolPipe::default().transform(&text("TRUE")).is_err());
    assert_eq!(
        ParseBoolPipe::default().transform(&text("false")).unwrap(),
        HttpValue::Bool(false)
    );
    assert!(
        ParseDatePipe::default()
            .transform(&text("2024-02-30"))
            .is_err()
    );
    assert!(
        ParseDatePipe::default()
            .transform(&text("2024-02-29T11:30:00Z"))
            .unwrap()
            .is_some()
    );
    assert!(
        ParseUUIDPipe::default()
            .transform(&text("00000000-0000-0000-0000-000000000000"))
            .is_ok()
    );
    assert!(
        ParseUUIDPipe::default()
            .transform(&text("00000000-0000-9000-8000-000000000000"))
            .is_err()
    );
    let enumeration = ParseEnumPipe::new([HttpValue::Number(1.0)], PipeOptions::default());
    assert_eq!(
        enumeration.transform(&text("1")).unwrap(),
        HttpValue::Number(1.0)
    );
    assert!(enumeration.transform(&text("01")).is_err());
    let pipe = ParseArrayPipe::new(ParseArrayOptions {
        items: ArrayItemType::Number,
        stopAtFirstError: Some(false),
        ..Default::default()
    });
    let result = pipe.transform(&text("1,2,3")).await.unwrap();
    assert_eq!(to_json(&result).unwrap(), json!([1, 2, 3]));
    let error = pipe.transform(&text("x,2,y")).await.unwrap_err();
    let HttpError::Exception { response, .. } = error.responseError() else {
        panic!("structured validation error expected");
    };
    assert_eq!(
        to_json(response).unwrap()["message"],
        json!(["[0] item must be a number", "[2] item must be a number"])
    );
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Dto {
    name: String,
}

#[tokio::test]
async fn dto_and_standard_schema_use_metadata_and_preserve_issue_messages() {
    let mut metadata = PipeArgumentMetadata {
        r#type: "body",
        data: None,
        metatype: Some(TypeId::of::<Dto>()),
        schema: None,
    };
    let result = ValidationPipe::new(ValidationPipeOptions {
        transform: true,
        ..Default::default()
    })
    .withDto::<Dto>()
    .transform(Arc::new(json!({"name":"converted"})), &metadata)
    .unwrap();
    assert_eq!(result.downcast_ref::<Dto>().unwrap().name, "converted");

    metadata.schema = Some(
        StandardSchema::new(|input, _| async move {
            let input = input.downcast_ref::<HttpValue>().unwrap();
            assert_eq!(
                input.property("bytes"),
                Some(HttpValue::Bytes(vec![1, 2, 3]))
            );
            assert!(input.property("__proto__").is_none());
            Ok(Arc::new(input.clone()) as Instance)
        })
        .metadata(),
    );
    let input = HttpValue::Object(BTreeMap::from([
        ("bytes".into(), HttpValue::Bytes(vec![1, 2, 3])),
        ("__proto__".into(), HttpValue::Bool(false)),
    ]));
    StandardSchemaValidationPipe::default()
        .transform(Arc::new(input), &metadata)
        .await
        .unwrap();

    metadata.schema = Some(
        StandardSchema::new(|_input, _options| async {
            Err(vec![
                StandardSchemaIssue {
                    path: vec!["account".into(), "name".into()],
                    message: "required".into(),
                },
                StandardSchemaIssue {
                    path: vec![],
                    message: "omitted".into(),
                },
            ])
        })
        .metadata(),
    );
    let error = StandardSchemaValidationPipe::new(StandardSchemaValidationPipeOptions {
        maxErrorMessagesLength: Some(2),
        ..Default::default()
    })
    .transform(Arc::new(json!({})), &metadata)
    .await
    .unwrap_err();
    let HttpError::Exception { response, .. } = error.responseError() else {
        panic!("structured validation error expected");
    };
    assert_eq!(
        to_json(response).unwrap()["message"],
        json!([
            "account.name: required",
            "Further validation errors were omitted"
        ])
    );
}

#[tokio::test]
async fn file_validators_check_the_content_and_apply_the_size_boundary() {
    let mut options = FileTypeValidatorOptions::new("application/pdf");
    options.replaceMimetype = true;
    let mut builder = ParseFilePipeBuilder::default();
    let pipe = builder
        .addFileTypeValidator(options)
        .addMaxSizeValidator(MaxFileSizeValidatorOptions::new(32))
        .build(ParseFileOptions::default());
    let file = HttpValue::Object(BTreeMap::from([
        ("buffer".into(), HttpValue::Bytes(b"%PDF-1.7".to_vec())),
        ("mimetype".into(), HttpValue::String("image/png".into())),
        ("size".into(), HttpValue::Unsigned(8)),
    ]));
    assert_eq!(
        pipe.transform(file).await.unwrap().property("mimetype"),
        Some(HttpValue::String("application/pdf".into()))
    );
    let strict = builder
        .addMaxSizeValidator(MaxFileSizeValidatorOptions::new(32))
        .build(ParseFileOptions::default());
    assert!(
        strict
            .transform(HttpValue::Object(BTreeMap::from([(
                "size".into(),
                HttpValue::Unsigned(32)
            )])))
            .await
            .is_err()
    );
}

#[derive(Default)]
struct OptionsModule;
#[tokio::test]
async fn configurable_module_builds_value_and_async_options_providers() {
    let builder = ConfigurableModuleBuilder::<String>::new(
        ModuleMetadata::new::<OptionsModule>("OptionsModule"),
        ConfigurableModuleBuilderOptions {
            moduleName: Some("TestCache".into()),
            ..Default::default()
        },
    )
    .setExtras(true, |mut metadata, global| {
        metadata.global = *global;
        metadata
    })
    .setClassMethodName("forRoot");
    let host = builder.build();
    assert_eq!(
        host.ConfigurableModuleClass.asyncMethodName(),
        "forRootAsync"
    );
    assert_eq!(
        host.MODULE_OPTIONS_TOKEN,
        InjectionToken::named("TEST_CACHE_MODULE_OPTIONS")
    );
    let standalone = ConfigurableModuleBuilder::<String>::new(
        nest_common::ModuleMetadata::new::<OptionsModule>("OptionsModule"),
        ConfigurableModuleBuilderOptions {
            optionsInjectionToken: Some(host.MODULE_OPTIONS_TOKEN.clone()),
            ..Default::default()
        },
    )
    .build();
    let sync = standalone
        .ConfigurableModuleClass
        .register("direct".into())
        .into();
    let context = NestFactory::createApplicationContext(&sync, NestFactoryOptions::default())
        .await
        .unwrap();
    assert_eq!(
        context
            .get(&host.MODULE_OPTIONS_TOKEN, None)
            .unwrap()
            .one()
            .unwrap()
            .downcast_ref::<String>()
            .unwrap(),
        "direct"
    );
    context.close(None).await.unwrap();

    let source = InjectionToken::named("source");
    let mut options = ConfigurableModuleAsyncOptions::useFactory(
        vec![OptionalFactoryDependency::required(source.clone())],
        |args: Vec<Option<Instance>>| async move {
            let value = args[0]
                .as_ref()
                .and_then(|value| value.downcast_ref::<String>())
                .ok_or("expected source")?;
            Ok(format!("{value}-async"))
        },
    );
    options
        .provideInjectionTokensFrom
        .push(nest_common::Provider::value(
            source,
            "Source",
            Arc::new("ready".to_owned()),
        ));
    let dynamic = host.ConfigurableModuleClass.registerAsync(options);
    let context = NestFactory::createApplicationContext(&dynamic, NestFactoryOptions::default())
        .await
        .unwrap();
    assert_eq!(
        context
            .get(&host.MODULE_OPTIONS_TOKEN, None)
            .unwrap()
            .one()
            .unwrap()
            .downcast_ref::<String>()
            .unwrap(),
        "ready-async"
    );
    context.close(None).await.unwrap();
}

#[test]
fn console_logger_filters_levels_and_redacts_json_without_mutating_its_input() {
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = captured.clone();
    let logger = ConsoleLogger::new(ConsoleLoggerOptions {
        json: true,
        logLevels: Some(filterLogLevels(">=warn").unwrap()),
        redact: Some(RedactOptions {
            paths: vec!["users.*.password".into()],
            ..Default::default()
        }),
        writer: Some(Arc::new(move |_, message| {
            sink.lock().unwrap().push(message.to_owned())
        })),
        ..Default::default()
    });
    let value = json!({"users": [{"login":"user","password":"secret"}]});
    logger.log("filtered");
    logger.warn(value.clone());
    let captured = captured.lock().unwrap();
    assert_eq!(captured.len(), 1);
    let logged: Value = serde_json::from_str(&captured[0]).unwrap();
    assert_eq!(logged["message"]["users"][0]["password"], "[REDACTED]");
    assert_eq!(value["users"][0]["password"], "secret");
}


#[tokio::test]
async fn common_application_api_chains_configuration_and_listens_once() {
    use nest_common::{INestApplication as App, INestApplicationContext as Context};
    let definition=TestModule::definition();
    let app=NestFactory::create(&definition,NestFactoryOptions::embedded(),Arc::new(HyperHttpAdapter)).await.unwrap();
    let configured=App::setGlobalPrefixWithOptions(&app,"api",Default::default());
    let configured=App::useGlobalGuards(configured,Vec::new());
    assert!(std::ptr::eq(&app,configured));
    let context=App::getApplicationContext(configured);
    let selected=Context::selectWithOptions(context,&definition,Default::default()).await.unwrap();
    assert_eq!(selected.selectedModuleKey(),context.selectedModuleKey());
    let ready=App::init(configured).await.unwrap();
    assert!(std::ptr::eq(configured,ready));
    let mut calls=0;
    let address=App::listenWithCallback(ready,"0",Some("127.0.0.1"),||calls+=1).await.unwrap();
    assert_eq!(calls,1);
    let mut socket=tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(b"GET /api/common/number/12 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
    let mut data=String::new();
    socket.read_to_string(&mut data).await.unwrap();
    App::close(ready).await.unwrap();
    assert!(data.starts_with("HTTP/1.1 200"),"{data}");
    assert_eq!(data.split_once("\r\n\r\n").unwrap().1,"12");
}
