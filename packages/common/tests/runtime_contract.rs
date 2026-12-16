use nest_common::{
    contracts::streaming_body::{ChunkFuture, isStreamingBodyConsumed, openStreamingBody},
    utils::{load_package::*, mapStreamingBody},
    *,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn run<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(future)
}

#[test]
fn loaders_share_successes_and_retry_optional_failures() {
    run(async {
        let name = "common-test-package";
        assert!(loadPackageCached::<usize>(name).is_err());
        assert_eq!(
            tryLoadPackage::<usize>(name, async { Err("missing".into()) }).await,
            None
        );
        assert_eq!(
            loadPackage(name, "test", async { Ok(42usize) })
                .await
                .unwrap(),
            42
        );
        assert_eq!(
            loadPackageSync::<usize>(name, "test", || panic!()).unwrap(),
            42
        );
        assert_eq!(
            tryLoadPackage::<usize>(name, async { panic!() }).await,
            Some(42)
        );
        assert_eq!(loadPackageCached::<usize>(name).unwrap(), 42);
        assert_eq!(
            loadPackageSync(name, "test", || Ok("different type")).unwrap(),
            "different type"
        );
    });
}
#[test]
fn concurrent_imports_publish_one_instance() {
    let start = Arc::new(std::sync::Barrier::new(8));
    let count = Arc::new(AtomicUsize::new(0));
    let threads: Vec<_> = (0..8)
        .map(|i| {
            let start = start.clone();
            let count = count.clone();
            std::thread::spawn(move || {
                start.wait();
                loadPackageSync("shared-import", "test", || { count.fetch_add(1, Ordering::SeqCst); Ok(Arc::new(i)) }).unwrap()
            })
        })
        .collect();
    let values: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(values.iter().all(|v| Arc::ptr_eq(v, &values[0])));
    assert_eq!(count.load(Ordering::SeqCst), 1);
}
#[test]
fn thresholds_keep_operators_in_errors() {
    assert_eq!(
        filterLogLevels(" >= WARN ").unwrap(),
        [LogLevel::Warn, LogLevel::Error, LogLevel::Fatal]
    );
    assert!(filterLogLevels(">fatal").unwrap().is_empty());
    assert_eq!(
        filterLogLevels(" >= BAD ").unwrap_err(),
        "parse error (unknown log level): >=bad"
    );
}
#[test]
fn builder_branches_and_applies_extras_for_both_methods() {
    struct Options;
    let parent = ConfigurableModuleBuilder::<Options>::new(
        ModuleMetadata::new::<()>("Example"),
        ConfigurableModuleBuilderOptions {
            moduleName: Some("ExampleService".into()),
            ..Default::default()
        },
    );
    let host = parent
        .clone()
        .setExtras(true, |mut module, global| {
            module.global = *global;
            module
        })
        .setClassMethodName("forRoot")
        .build();
    assert_eq!(
        host.MODULE_OPTIONS_TOKEN,
        InjectionToken::named("EXAMPLE_SERVICE_MODULE_OPTIONS")
    );
    assert_eq!(
        parent.build().ConfigurableModuleClass.classMethodName(),
        "register"
    );
    let class = host.ConfigurableModuleClass;
    assert!(class.call("register", Options).is_err());
    let options = ConfigurableModuleAsyncOptions::useFactory(vec![], |_| async { Ok(Options) });
    for def in [
        class.call("forRoot", Options).unwrap(),
        class.callAsync("forRootAsync", options).unwrap(),
    ] {
        let DynamicModule::Dynamic(module) = def else {
            panic!()
        };
        assert!(module.global);
        assert_eq!(module.providers[0].token, host.MODULE_OPTIONS_TOKEN);
    }
}
struct Source(Arc<AtomicUsize>, usize);
impl BodySource for Source {
    fn setSsePendingDataLength(&mut self, limit: usize) {
        self.1 = limit
    }
    fn next(&mut self) -> ChunkFuture<'_> {
        Box::pin(async move {
            assert_eq!(self.1, 9);
            Ok(Some(HttpValue::Null))
        })
    }
    fn cancel(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn mapping_opens_lazily_and_cancels_on_projection_failure() {
    let calls = Arc::new(AtomicUsize::new(0));
    let body = StreamingBody::new(Source(calls.clone(), 0));
    let project = Arc::new(|_| {
        Box::pin(async { Err("projection".into()) })
            as nest_common::utils::map_streaming_body::MapChunkFuture
    });
    let mapped = mapStreamingBody(&body, project.clone()).unwrap();
    let mut it = openStreamingBody(&mapped).unwrap();
    assert!(!isStreamingBodyConsumed(&body));
    it.setSsePendingDataLength(9);
    assert_eq!(run(it.next()).unwrap_err(), "projection");
    assert!(isStreamingBodyConsumed(&body));
    let consumed = mapStreamingBody(&body, project).unwrap();
    assert!(isStreamingBodyConsumed(&consumed));
    drop(it);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn structured_logger_preserves_context_and_redacts_before_output() {
    use serde_json::json;
    let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
    let capture = lines.clone();
    let logger = ConsoleLogger::new(ConsoleLoggerOptions {
        json: true,
        logLevels: Some(LOG_LEVELS.to_vec()),
        writer: Some(Arc::new(move |_, line| {
            capture.lock().unwrap().push(line.to_owned())
        })),
        redact: Some(RedactOptions {
            paths: vec!["token".into()],
            ..Default::default()
        }),
        ..Default::default()
    });
    let sink: &dyn LoggerService = &logger;
    sink.writeArgs(
        LogLevel::Error,
        vec![
            json!("bad"),
            json!({"token":"secret","id":1}),
            json!({"id":2}),
            json!("trace"),
            json!("Orders"),
        ],
    );
    sink.setLogLevels(vec![LogLevel::Fatal]);
    sink.warn(json!("hidden"));
    sink.fatal(json!("visible"));
    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 2);
    assert!(!lines[0].contains("secret"));
    let first: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
    assert_eq!(first["params"], json!({"id":2,"token":"[REDACTED]"}));
    assert_eq!(first["context"], "Orders");
    assert_eq!(first["stack"], "trace");
}
#[test]
fn primitive_conversion_is_scoped_to_named_parameters() {
    use nest_common::contracts::pipe::PipeArgumentMetadata;
    use std::any::TypeId;
    let pipe = ValidationPipe::new(ValidationPipeOptions {
        transform: true,
        ..Default::default()
    });
    let convert = |input: HttpValue, ty, name: &str| {
        let metadata = PipeArgumentMetadata {
            r#type: "query",
            data: Some(name.into()),
            schema: None,
            metatype: Some(ty),
        };
        pipe.transform(Arc::new(input), &metadata)
            .unwrap()
            .downcast::<HttpValue>()
            .unwrap()
    };
    for (text, expected) in [
        (" 0x20 ", 32.),
        ("0o10", 8.),
        ("0b11", 3.),
        ("", 0.),
        ("2e2", 200.),
    ] {
        assert_eq!(
            *convert(HttpValue::String(text.into()), TypeId::of::<f64>(), "x"),
            HttpValue::Number(expected)
        );
    }
    assert_eq!(
        *convert(HttpValue::Null, TypeId::of::<bool>(), "x"),
        HttpValue::Null
    );
    assert_eq!(
        *convert(HttpValue::Bool(true), TypeId::of::<f64>(), "x"),
        HttpValue::Number(1.)
    );
    assert_eq!(
        *convert(HttpValue::Bool(true), TypeId::of::<f64>(), ""),
        HttpValue::Bool(true)
    );
    assert_eq!(
        *convert(
            HttpValue::Array(vec![
                HttpValue::Number(2.),
                HttpValue::Null,
                HttpValue::Bool(true)
            ]),
            TypeId::of::<String>(),
            "x"
        ),
        HttpValue::String("2,,true".into())
    );
}
#[test]
fn array_numbers_reject_empty_boolean_and_radix_literals() {
    let pipe = ParseArrayPipe::new(ParseArrayOptions {
        items: ArrayItemType::Number,
        ..Default::default()
    });
    assert_eq!(
        run(pipe.transform(&HttpValue::String("\u{feff}1, 2,-3.5,1e3,01,+4,.5".into()))).unwrap(),
        HttpValue::Array([1.,2.,-3.5,1000.,1.,4.,0.5].into_iter().map(HttpValue::Number).collect())
    );
    for bad in ["true","false","[2]"," ","Infinity","-Infinity","0x10","0b11","0o17"," 0XAB","0O7","0B1","\u{85}1"] {
        let error=run(pipe.transform(&HttpValue::String(format!("1,{bad}")))).unwrap_err();
        assert_eq!(error.status(),400);
        assert!(format!("{error:?}").contains("[1] item must be a number"),"{bad}: {error:?}");
    }
    for invalid in ["1,  ", "true", "1e309", "[2]"] {
        assert!(run(pipe.transform(&HttpValue::String(invalid.into()))).is_err());
    }
}

#[test]
fn dto_transformers_work_with_sync_and_async_validation() {
    use nest_common::{
        contracts::pipe::PipeArgumentMetadata,
        interfaces::{ClassTransformOptions, TransformerPackage},
    };
    use serde_json::{Value, json};
    struct User(String);
    struct Transform;
    impl TransformerPackage<User> for Transform {
        fn plainToInstance(
            &self,
            input: Value,
            options: &ClassTransformOptions,
        ) -> Result<User, String> {
            assert_eq!(options.groups, ["admin"]);
            assert!(input.get("__proto__").is_none());
            Ok(User(
                input["name"].as_str().ok_or("missing name")?.trim().into(),
            ))
        }
        fn classToPlain(&self, user: &User, _: &ClassTransformOptions) -> Result<Value, String> {
            Ok(json!({"name":user.0}))
        }
    }
    let metadata = PipeArgumentMetadata {
        r#type: "body",
        metatype: Some(std::any::TypeId::of::<User>()),
        data: None,
        schema: None,
    };
    let options = ClassTransformOptions {
        groups: vec!["admin".into()],
        ..Default::default()
    };
    let pipe = ValidationPipe::new(ValidationPipeOptions {
        transform: true,
        ..Default::default()
    });
    let sync = pipe.clone().withPackages::<User>(
        Transform,
        options.clone(),
        |user: &User, _: &ValidatorOptions| {
            assert_eq!(user.0, "alice");
            vec![]
        },
    );
    let asynchronous = pipe.withAsyncPackages::<User>(
        Transform,
        options,
        |user: Arc<User>, _: ValidatorOptions| async move {
            assert_eq!(user.0, "alice");
            vec![]
        },
    );
    for pipe in [sync, asynchronous] {
        let user = run(pipe.transformAsync(
            Arc::new(json!({"__proto__":{},"name":" alice "})),
            &metadata,
        ))
        .unwrap();
        assert_eq!(user.downcast_ref::<User>().unwrap().0, "alice");
    }
}
#[test]
fn serde_transform_applies_prefixes_inside_arrays_both_ways() {
    use nest_common::interfaces::{ClassTransformOptions, SerdeTransformer, TransformerPackage};
    use serde_json::{Value, json};
    let options = ClassTransformOptions {
        excludePrefixes: vec!["_".into()],
        ..Default::default()
    };
    let input = json!({"items":[{"_private":"hidden","name":"bob"}]});
    let dto: Value = SerdeTransformer
        .plainToInstance(input.clone(), &options)
        .unwrap();
    assert_eq!(dto, json!({"items":[{"name":"bob"}]}));
    assert_eq!(
        SerdeTransformer.classToPlain(&input, &options).unwrap(),
        dto
    );
}

#[test]
fn sparse_forms_are_compacted_before_schema_validation() {
    use nest_common::{contracts::pipe::PipeArgumentMetadata, utils::close_array_gaps::FormValue};
    let form = FormValue::Sparse(
        [
            (1, FormValue::Leaf(HttpValue::Null)),
            (
                u32::MAX - 1,
                FormValue::Object(
                    [
                        (
                            "constructor".into(),
                            FormValue::Leaf(HttpValue::Bool(false)),
                        ),
                        ("id".into(), FormValue::Leaf(HttpValue::Number(1.))),
                    ]
                    .into(),
                ),
            ),
        ]
        .into(),
    );
    let schema = StandardSchema::new(|input, _| async move { Ok(input) });
    let metadata = PipeArgumentMetadata {
        r#type: "body",
        metatype: None,
        data: None,
        schema: Some(schema.metadata()),
    };
    let output =
        run(StandardSchemaValidationPipe::default().transform(Arc::new(form), &metadata)).unwrap();
    assert_eq!(
        output.downcast_ref::<HttpValue>().unwrap(),
        &HttpValue::Array(vec![
            HttpValue::Null,
            HttpValue::Object([("id".into(), HttpValue::Number(1.))].into())
        ])
    );
}
#[test]
fn file_validators_enforce_boundaries_and_message_precedence() {
    let mut file = IFile::default();
    file.insert("size".into(), HttpValue::Number(8.));
    let size = MaxFileSizeValidator::new(
        MaxFileSizeValidatorOptions::new(8).withMessage(|limit| format!("limit {limit}")),
    );
    assert!(!size.isValid(Some(&file)));
    assert_eq!(size.buildErrorMessage(Some(&file)), "limit 8");
    file.insert("mimetype".into(), HttpValue::String("audio/wavpack".into()));
    let mut options = FileTypeValidatorOptions::new("audio/wav");
    options.skipMagicNumbersValidation = true;
    let ty = FileTypeValidator::new(options);
    assert!(!run(ty.isValid(Some(&mut file))));
    assert!(ty.buildErrorMessage(Some(&file)).contains("audio/wavpack"));
}

// Calendar cases from nestjs/nest v12.6.3 packages/common/test/pipes/parse-date.pipe.spec.ts.
#[test]
fn upstream_calendar_boundaries() {
    let pipe = ParseDatePipe::default();
    for value in [
        "2024-02-30",
        "2023-02-29",
        "2024-04-31",
        "2100-02-29",
        "2024-02-30T10:00:00Z",
        "2024-06-31T10:00:00+09:00",
        "+002024-02-30",
        "2024/02/30",
        "2023/02/29",
        "2024/04/31",
        "2024.02.30",
        "02/30/2024",
        "02/29/2023",
        "04/31/2024",
        "2/30/2024",
        "2024/2/30",
        "2024-2-30",
        "4.31.2024",
        "Feb 30, 2024",
        "feb 30 2024",
        "February 30 2024",
        "Feb 29, 2023",
        "Apr 31 2024 10:00",
        "Sept 31 2024",
        "30 Feb 2024",
        "30-Feb-2024",
        "2024-Feb-30",
        "Fri Feb 30 2024 10:00:00 GMT+0300",
        "Thu, 30 Feb 2024 10:00:00 GMT",
        "2024 02 30",
        "02 30 2024",
        "2024,02,30",
        "02, 30, 2024",
        "Fri 02/30/2024",
        "Fri, 2024-02-30",
        "Friday 2024/04/31",
        "Feb.30.2024",
        "Feb,30,2024",
        "30.Feb.2024",
        "2024.Feb.30",
        "Thu 2024 sept 31",
        "Thu 2023 Feb 29",
        "Fri, 2024 Feb 30",
        "Friday 2024-Feb-30",
        "Sun 2024 Sep 31 10:00",
        "Sun 2024 Feb 30 10:00:00 GMT+0300",
        "Thursday 2024.Apr.31",
        "Wed 2100 Feb 29",
        "4/31/24",
        "02/30/24",
        "2/29/23",
        "2/29/49",
        "04-31-24",
        "4.31.24",
        "4/31/24 10:00 PM",
        "Apr 31, 24",
        "Feb 29 23",
        "31-Apr-24",
        "30 Feb 24",
        "04 31 24",
        "Fri 2/30/24",
        "Feb 30",
        "30 Feb",
        "Feb-30",
        "30-Feb",
        "Thu Feb 30",
        "Sep 31",
        "Feb,30",
        "Feb.30",
        "Thu, Feb 30",
        "Feb 29",
        "2/30",
        "02/30",
        "02-30",
        "2.30",
        "4/31",
        "Fri 2/30",
        "2/29",
    ] {
        assert!(
            pipe.transform(&HttpValue::String(value.into())).is_err(),
            "{value}"
        );
    }
    for value in [
        "2024-02-29",
        "2000-02-29",
        "2023-02-28",
        "2024-04-30",
        "2024-12-31T23:59:59Z",
        "2024/02/29",
        "2023/02/28",
        "2024/04/30",
        "2024.02.29",
        "02/29/2024",
        "02/28/2023",
        "2/29/2024",
        "2024/2/29",
        "2024-4-30",
        "Feb 29, 2024",
        "February 29 2024",
        "Feb 28, 2023",
        "Apr 30 2024 10:00",
        "Sept 30 2024",
        "Dec 31, 2024",
        "29 Feb 2024",
        "2024-Feb-29",
        "Thu Feb 29 2024 10:00:00 GMT+0300",
        "Thu, 29 Feb 2024 10:00:00 GMT",
        "2024 02 29",
        "02 29 2024",
        "2024,04,30",
        "02, 29, 2024",
        "Thu 02/29/2024",
        "Thu, 2024-02-29",
        "Tuesday 2024/04/30",
        "Feb.29.2024",
        "Feb,29,2024",
        "29.Feb.2024",
        "2024.Feb.29",
        "Thu 2024 Sept 30",
        "Thu 2024 Feb 29",
        "Friday 2024-Feb-29",
        "Fri, 2024 Feb 29",
        "Sun 2024 Sep 30 10:00",
        "Sun 2024 Feb 29 10:00:00 GMT+0300",
        "Thursday 2024.Apr.30",
        "Wed 2000 Feb 29",
        "Tue, 2024 02 29",
        "Tue, 2024/02/29",
        "4/30/24",
        "2/29/24",
        "2/29/00",
        "2/29/96",
        "12/31/99",
        "4/30/24 10:00 PM",
        "Feb 29, 24",
        "29-Feb-24",
        "Feb 29 10:00 2024",
        "29 Feb 10:00 2024",
        "04 30 24",
        "Thu 2/29/24",
        "99-Jan-20",
        "99 Jan 20",
        "99, Jan, 20",
        "99.Jan.20",
        "50-Feb-27",
        "Feb 28",
        "28 Feb",
        "30 Mar",
        "Apr 30",
        "Feb,28",
        "28.Feb",
        "Feb 28 10:00",
        "2/28",
        "02-28",
        "4/30",
        "12/31",
        "2/28 10:00",
    ] {
        assert!(
            pipe.transform(&HttpValue::String(value.into())).is_ok(),
            "{value}"
        );
    }
    let parse = |value: &str| {
        pipe.transform(&HttpValue::String(value.into()))
            .unwrap()
            .unwrap()
    };
    assert_eq!(
        parse("Thu Feb 29 2024 10:00:00 GMT+0300"),
        parse("2024-02-29T07:00:00Z")
    );
    assert_eq!(parse("4/30/24 10:00 PM"), parse("2024-04-30T22:00"));
}

#[test]
fn decorators_preserve_paths_schema_pipes_and_token_kinds() {
    use nest_common::{
        contracts::{parameter_metadata::ParamMetadata, pipe::PipeTransform},
        utils::{
            parameter_decorator_options::ParameterDecoratorOptions,
            shared::{isFunction, isSymbol},
        },
    };
    assert_eq!(Get("").path, ["/"]);
    assert_eq!(Get(vec![String::new()]).path, [""]);
    assert_eq!(Post("compose").method, "POST");
    assert_eq!(HttpCode(201), 201);
    let pipe: PipeTransform = Arc::new(|input, _| Box::pin(async move { Ok(input) }));
    let schema: Instance = Arc::new("page");
    let param: ParamMetadata = Body(1, None, vec![pipe.clone()])
        .withOptions(ParameterDecoratorOptions {
            data: Some("title".into()),
            schema: Some(schema.clone()),
            pipes: Some(vec![pipe.clone()]),
        })
        .into();
    assert_eq!(param.index, 1);
    assert_eq!(param.data.as_deref(), Some("title"));
    assert!(Arc::ptr_eq(param.schema.as_ref().unwrap(), &schema));
    assert_eq!(param.pipes.len(), 2);
    assert!(isSymbol(&InjectionToken::Symbol(10)));
    assert!(!isSymbol(&InjectionToken::named("10")));
    assert!(isFunction(&(Arc::new(pipe) as Instance)));
    assert!(!isFunction(&schema));
}
#[test]
fn interrupted_file_is_aborted_and_does_not_expose_internal_path() {
    use std::sync::Mutex;
    struct Writer(AtomicUsize);
    impl HttpResponseWriter for Writer {
        fn reply(
            &self,
            response: &ResponseRef,
            body: Option<Instance>,
            status: Option<u16>,
        ) -> Result<(), String> {
            let mut output = response.lock().unwrap();
            output.body = body;
            output.status = status;
            Ok(())
        }
        fn end(&self, _: &ResponseRef) -> Result<(), String> {
            panic!("truncated response must not end normally")
        }
        fn isHeadersSent(&self, r: &ResponseRef) -> bool {
            r.lock().unwrap().sent
        }
        fn isDestroyed(&self, _: &ResponseRef) -> bool {
            self.0.load(Ordering::SeqCst) > 0
        }
        fn destroy(&self, _: &ResponseRef) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let writer = Writer(AtomicUsize::new(0));
    let file = StreamableFile::new(Vec::new(), Default::default());
    let response = Arc::new(Mutex::new(Default::default()));
    for sent in [false, true, true] {
        let response: &ResponseRef = &response;
        response.lock().unwrap().sent = sent;
        file.errorHandler()("private/path", response, &writer).unwrap();
    }
    let response = response.lock().unwrap();
    assert_eq!(response.status, Some(400));
    assert_eq!(
        response
            .body
            .as_ref()
            .unwrap()
            .downcast_ref::<HttpValue>()
            .unwrap(),
        &HttpValue::String("Bad Request".into())
    );
    assert_eq!(writer.0.load(Ordering::SeqCst), 1);
}

#[test]
fn array_dtos_keep_each_grouped_error_and_stop_at_runtime_failures() {
    use serde_json::{Value, json};
    let items = ValidationPipe::new(ValidationPipeOptions {
        transform: true,
        errorFormat: ValidationErrorFormat::Grouped,
        ..Default::default()
    })
    .withValidator::<Value>(|value, _| {
        if value["ok"] == true {
            vec![]
        } else {
            vec![
                ValidationError::new("name", "required"),
                ValidationError::new("role", "unknown"),
            ]
        }
    });
    let array = ParseArrayPipe::new(ParseArrayOptions {
        items: ArrayItemType::dto::<Value>(items),
        stopAtFirstError: Some(false),
        ..Default::default()
    });
    let ok = HttpValue::String(json!({"ok":true}).to_string());
    let err = run(array.transform(&HttpValue::Array(vec![
        ok.clone(),
        HttpValue::String("{}".into()),
    ])))
    .unwrap_err();
    let HttpError::Exception {
        response: HttpValue::Object(body),
        ..
    } = err.responseError()
    else {
        panic!("{err:?}")
    };
    assert_eq!(
        body["message"],
        HttpValue::Array(vec![
            HttpValue::String("[1] name: required".into()),
            HttpValue::String("[1] role: unknown".into())
        ])
    );
    assert!(run(array.transform(&HttpValue::Array(vec![ok]))).is_ok());
    let failing = ValidationPipe::new(ValidationPipeOptions {
        exceptionFactory: Some(Arc::new(|_| HttpError::Unknown("internal".into()))),
        ..Default::default()
    })
    .withValidator::<Value>(|_, _| vec![ValidationError::new("name", "required")]);
    let array = ParseArrayPipe::new(ParseArrayOptions {
        items: ArrayItemType::dto::<Value>(failing),
        stopAtFirstError: Some(false),
        ..Default::default()
    });
    assert_eq!(
        run(array.transform(&HttpValue::String("{}".into()))).unwrap_err(),
        HttpError::Unknown("internal".into())
    );
}

#[test]
fn existing_loggers_follow_levels_and_buffer_without_recursive_overrides() {
    use std::sync::Mutex;
    let lines = Arc::new(Mutex::new(Vec::new()));
    let capture = lines.clone();
    let logger = Logger::withOptions(
        "Pages",
        ConsoleLoggerOptions {
            logLevels: Some(vec![LogLevel::Fatal]),
            writer: Some(Arc::new(move |_, line| {
                capture.lock().unwrap().push(line.to_owned())
            })),
            ..Default::default()
        },
    );
    logger.log("before");
    Logger::overrideLogger(Some(Arc::new(Logger::default())));
    Logger::attachBuffer();
    logger.log("buffered");
    Logger::detachBuffer();
    assert!(lines.lock().unwrap().is_empty());
    Logger::setLogLevels(vec![LogLevel::Log]);
    assert!(Logger::isLevelEnabled(LogLevel::Log));
    assert!(lines.lock().unwrap().is_empty());
    Logger::flush();
    Logger::overrideLogger(None);
    assert!(!Logger::isLevelEnabled(LogLevel::Fatal));
    logger.fatal("disabled");
    Logger::resetOverride();
    logger.log("after");
    let all = Arc::new(Mutex::new(Vec::new()));
    let sink = all.clone();
    let output = ConsoleLogger::new(ConsoleLoggerOptions {
        writer: Some(Arc::new(move |level, _| sink.lock().unwrap().push(level))),
        logLevels: Some(LOG_LEVELS.to_vec()),
        ..Default::default()
    });
    Logger::overrideLogger(Some(Arc::new(output)));
    for instance in [&logger, Logger::global()] {
        instance.verbose("trace");
        instance.debug("debug");
        instance.log("message");
        instance.warn("warning");
        instance.error("error");
        instance.fatal("fatal");
    }
    Logger::resetOverride();
    assert_eq!(*all.lock().unwrap(), LOG_LEVELS.repeat(2));
    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains("buffered"));
}

#[test]
fn custom_file_rules_receive_files_in_order_until_first_failure() {
    struct Rule(Arc<AtomicUsize>);
    impl FileValidator for Rule {
        fn isValid<'a>(
            &'a self,
            file: Option<&'a mut IFile>,
        ) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
            Box::pin(async move {
                self.0.fetch_add(1, Ordering::SeqCst);
                file.is_some_and(|file| file.contains_key("ok"))
            })
        }
        fn buildErrorMessage(&self, _: Option<&IFile>) -> String {
            "invalid entry".into()
        }
    }
    let count = Arc::new(AtomicUsize::new(0));
    let pipe = ParseFilePipe::new(ParseFileOptions {
        validators: vec![Arc::new(Rule(count.clone()))],
        ..Default::default()
    });
    let valid = HttpValue::Object([("ok".into(), HttpValue::Bool(true))].into());
    assert!(
        run(pipe.transform(HttpValue::Array(vec![
            valid.clone(),
            HttpValue::Object(Default::default()),
            valid
        ])))
        .is_err()
    );
    assert_eq!(count.load(Ordering::SeqCst), 2);
}
#[test]
fn defaults_are_request_local_and_token_forward_refs_are_lazy() {
    let pipe = DefaultValuePipe::new(vec![1, 2]);
    let a = pipe.transform(Arc::new(()));
    let b = pipe.transform(Arc::new(f64::NAN));
    assert!(!Arc::ptr_eq(&a, &b));
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let delayed = nest_common::utils::forward_ref::forwardRefValue(move || {
        calls.fetch_add(1, Ordering::SeqCst);
        InjectionToken::named("DELAYED")
    });
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(delayed.resolve().unwrap(), InjectionToken::named("DELAYED"));
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[test]
fn custom_parameter_enhancers_see_data_schema_and_pipes_in_order() {
    use nest_common::{
        contracts::{parameter_metadata::ParamsMetadata, pipe::PipeTransform},
        utils::{
            assign_custom_metadata::assignCustomParameterMetadataWithOptions,
            parameter_decorator_options::ParameterDecoratorOptions,
        },
    };
    let mut params = ParamsMetadata::new();
    let decorator = createParamDecorator::<ParamsMetadata>(
        Arc::new(|_, _| panic!("do not execute at registration")),
        vec![Arc::new(|args, index| {
            assert_eq!(args[&index].data.as_deref(), Some("id"));
            assert!(args[&index].factory.is_some());
            assert_eq!(args[&index].pipes.len(), 1);
            assert!(args[&index].schema.is_some());
            args.get_mut(&index).unwrap().data = Some("uid".into());
        })],
    );
    let pipe: PipeTransform = Arc::new(|input, _| Box::pin(async move { Ok(input) }));
    assignCustomParameterMetadataWithOptions(
        &mut params,
        2,
        &decorator,
        ParameterDecoratorOptions {
            data: Some("id".into()),
            pipes: Some(vec![pipe]),
            schema: Some(Arc::new("user")),
        },
    );
    assert_eq!(params[&2].data.as_deref(), Some("uid"));
}

#[test]
fn factory_method_is_applied_to_class_and_existing_provider() {
    use nest_common::interfaces::modules::ProviderKind;
    #[derive(Default)]
    struct Factory;
    impl NativeInjectable for Factory {
        fn provider() -> Provider {
            Provider::class::<Self>("Factory")
        }
    }
    impl ModuleOptionsFactory<u32> for Factory {
        async fn create(self: Arc<Self>, method: String) -> Result<u32, String> {
            if method == "createCacheOptions" {
                Ok(23)
            } else {
                Err(method)
            }
        }
    }
    let host = ConfigurableModuleBuilder::<u32>::new(
        ModuleMetadata::new::<()>("CacheModule"),
        ConfigurableModuleBuilderOptions {
            alwaysTransient: true,
            ..Default::default()
        },
    )
    .setFactoryMethodName("createCacheOptions")
    .setClassMethodName("forRoot")
    .build();
    let class = host.ConfigurableModuleClass;
    let mut fingerprints = std::collections::HashSet::new();
    for (options, has_class) in [
        (
            class.useExisting::<Factory>(InjectionToken::of::<Factory>()),
            false,
        ),
        (class.useClass::<Factory>(), true),
    ] {
        let DynamicModule::Dynamic(module) = class.forRootAsync(options).unwrap() else {
            panic!()
        };
        assert!(fingerprints.insert(module.dynamicFingerprint.clone().unwrap()));
        assert_eq!(
            module
                .providers
                .iter()
                .any(|p| p.token == InjectionToken::of::<Factory>()),
            has_class
        );
        let ProviderKind::Factory { inject, factory } = &module.providers[0].kind else {
            panic!()
        };
        assert_eq!(inject[0].token, InjectionToken::of::<Factory>());
        assert!(run(factory(vec![None])).is_err());
        let output = run(factory(vec![Some(Arc::new(Factory))])).unwrap();
        assert_eq!(output.downcast_ref::<u32>(), Some(&23));
    }
}

#[test]
fn metadata_and_dependency_order_survive_composition() {
    use nest_common::contracts::{
        exception_filter::ExceptionFilterMetadata, guard::Guard, pipe::PipeTransform,
    };
    use nest_common::utils::validate_each::validateEachItem;
    let mut values = Vec::<u32>::new();
    let decorators: Vec<Decorator<Vec<u32>>> =
        vec![Box::new(|v| v.push(1)), Box::new(|v| v.push(2))];
    applyDecorators(decorators, &mut values);
    assert_eq!(values, [1, 2]);
    let deps = Dependencies(vec![
        vec![InjectionToken::named("a")],
        vec![InjectionToken::named("b")],
    ]);
    assert_eq!(deps[1].token, InjectionToken::named("b"));
    assert!(!deps[1].optional);
    assert!(Optional(Inject("b")).optional);
    let base = Provider::class::<()>("Example");
    let derived = mixin(base.clone());
    assert_eq!(derived.token, base.token);
    assert_ne!(derived.name, base.name);
    assert_eq!(derived.name.len(), 21);
    let class = MergeWithValues(
        [("test".into(), serde_json::json!(true))]
            .into_iter()
            .collect(),
        "Service",
        |a: i32| a + 1,
    );
    let instance = class.construct(9);
    assert_eq!(instance.base, 10);
    assert_eq!(instance.values["test"], true);
    assert!(validateEachItem("", &[1], |_| false, "UseGuards", "guard").is_ok());
    let error = validateEachItem("Pages", &[1], |_| false, "UseGuards", "guard").unwrap_err();
    assert_eq!(
        error.what(),
        "Invalid guard passed to UseGuards() decorator (Pages)."
    );
    let mut guards: Vec<Guard> = vec![];
    let mut interceptors: Vec<NestInterceptor> = vec![];
    let mut pipes: Vec<PipeTransform> = vec![];
    let mut filters = Vec::new();
    for index in [1, 2] {
        let g: Guard = Arc::new(move |_| Box::pin(async move { Ok(index == 1) }));
        let i: NestInterceptor =
            Arc::new(move |_, _| Box::pin(async move { Ok(Arc::new(index) as Instance) }));
        let p: PipeTransform =
            Arc::new(move |_, _| Box::pin(async move { Ok(Arc::new(index) as Instance) }));
        UseGuards(&mut guards, [g]);
        UseInterceptors(&mut interceptors, [i]);
        UsePipes(&mut pipes, [p]);
        UseFilters(
            &mut filters,
            [ExceptionFilterMetadata {
                statuses: vec![index],
                func: Arc::new(|_, _, _| panic!()),
            }],
        );
    }
    assert_eq!(filters.len(), 2);
    assert_eq!(filters[0].statuses, [1]);
    assert_eq!(filters[1].statuses, [2]);
    assert_eq!(pipes.len(), 2);
    assert_eq!(interceptors.len(), 2);
    let ctx = ExecutionContextHost::new(vec![], None, None);
    assert!(run(guards[0](ctx.clone())).unwrap());
    assert!(!run(guards[1](ctx)).unwrap());
}
#[test]
fn typed_filter_precedes_fallback_and_preserves_description() {
    use nest_common::{
        contracts::exception_filter::*,
        utils::select_exception_filter_metadata::selectExceptionFilterMetadata,
    };
    let filters = [
        ExceptionFilterSelector::forType::<BadRequestException>(),
        ExceptionFilterSelector::default(),
    ]
    .map(|selector| SelectedExceptionFilter {
        selector,
        func: Arc::new(|_, _, _| panic!()),
    });
    let typed: HttpError = BadRequestException::default().into();
    for (error, index) in [(typed, 0), (HttpError::Unknown("other".into()), 1)] {
        assert!(std::ptr::eq(
            selectExceptionFilterMetadata(&filters, &error).unwrap(),
            &filters[index]
        ));
    }
    let description = HttpException::extractDescriptionAndOptionsFrom("detail");
    assert_eq!(description.description.as_deref(), Some("detail"));
    assert!(
        HttpException::getHttpExceptionOptionsFrom("detail")
            .cause
            .is_none()
    );
}
struct Reader;
impl MetadataReader for Reader {
    fn get(&self, _: &str, target: &MetadataTarget) -> Option<MetadataValue> {
        let option = if target.method.is_none() {
            StandardSchemaSerializerContextOptions {
                schema: Some("page".into()),
                validateOptions: None,
            }
        } else {
            StandardSchemaSerializerContextOptions {
                schema: None,
                validateOptions: Some(HttpValue::Bool(true)),
            }
        };
        Some(SerializeOptions(option))
    }
}
#[test]
fn serializer_combines_class_schema_with_handler_options_and_keeps_order() {
    use std::any::TypeId;
    let ctx = ExecutionContextHost::new(vec![], Some(TypeId::of::<Reader>()), Some("pages".into()));
    assert_eq!(ctx.getClass(), Some(TypeId::of::<Reader>()));
    assert_eq!(ctx.getHandler(), Some("pages"));
    let schema = StandardSchema::new(|item, options| async move {
        assert_eq!(options, Some(HttpValue::Bool(true)));
        tokio::task::yield_now().await;
        Ok(item)
    });
    let serializer =
        StandardSchemaSerializerInterceptor::new(Arc::new(Reader)).withSchema("page", schema);
    let options = serializer.getContextOptions(&ctx).unwrap();
    let items = HttpValue::Array(vec![
        HttpValue::Number(2.),
        HttpValue::Number(1.),
        HttpValue::Null,
    ]);
    assert_eq!(
        run(serializer.serialize(
            items.clone(),
            options.schema.as_ref().unwrap(),
            options.validateOptions
        ))
        .unwrap(),
        items
    );
    let class =
        ClassSerializerInterceptor::new(Arc::new(Reader)).withType::<serde_json::Value>("Page");
    let opts = ClassSerializerContextOptions {
        r#type: Some("Page".into()),
        excludePrefixes: vec!["_".into()],
        ..Default::default()
    };
    let page = HttpValue::Object([("_internal".into(), HttpValue::Bool(true))].into());
    assert_eq!(
        class.serialize(&page, &opts).unwrap(),
        HttpValue::Object(Default::default())
    );
    let meta = SetMetadata("view", SerializeOptions(opts)).forMethod("pages");
    assert_eq!(meta.method.as_deref(), Some("pages"));
}

#[test]
fn route_options_survive_inheritance_without_changing_parent() {
    use nest_common::{
        contracts::{parameter_metadata::ParamsMetadata, pipe::PipeTransform},
        decorators::http::{Headers, assignMetadata},
        enums::route_paramtypes::RouteParamtypes as Kind,
        utils::parameter_decorator_options::*,
    };
    let pipe: PipeTransform = Arc::new(|v, _| Box::pin(async move { Ok(v) }));
    let mut inherited = ParamsMetadata::new();
    for (index, (decorator, kind)) in [
        (
            Query as fn(usize, Option<String>, Vec<PipeTransform>) -> _,
            Kind::Query,
        ),
        (Param, Kind::Param),
        (Response, Kind::Response),
        (Res, Kind::Response),
        (Cookies, Kind::Cookies),
        (SignedCookies, Kind::SignedCookies),
        (UploadedFile, Kind::File),
        (UploadedFiles, Kind::Files),
        (RawBody, Kind::RawBody),
        (Headers, Kind::Headers),
    ]
    .into_iter()
    .enumerate()
    {
        let arg = decorator(index, Some("key".into()), vec![pipe.clone()]);
        assert_eq!(arg.kind, kind);
        assert_eq!(arg.pipes.len(), 1);
        inherited.insert(index, arg.into());
    }
    let options = ParameterDecoratorOptions {
        data: Some(String::from("id")),
        pipes: Some(vec![pipe.clone()]),
        schema: None,
    };
    assert!(isPipeLike(&(Arc::new(pipe) as Instance)));
    assert!(isParameterDecoratorOptions(
        &(Arc::new(options.clone()) as Instance)
    ));
    let params = assignMetadata(&inherited, &ParamsMetadata::new(), Kind::Body, 0, options);
    assert_eq!(inherited[&0].kind, Kind::Query);
    assert_eq!(params[&0].kind, Kind::Body);
    assert_eq!(params.len(), inherited.len());
    assert_eq!(params[&0].data.as_deref(), Some("id"));
}
#[test]
fn nested_binary_errors_and_utf16_budget_are_preserved() {
    use nest_common::contracts::pipe::PipeArgumentMetadata;
    use serde_json::Value;
    let id = std::any::TypeId::of::<Value>();
    let mut meta = PipeArgumentMetadata {
        r#type: "body",
        metatype: Some(id),
        data: None,
        schema: None,
    };
    let pipe = ValidationPipe::default()
        .withDto::<Value>()
        .withNestedValidation::<Value>("items");
    assert!(pipe.hasValidationRules(id));
    let object = HttpValue::Object(
        [(
            "items".into(),
            HttpValue::Array(vec![HttpValue::Bytes(vec![1])]),
        )]
        .into(),
    );
    let error = pipe.transform(Arc::new(object.clone()), &meta).unwrap_err();
    let HttpError::Exception {
        response: HttpValue::Object(fields),
        ..
    } = error.responseError()
    else {
        panic!()
    };
    let HttpValue::Array(messages) = &fields["message"] else {
        panic!()
    };
    assert!(
        matches!(&messages[0],HttpValue::String(s) if s.contains("items") && s.contains("nested property"))
    );
    assert!(
        pipe.transform(Arc::new(HttpValue::Bytes(vec![])), &meta)
            .is_err()
    );
    assert!(
        pipe.transform(Arc::new(HttpValue::Null), &meta)
            .unwrap()
            .downcast_ref::<Value>()
            .unwrap()
            .is_null()
    );
    meta.r#type = "custom";
    assert!(pipe.transform(Arc::new(object), &meta).is_ok());
    let limited = ValidationPipe::new(ValidationPipeOptions {
        maxErrorMessagesLength: Some(4),
        ..Default::default()
    });
    let err = limited.createExceptionFactory(vec![
        ValidationError::new("a", "😀"),
        ValidationError::new("b", "second"),
    ]);
    let HttpError::Exception {
        response: HttpValue::Object(fields),
        ..
    } = err.responseError()
    else {
        panic!()
    };
    assert_eq!(
        fields["message"],
        HttpValue::Array(vec![
            HttpValue::String("😀".into()),
            HttpValue::String("Further validation errors were omitted".into())
        ])
    );
}
#[test]
fn enum_reverse_entries_and_array_gaps() {
    use nest_common::utils::{close_array_gaps::withoutArrayGaps, shared::isPlainObject};
    let raw = [
        ("A".into(), HttpValue::Number(1.)),
        ("1".into(), HttpValue::String("A".into())),
        ("B".into(), HttpValue::String("1".into())),
    ]
    .into();
    let pipe = ParseEnumPipe::fromEnum(&raw, Default::default());
    assert_eq!(pipe.getEnumValues().len(), 2);
    assert_eq!(
        pipe.toEnumValue(&HttpValue::String("1".into())),
        Some(HttpValue::String("1".into()))
    );
    assert_eq!(pipe.toEnumValue(&HttpValue::String("A".into())), None);
    assert_eq!(withoutArrayGaps([None, Some(1), None, Some(2)]), [1, 2]);
    assert!(isPlainObject(&HttpValue::Object(Default::default())));
    assert!(!isPlainObject(&HttpValue::Array(vec![])));
}
#[test]
fn interceptors_project_stream_items_in_order() {
    use futures_util::StreamExt;
    let ctx = ExecutionContextHost::new(vec![], None, None);
    let schema = StandardSchema::new(|value, _| async move {
        tokio::task::yield_now().await;
        Ok(value)
    });
    let standard = StandardSchemaSerializerInterceptor::withOptions(
        Arc::new(Reader),
        StandardSchemaSerializerInterceptorOptions {
            schema: Some(schema),
            ..Default::default()
        },
    )
    .interceptor();
    let class = ClassSerializerInterceptor::new(Arc::new(Reader)).interceptor();
    for interceptor in [class, standard] {
        let next: CallHandler = Arc::new(|| {
            Box::pin(async {
                let values = [1., 2., 3.].map(|n| {
                    Arc::new(HttpValue::Object(
                        [("id".into(), HttpValue::Number(n))].into(),
                    )) as Instance
                });
                Ok(Arc::new(NativeResultStream::fromValues(values)) as Instance)
            })
        });
        run(async {
            let output = interceptor(ctx.clone(), next).await.unwrap();
            let mut stream = output
                .downcast_ref::<NativeResultStream>()
                .unwrap()
                .takeStream()
                .unwrap();
            for n in [1., 2., 3.] {
                let value = stream.next().await.unwrap().unwrap();
                assert_eq!(
                    value.downcast_ref::<HttpValue>(),
                    Some(&HttpValue::Object(
                        [("id".into(), HttpValue::Number(n))].into()
                    ))
                );
            }
            assert!(stream.next().await.is_none());
        });
    }
}

#[test]
fn console_json_resolves_lazy_messages_and_retains_field_ownership() {
    use serde_json::{Value, json};
    use std::sync::Mutex;
    let lines = Arc::new(Mutex::new(Vec::new()));
    let capture = lines.clone();
    let logger = ConsoleLogger::new(ConsoleLoggerOptions {
        json: true,
        flattenParams: true,
        logLevels: Some(LOG_LEVELS.to_vec()),
        redact: Some(RedactOptions {
            paths: vec!["authorization".into()],
            ..Default::default()
        }),
        writer: Some(Arc::new(move |_, line| {
            capture
                .lock()
                .unwrap()
                .push(serde_json::from_str::<Value>(line).unwrap())
        })),
        ..Default::default()
    });
    let error = std::io::Error::other("failure");
    logger.writeMessages(
        LogLevel::Error,
        vec![
            ConsoleMessage::Lazy(Box::new(|| ConsoleMessage::Value(json!("request failed")))),
            ConsoleMessage::Error(&error),
            ConsoleMessage::Entries(vec![
                ("Authorization".into(), json!("hidden")),
                ("Authorization".into(), json!("hidden2")),
            ]),
            ConsoleMessage::Class("Page"),
            ConsoleMessage::Bytes(&[1, 2]),
            ConsoleMessage::BigInt(i128::MAX),
            ConsoleMessage::Symbol(Some("id")),
        ],
        None,
        Some(
            json!({"message":"forged","level":"forged","requestId":12})
                .as_object()
                .unwrap()
                .clone(),
        ),
    );
    logger.setLogLevels(vec![]);
    logger.writeMessages(
        LogLevel::Debug,
        vec![ConsoleMessage::Lazy(Box::new(|| {
            panic!("disabled message evaluated")
        }))],
        None,
        None,
    );
    let logs = lines.lock().unwrap();
    assert_eq!(logs.len(), 6);
    assert_eq!(logs[0]["message"], "request failed");
    assert_eq!(logs[0]["error"]["message"], "failure");
    assert_eq!(logs[0]["level"], "error");
    assert_eq!(logs[0]["requestId"], 12);
    assert_eq!(
        logs[1]["message"],
        json!([{"Authorization":"[REDACTED]"},{"Authorization":"[REDACTED]"}])
    );
    assert!(logs[1].get("error").is_none());
    assert_eq!(logs[2]["message"], "Page");
    assert_eq!(logs[3]["message"], json!([1, 2]));
    assert_eq!(logs[4]["message"], i128::MAX.to_string());
    assert_eq!(logs[5]["message"], "Symbol(id)");
}
#[test]
fn console_text_includes_context_stack_and_inspection_limits() {
    use serde_json::json;
    use std::sync::Mutex;
    let lines = Arc::new(Mutex::new(Vec::new()));
    let capture = lines.clone();
    let logger = ConsoleLogger::new(ConsoleLoggerOptions {
        colors: Some(false),
        timestamp: true,
        maxArrayLength: Some(1),
        maxStringLength: Some(2),
        writer: Some(Arc::new(move |_, line| {
            capture.lock().unwrap().push(line.to_owned())
        })),
        ..Default::default()
    });
    logger.setLogLevels(LOG_LEVELS.to_vec());
    logger.log("start");
    logger.verbose("v");
    logger.debug("d");
    logger.warn("w");
    logger.error("e");
    logger.fatal("f");
    logger.log(json!(["abcd", "efgh"]));
    logger.writeArgs(
        LogLevel::Error,
        vec![
            json!("failed"),
            json!({"id":4}),
            json!("trace"),
            json!("Pages"),
        ],
    );
    let lines = lines.lock().unwrap();
    let end = lines.last().unwrap();
    assert!(
        end.contains("[Pages]")
            && end.contains("failed")
            && end.contains("id")
            && end.ends_with("\ntrace")
    );
    assert!(
        lines[lines.len() - 2].contains("Array(2)") && lines[lines.len() - 2].contains("ab...")
    );
    assert!(end.contains("ms"));
    assert!(!Logger::getTimestamp().is_empty());
}
#[test]
fn sse_uses_request_lifetime_and_next_handle_is_lazy() {
    let req = Arc::new(HttpRequest::new("GET", "/events"));
    let lifetime = req.lifetime();
    let ctx = ExecutionContextHost::new(vec![req], None, None);
    let signal = SseSignal(&ctx).unwrap();
    assert!(!signal.isCancelled());
    drop(lifetime);
    assert!(signal.isCancelled());
    let next: CallHandler = Arc::new(|| Box::pin(async { Ok(Arc::new("value") as Instance) }));
    assert_eq!(
        run(next.handle()).unwrap().downcast_ref::<&str>(),
        Some(&"value")
    );
}
#[test]
fn file_read_failure_is_logged_once() {
    struct Broken;
    impl BodySource for Broken {
        fn next(&mut self) -> ChunkFuture<'_> {
            Box::pin(async { Err("read failed".into()) })
        }
        fn cancel(&mut self) {}
    }
    let logs = Arc::new(AtomicUsize::new(0));
    let seen = logs.clone();
    let stream = StreamableFile::fromStream(StreamingBody::new(Broken), Default::default())
        .setErrorLogger(Arc::new(move |err| {
            assert_eq!(err, "read failed");
            seen.fetch_add(1, Ordering::SeqCst);
        }))
        .into_native_response()
        .unwrap();
    let mut source = openStreamingBody(stream.downcast_ref::<StreamingBody>().unwrap()).unwrap();
    assert_eq!(run(source.next()).unwrap_err(), "read failed");
    assert!(run(source.next()).unwrap().is_none());
    assert_eq!(logs.load(Ordering::SeqCst), 1);
}

#[test]
fn array_factory_receives_all_public_messages_without_flattening() {
    use serde_json::Value;
    let validation = ValidationPipe::new(ValidationPipeOptions {
        exceptionFactory: Some(Arc::new(|_| {
            HttpError::Unknown("internal".into()).withCause(ArrayValidationMessages(vec![
                "required".into(),
                "unknown".into(),
            ]))
        })),
        ..Default::default()
    })
    .withValidator::<Value>(|_, _| vec![ValidationError::new("a", "bad")]);
    let array = ParseArrayPipe::new(ParseArrayOptions {
        items: ArrayItemType::dto::<Value>(validation),
        stopAtFirstError: Some(false),
        maxErrorMessagesLength: Some(0),
        ..Default::default()
    })
    .withExceptionFactory(|messages| async move {
        assert_eq!(
            messages,
            ["[0] required", "[0] unknown", "[1] required", "[1] unknown"]
        );
        HttpError::Unknown("handled".into())
    });
    assert_eq!(
        run(array.transform(&HttpValue::String("{},{}".into()))).unwrap_err(),
        HttpError::Unknown("handled".into())
    );
}

#[test]
fn package_factories_coalesce_per_key_and_run_independently() {
    run(async {
        let calls = AtomicUsize::new(0);
        let barrier = tokio::sync::Barrier::new(2);
        let tasks = (0..16).map(|i| {
            let name = if i % 2 == 0 { "even-async" } else { "odd-async" };
            loadPackage(name, "test", async {
                calls.fetch_add(1, Ordering::SeqCst);
                barrier.wait().await;
                Ok(17usize)
            })
        });
        let results = futures_util::future::join_all(tasks).await;
        assert!(results.iter().all(|v| v == &Ok(17)));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        registerPackage("native-linked", 7u32);
        assert_eq!(loadRegisteredPackage::<u32>("native-linked","test"),7);
    });
}

#[test]
fn date_pipe_normalizes_midnight_and_offsets_at_millisecond_precision() {
    let parse = |s: &str| ParseDatePipe::default().transform(&HttpValue::String(s.into()));
    for value in ["2024-02-29T24:00Z", "2024-03-01T07:00+0700", "2024-02-29T23:00:00.0009-01:00"] {
        assert_eq!(parse(value).unwrap().unwrap().timestamp_millis(), 1709251200000);
    }
    for value in ["2024-02-29T24:01Z","2024-03-01T01:00+01:60","2024-03-01T00:00:60Z"] {
        assert!(parse(value).is_err());
    }
}

#[test]
fn inspect_comparator_and_numeric_compact_preserve_nested_groups() {
    let lines = Arc::new(std::sync::Mutex::new(String::new()));
    let capture = lines.clone();
    let logger = ConsoleLogger::new(ConsoleLoggerOptions {
        colors: Some(false),
        compactDepth: Some(1),
        maxArrayLength: Some(1),
        showHidden: true,
        sortComparator: Some(Arc::new(|a,b| b.cmp(a))),
        writer: Some(Arc::new(move |_, line| capture.lock().unwrap().push_str(line))),
        ..Default::default()
    });
    logger.log(serde_json::json!({"a": 1,"z":[3,4]}));
    let output = lines.lock().unwrap();
    assert!(output.find("\"z\"").unwrap() < output.find("\"a\"").unwrap());
    assert!(output.contains("... 1 more items") && output.contains("[length]: 2") && output.contains("{\n"),"{output}");
}

#[test]
fn nested_dependencies_preserve_duplicates_empty_groups_and_order() {
    let a = InjectionToken::named("a");
    let b = InjectionToken::named("b");
    let nested = Dependency::Group(vec![
        Dependency::Group(vec![]),
        Dependency::Group(vec![b.clone().into(), a.clone().into()]),
    ]);
    assert_eq!(
        flatten([a.clone().into(), nested, b.clone().into()]),
        [a.clone(), b.clone(), a, b]
    );
}

#[test]
fn array_primitive_dispatch_preserves_negative_zero_and_json_boundaries() {
    use HttpValue as V;
    let parse = |items, values| {
        let pipe = ParseArrayPipe::new(ParseArrayOptions {
            items,
            ..Default::default()
        });
        run(pipe.transform(&V::Array(values)))
    };
    let V::Array(numbers) = parse(
        ArrayItemType::Number,
        vec![V::Number(-0.), V::from("-0"), V::from("-0.0")],
    )
    .unwrap() else {
        panic!()
    };
    assert_eq!(numbers.len(), 3);
    for n in numbers {
        assert!(matches!(n, V::Number(n) if n == 0. && n.is_sign_negative()));
    }
    assert_eq!(
        parse(
            ArrayItemType::String,
            vec![
                V::from("true"),
                V::from("\"a\""),
                V::Null,
                V::Array(vec![V::Bool(false), V::Null])
            ]
        )
        .unwrap(),
        V::Array(vec![
            V::from("true"),
            V::from("\"a\""),
            V::from("null"),
            V::from("false,")
        ])
    );
    assert_eq!(
        parse(
            ArrayItemType::Boolean,
            vec![V::from("true"), V::Bool(false)]
        )
        .unwrap(),
        V::Array(vec![V::Bool(true), V::Bool(false)])
    );
    for bad in [
        V::from("\"true\""),
        V::Number(1.),
        V::Array(vec![V::Bool(true)]),
    ] {
        assert!(parse(ArrayItemType::Boolean, vec![bad]).is_err());
    }
    assert_eq!(
        parse(ArrayItemType::Any, vec![V::from("true")]).unwrap(),
        V::Array(vec![V::from("true")])
    );
}

#[test]
fn validator_packages_await_failures_and_keep_parent_errors_free_of_input() {
    use nest_common::contracts::pipe::PipeArgumentMetadata;
    use serde_json::{Value, json};
    let validate = |user: &Value, options: &ValidatorOptions| {
        assert!(options.stopAtFirstError);
        assert_eq!(user["secret"], "sensitive");
        let mut parent = ValidationError::new("profile", "invalid profile");
        parent
            .children
            .push(ValidationError::new("name", "name required"));
        vec![parent]
    };
    let pipe = ValidationPipe::new(ValidationPipeOptions {
        validatorOptions: ValidatorOptions {
            stopAtFirstError: true,
            ..Default::default()
        },
        exceptionFactory: Some(Arc::new(|errors| {
            let ValidationError {
                property,
                constraints,
                children,
            } = &errors[0];
            assert_eq!(property, "profile");
            assert_eq!(constraints["validation"], "invalid profile");
            assert_eq!(children[0].property, "name");
            assert!(!format!("{errors:?}").contains("sensitive"));
            HttpError::new(422, "custom validation")
        })),
        ..Default::default()
    });
    let sync = pipe.clone().withValidatorPackage::<Value>(validate);
    let asynchronous = pipe.withAsyncValidatorPackage::<Value>(
        move |user: Arc<Value>, options: ValidatorOptions| async move {
            tokio::task::yield_now().await;
            validate(&user, &options)
        },
    );
    for pipe in [sync, asynchronous] {
        let metadata = PipeArgumentMetadata {
            r#type: "body",
            metatype: Some(std::any::TypeId::of::<Value>()),
            data: None,
            schema: None,
        };
        let error = run(pipe.transformAsync(Arc::new(json!({"secret":"sensitive"})), &metadata))
            .err()
            .unwrap();
        assert_eq!(error.status(), 422);
    }
}

#[test]
fn console_level_colors_and_resets_match_each_method() {
    let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
    let capture = lines.clone();
    let logger = ConsoleLogger::new(ConsoleLoggerOptions {
        colors: Some(true),
        logLevels: Some(LOG_LEVELS.to_vec()),
        writer: Some(Arc::new(move |_, line| {
            capture.lock().unwrap().push(line.to_owned())
        })),
        ..Default::default()
    });
    logger.verbose("msg");
    logger.debug("msg");
    logger.log("msg");
    logger.warn("msg");
    logger.error("msg");
    logger.fatal("msg");
    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 6);
    for (line, code) in lines.iter().zip([96, 95, 32, 33, 31, 1]) {
        let expected = if nest_common::utils::cli_colors::isColorAllowed() {
            let reset = if code == 1 { 0 } else { 39 };
            format!("\x1b[{code}mmsg\x1b[{reset}m")
        } else {
            "msg".into()
        };
        assert!(line.ends_with(&expected), "{line:?}");
    }
}

#[test]
fn validation_stop_at_first_error_is_per_property_for_native_sync_and_async() {
    use nest_common::contracts::pipe::PipeArgumentMetadata;
    use serde::{Deserialize, Serialize};
    use serde_json::{Value, json};

    #[derive(Deserialize, Serialize)]
    struct UserDto {
        email: String,
        name: String,
    }
    impl validator::Validate for UserDto {
        fn validate(&self) -> Result<(), validator::ValidationErrors> {
            let mut errors = validator::ValidationErrors::new();
            if self.name.len() < 5 {
                errors.add(
                    "name",
                    validator::ValidationError::new("min_length")
                        .with_message("name too short".into()),
                );
            }
            if !self.name.contains('x') {
                errors.add(
                    "name",
                    validator::ValidationError::new("contains")
                        .with_message("name must contain x".into()),
                );
            }
            if !self.email.contains('@') {
                errors.add(
                    "email",
                    validator::ValidationError::new("email").with_message("invalid email".into()),
                );
            }
            Err(errors)
        }
    }
    let base = ValidationPipe::new(ValidationPipeOptions {
        transform: true,
        errorFormat: ValidationErrorFormat::Grouped,
        validatorOptions: ValidatorOptions {
            stopAtFirstError: true,
            ..Default::default()
        },
        ..Default::default()
    });
    let configured = |_: &UserDto, options: &ValidatorOptions| {
        assert!(options.stopAtFirstError);
        vec![
            ValidationError::new("name", "name too short"),
            ValidationError::new("email", "invalid email"),
        ]
    };
    let metadata = PipeArgumentMetadata {
        r#type: "body",
        metatype: Some(std::any::TypeId::of::<UserDto>()),
        data: None,
        schema: None,
    };
    let expected =
        serde_json::from_str::<Value>(include_str!("fixtures/validation_stop_first.json")).unwrap();
    for pipe in [
        base.clone().withValidatedDto::<UserDto>(),
        base.clone().withValidatorPackage::<UserDto>(configured),
        base.withAsyncValidatorPackage::<UserDto>(move |user: Arc<UserDto>, options| async move {
            tokio::task::yield_now().await;
            configured(&user, &options)
        }),
    ] {
        let error =
            run(pipe.transformAsync(Arc::new(json!({"name":"abc", "email":"xyz"})), &metadata))
                .err()
                .expect("fixture should fail");
        let HttpError::Exception {
            status: 400,
            response,
            ..
        } = error.responseError()
        else {
            panic!("unexpected error: {error:?}");
        };
        assert_eq!(
            nest_common::contracts::json_value::to_json(response).unwrap(),
            expected
        );
    }
}
