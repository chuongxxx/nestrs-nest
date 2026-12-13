use nest_common::{decorators::http as route, internal::RouteParamtypes as Kind, *};
use std::{any::TypeId, sync::Arc};

#[test]
fn mappings_preserve_all_verbs_paths_and_parameter_indices() {
    macro_rules! mapping {
        ($($name:ident => $verb:literal),+) => {$({
            let default = route::$name(());
            assert_eq!(default.path, ["/"]);
            assert_eq!(default.method, $verb);
            let multiple = route::$name(["", "/a", "{/:lang}"]);
            assert_eq!(multiple.path, ["", "/a", "{/:lang}"]);
            assert_eq!(multiple.method, $verb);
        })+};
    }
    mapping!(Get=>"GET",Post=>"POST",Put=>"PUT",Patch=>"PATCH",Delete=>"DELETE",
      Options=>"OPTIONS",Head=>"HEAD",All=>"ALL",QueryMethod=>"QUERY",Search=>"SEARCH",
      Propfind=>"PROPFIND",Proppatch=>"PROPPATCH",Mkcol=>"MKCOL",Copy=>"COPY",Move=>"MOVE",
      Lock=>"LOCK",Unlock=>"UNLOCK");
    let by_name = route::createMappingDecorator(RequestMethod::GET)("pages");
    assert_eq!(by_name.path, ["pages"]);
    assert_eq!(route::RequestMapping("", None).method, "GET");
    for (p, kind) in [
        (route::Request(4, None, vec![]), Kind::Request),
        (route::Req(4, None, vec![]), Kind::Request),
        (route::Next(4, None, vec![]), Kind::Next),
        (route::Ip(4, None, vec![]), Kind::Ip),
        (route::Session(4, None, vec![]), Kind::Session),
        (
            route::HostParam(4, Some("tenant".into()), vec![]),
            Kind::Host,
        ),
    ] {
        assert_eq!(p.kind, kind);
        assert_eq!(p.index, 4);
        assert_eq!(p.data.as_deref(), (kind == Kind::Host).then_some("tenant"));
        assert!(p.pipes.is_empty());
    }
}

#[test]
fn execution_views_preserve_identity_type_and_last_ws_argument() {
    let values: Vec<Instance> = (0..5).map(|i| Arc::new(i) as Instance).collect();
    let mut ctx = ExecutionContextHost::new(
        values.clone(),
        Some(TypeId::of::<u16>()),
        Some("handle".into()),
    );
    assert_eq!(ctx.getClass(), Some(TypeId::of::<u16>()));
    assert_eq!(ctx.getHandler(), Some("handle"));
    assert_eq!(ctx.getType(), "http");
    ctx.setType("rpc");
    ctx.setType("");
    let http = ctx.switchToHttp();
    let rpc = ctx.switchToRpc();
    let ws = ctx.switchToWs();
    for (arg, i) in [
        (http.getRequest(), 0),
        (http.getResponse(), 1),
        (http.getNext(), 2),
        (rpc.getData(), 0),
        (rpc.getContext(), 1),
        (ws.getClient(), 0),
        (ws.getData(), 1),
        (ws.getPattern(), 4),
    ] {
        assert!(Arc::ptr_eq(arg.unwrap(), &values[i]));
        assert!(Arc::ptr_eq(
            &ctx.getArgs()[i],
            ctx.getArgByIndex(i).unwrap()
        ));
    }
    assert_eq!(ctx.getType(), "rpc");
    assert!(ctx.getArgByIndex(5).is_none());
    let empty = ExecutionContextHost::new(vec![], None, None);
    assert!(empty.switchToWs().getPattern().is_none());
    assert!(empty.switchToHttp().getNext().is_none());
}

#[test]
fn shared_values_and_optional_route_groups_follow_nest_rules() {
    use nest_common::utils::shared::*;
    for (input, leading, normalized, end) in [
        ("", "", "/", ""),
        ("///", "///", "/", "//"),
        ("a///b/", "/a///b/", "/a/b", "a///b"),
        (
            "{/:lang}//page/",
            "{/:lang}//page/",
            "{/:lang}/page",
            "{/:lang}//page",
        ),
    ] {
        assert_eq!(addLeadingSlash(input), leading);
        assert_eq!(normalizePath(input), normalized);
        assert_eq!(stripEndSlash(input), end);
    }
    let null = HttpValue::Null;
    assert!(isUndefined::<HttpValue>(None) && !isUndefined(Some(&null)));
    assert!(isNil(None) && isNil(Some(&null)) && isEmpty(&null) && !isObject(&null));
    let empty = HttpValue::Array(vec![]);
    assert!(isEmptyArray(&empty) && isObject(&empty) && !isPlainObject(&empty));
    let object = HttpValue::Object(Default::default());
    assert!(isPlainObject(&object) && !isEmpty(&object));
    let s = HttpValue::String(String::new());
    assert!(isString(&s) && !isEmpty(&s) && !isNumber(&s));
    assert!(isNumber(&HttpValue::Number(f64::NAN)));
    assert!(isConstructor("constructor") && !isConstructor("Constructor"));
}

#[test]
fn optional_dependencies_follow_aliases_and_factory_cycles_in_declaration_order() {
    use nest_common::{
        interfaces::modules::DependencySpec,
        module_utils::utils::getInjectionProvidersForDependencies,
    };
    let token = |s: &str| InjectionToken::named(s);
    let providers: Vec<Provider> = vec![
        Provider::value(token("leaf"), "leaf", Arc::new(1)),
        ExistingProvider {
            provide: token("alias"),
            useExisting: token("factory"),
        }
        .into(),
        FactoryProvider {
            provide: token("factory"),
            scope: Scope::DEFAULT,
            durable: None,
            inject: vec![
                DependencySpec::optional(token("absent")),
                DependencySpec::required(token("leaf")),
                DependencySpec::required(token("alias")),
            ],
            useFactory: Arc::new(|_| Box::pin(async { panic!("discovery cannot instantiate") })),
        }
        .intoProvider("factory"),
        Provider::value(token("leaf"), "second", Arc::new(2)),
    ];
    let deps = [
        DependencySpec::optional(token("alias")),
        DependencySpec::required(token("alias")),
    ];
    let selected = getInjectionProvidersForDependencies(&providers, &deps);
    assert_eq!(
        selected.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        ["ExistingProvider", "factory", "leaf", "second"]
    );
}

#[test]
fn file_builder_resets_and_checks_missing_files_before_validators() {
    let mut builder = ParseFilePipeBuilder::new();
    let mut ty = FileTypeValidatorOptions::new("text/plain");
    ty.skipMagicNumbersValidation = true;
    let pipe = builder
        .addMaxSizeValidator(MaxFileSizeValidatorOptions::new(3))
        .addFileTypeValidator(ty)
        .build(Default::default());
    let optional = builder.build(ParseFileOptions {
        fileIsRequired: false,
        ..Default::default()
    });
    assert_eq!(pipe.getValidators().len(), 2);
    assert!(optional.getValidators().is_empty());
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            for missing in [
                HttpValue::Null,
                HttpValue::Object(Default::default()),
                HttpValue::Array(vec![]),
                HttpValue::Bytes(vec![]),
            ] {
                assert_eq!(optional.transform(missing.clone()).await.unwrap(), missing);
                assert!(
                    format!("{:?}", pipe.transform(missing).await.unwrap_err())
                        .contains("File is required")
                );
            }
            let file = |n| {
                HttpValue::Object(
                    [
                        ("size".into(), HttpValue::Unsigned(n)),
                        ("mimetype".into(), HttpValue::String("text/plain".into())),
                    ]
                    .into(),
                )
            };
            assert_eq!(pipe.transform(file(2)).await.unwrap(), file(2));
            assert!(pipe.transform(file(3)).await.is_err());
        });
}

#[test]
fn exception_options_keep_description_cause_code_and_custom_response() {
    use std::error::Error;
    let options = HttpExceptionOptions {
        description: Some("Custom".into()),
        errorCode: Some("BAD_PAGE".into()),
        cause: Some(Arc::new(std::io::Error::other("private"))),
    };
    assert_eq!(
        HttpException::getDescriptionFrom(options.clone()).as_deref(),
        Some("Custom")
    );
    assert_eq!(
        HttpException::getHttpExceptionOptionsFrom(options.clone()).description,
        options.description
    );
    assert!(
        HttpException::getHttpExceptionOptionsFrom("text")
            .cause
            .is_none()
    );
    let ex = BadRequestException::withDescriptionOrOptions("invalid", options.clone());
    assert_eq!(ex.name, "BadRequestException");
    assert_eq!(ex.to_string(), "invalid");
    assert_eq!(ex.getErrorCode(), Some("BAD_PAGE"));
    assert_eq!(ex.source().unwrap().to_string(), "private");
    assert_eq!(
        ex.getResponse().property("error"),
        Some(HttpValue::String("Custom".into()))
    );
    assert_eq!(
        ex.getResponse().property("errorCode"),
        Some(HttpValue::String("BAD_PAGE".into()))
    );
    assert_eq!(ex.getResponse().property("cause"), None);
    let custom = HttpValue::Object([("extra".into(), HttpValue::Bool(true))].into());
    let ex = BadRequestException::withDescriptionOrOptions(custom.clone(), options);
    assert_eq!(ex.getResponse(), &custom);
    assert_eq!(ex.to_string(), "Bad Request Exception");
    assert_eq!(HttpException::new("bad", 409u16).getStatus(), 409);
}

#[test]
fn built_in_exception_bodies_match_v1263() {
    macro_rules! verify {
        ($exception:ident,$status:literal,$description:literal) => {{
            let ex = $exception::default();
            assert_eq!(ex.getStatus(), $status);
            assert_eq!(
                ex.getResponse().property("statusCode"),
                Some(HttpValue::Unsigned($status))
            );
            assert_eq!(
                ex.getResponse().property("message"),
                Some(HttpValue::String($description.into()))
            );
            assert!(ex.getResponse().property("error").is_none());
            let custom = $exception::new("message");
            assert_eq!(
                custom.getResponse().property("error"),
                Some(HttpValue::String($description.into()))
            );
        }};
    }
    verify!(BadGatewayException, 502, "Bad Gateway");
    verify!(BadRequestException, 400, "Bad Request");
    verify!(ConflictException, 409, "Conflict");
    verify!(ForbiddenException, 403, "Forbidden");
    verify!(GatewayTimeoutException, 504, "Gateway Timeout");
    verify!(GoneException, 410, "Gone");
    verify!(
        HttpVersionNotSupportedException,
        505,
        "HTTP Version Not Supported"
    );
    verify!(ImATeapotException, 418, "I'm a teapot");
    verify!(InternalServerErrorException, 500, "Internal Server Error");
    verify!(MethodNotAllowedException, 405, "Method Not Allowed");
    verify!(MisdirectedException, 421, "Misdirected");
    verify!(NotAcceptableException, 406, "Not Acceptable");
    verify!(NotFoundException, 404, "Not Found");
    verify!(NotImplementedException, 501, "Not Implemented");
    verify!(PayloadTooLargeException, 413, "Payload Too Large");
    verify!(PreconditionFailedException, 412, "Precondition Failed");
    verify!(RequestTimeoutException, 408, "Request Timeout");
    verify!(ServiceUnavailableException, 503, "Service Unavailable");
    verify!(UnauthorizedException, 401, "Unauthorized");
    verify!(UnprocessableEntityException, 422, "Unprocessable Entity");
    verify!(UnsupportedMediaTypeException, 415, "Unsupported Media Type");
}

#[test]
fn numeric_pipes_preserve_text_sign_and_enforce_decimal_boundaries() {
    let pipe = ParseIntPipe::new(Default::default());
    for s in ["", " 12", "12 ", "+12", "1.0", "1e2", "0x10", "１", "--1"] {
        let value = HttpValue::from(s);
        assert!(!pipe.isNumeric(&value));
        assert!(pipe.transform(&value).is_err());
    }
    assert_eq!(
        pipe.transform(&HttpValue::from("-012")).unwrap(),
        HttpValue::Number(-12.)
    );
    assert!(pipe.isNumeric(&HttpValue::Number(1e20)));
    assert!(!pipe.isNumeric(&HttpValue::Number(1e21)));
    for (value, negative) in [
        (HttpValue::Number(-0.0), false),
        (HttpValue::from("-0"), true),
    ] {
        for result in [
            pipe.transform(&value),
            ParseFloatPipe::default().transform(&value),
        ] {
            let HttpValue::Number(n) = result.unwrap() else {
                panic!()
            };
            assert_eq!(n.is_sign_negative(), negative);
        }
    }
}

#[test]
fn defaults_are_copied_for_missing_and_nan_but_other_values_keep_identity() {
    let pipe = DefaultValuePipe::new(serde_json::json!({"items":[1]}));
    let mut a = pipe
        .transform(Arc::new(HttpValue::Null))
        .downcast::<serde_json::Value>()
        .unwrap();
    Arc::get_mut(&mut a).unwrap()["items"][0] = 2.into();
    let b = pipe.transform(Arc::new(f64::NAN));
    assert_eq!(
        b.downcast_ref::<serde_json::Value>().unwrap()["items"][0],
        1
    );
    for input in [
        HttpValue::Number(0.),
        HttpValue::Bool(false),
        HttpValue::from(""),
    ] {
        let input: Instance = Arc::new(input);
        assert!(Arc::ptr_eq(&input, &pipe.transform(input.clone())));
    }
}

#[test]
fn cli_colors_obey_no_color_and_reset_bold_separately() {
    use nest_common::utils::cli_colors::*;
    let allowed = std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty());
    assert_eq!(isColorAllowed(), allowed);
    assert_eq!(
        colorIfAllowed("x", 1),
        if allowed { "\x1b[1mx\x1b[0m" } else { "x" }
    );
    assert_eq!(
        colorIfAllowed("x", 32),
        if allowed { "\x1b[32mx\x1b[39m" } else { "x" }
    );
    assert_eq!(
        yellow("x"),
        if allowed {
            "\x1b[38;5;3mx\x1b[39m"
        } else {
            "x"
        }
    );
}

#[test]
fn binding_indices_and_first_invalid_module_option_are_preserved() {
    use nest_common::contracts::{
        parameter_decorator::createParamDecorator, parameter_metadata::ParamsMetadata,
    };
    use nest_common::utils::{
        validate_each::validateEachItem, validate_module_keys::validateModuleKeys,
    };
    let mut args = ParamsMetadata::new();
    let decorator =
        createParamDecorator::<ParamsMetadata>(Arc::new(|_, _| panic!("metadata only")), vec![]);
    Bind(&mut args, &[decorator.clone(), decorator]);
    assert_eq!(args.keys().copied().collect::<Vec<_>>(), [0, 1]);
    let child =
        nest_common::utils::extend_metadata::getParamArgsMetadata(&args, &Default::default(), 0);
    assert_eq!(child.len(), 1);
    assert_eq!(child[&1].index, 1);
    assert_eq!(args.len(), 2);
    assert_eq!(route::Render("pages/index"), "pages/index");
    validateModuleKeys(["imports", "controllers", "providers", "exports"]).unwrap();
    assert_eq!(
        validateModuleKeys(["imports", "bad", "next"]).unwrap_err(),
        "Invalid property 'bad' passed into the @Module() decorator."
    );
    let err = validateEachItem("Pages", &[1, 0], |n| *n > 0, "@UseFilters", "filter").unwrap_err();
    assert_eq!(
        err.what(),
        "Invalid filter passed to @UseFilters() decorator (Pages)."
    );
    assert_eq!(err.to_string(), err.what());
}

#[test]
fn configurable_token_and_load_errors_preserve_upstream_spelling() {
    use nest_common::module_utils::utils::generateOptionsInjectionToken;
    let host = ConfigurableModuleBuilder::<()>::new(
        ModuleMetadata::new::<()>("Pages"),
        ConfigurableModuleBuilderOptions {
            moduleName: Some("\u{feff}PageHTTP \t".into()),
            ..Default::default()
        },
    )
    .build();
    assert_eq!(
        host.MODULE_OPTIONS_TOKEN,
        InjectionToken::named("PAGE_H_T_T_P_MODULE_OPTIONS")
    );
    let InjectionToken::String(key) = generateOptionsInjectionToken() else {
        panic!()
    };
    let suffix = key
        .strip_prefix("CONFIGURABLE_MODULE_OPTIONS[")
        .unwrap()
        .strip_suffix(']')
        .unwrap();
    assert_eq!(suffix.len(), 21);
    assert!(
        suffix
            .bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    assert_eq!(
        nest_common::utils::load_package::MISSING_REQUIRED_DEPENDENCY("db", "Pages"),
        "The \"db\" package is missing. Please, make sure to install it to use Pages."
    );
}

#[test]
fn pipe_options_dates_enum_reuse_and_nested_errors() {
    use nest_common::pipes::validation_errors_constants::resolveMaxErrorMessagesLength;
    let opts = PipeOptions {
        optional: true,
        ..Default::default()
    };
    assert_eq!(
        ParseBoolPipe::new(opts.clone())
            .transform(&HttpValue::Null)
            .unwrap(),
        HttpValue::Null
    );
    let uuid = ParseUUIDPipe::new(ParseUUIDPipeOptions {
        version: UUIDVersion::V4,
        pipe: opts.clone(),
    });
    assert!(
        uuid.transform(&HttpValue::from("00000000-0000-0000-0000-000000000000"))
            .is_err()
    );
    assert_eq!(uuid.transform(&HttpValue::Null).unwrap(), HttpValue::Null);
    let enumeration = ParseEnumPipe::new([HttpValue::Integer(1)], opts.clone());
    let first = enumeration.getEnumValues().as_ptr();
    assert_eq!(
        enumeration.transform(&HttpValue::from("1")).unwrap(),
        HttpValue::Integer(1)
    );
    assert_eq!(first, enumeration.getEnumValues().as_ptr());
    let date = ParseDatePipe::new(ParseDatePipeOptions {
        pipe: opts,
        default: Some(Arc::new(|| chrono::DateTime::UNIX_EPOCH)),
    });
    assert_eq!(
        date.transform(&HttpValue::Null)
            .unwrap()
            .unwrap()
            .timestamp(),
        0
    );
    for (s, y) in [("Jan 1 49 GMT", "2049"), ("Jan 1 50 GMT", "1950")] {
        assert_eq!(
            date.transform(&HttpValue::from(s))
                .unwrap()
                .unwrap()
                .format("%Y")
                .to_string(),
            y
        );
    }
    assert_eq!(resolveMaxErrorMessagesLength(None), 1_000_000);
    assert_eq!(resolveMaxErrorMessagesLength(Some(0)), 0);
    let mut root = ValidationError::new("page", "page invalid");
    root.children
        .push(ValidationError::new("title", "title missing"));
    let error = ValidationPipe::default().createExceptionFactory(vec![root]);
    let HttpError::Exception { response, .. } = error.responseError() else {
        panic!()
    };
    assert_eq!(
        response.property("message"),
        Some(HttpValue::Array(vec![
            HttpValue::from("page invalid"),
            HttpValue::from("page.title missing")
        ]))
    );
}

#[test]
fn logger_levels_context_stack_and_timestamp_replacement() {
    use nest_common::services::utils::{isLogLevel, isLogLevelEnabled};
    assert!(isLogLevel("warn") && !isLogLevel("WARN"));
    assert!(!isLogLevelEnabled(LogLevel::Fatal, &[]));
    let output = Arc::new(std::sync::Mutex::new(Vec::new()));
    let copy = output.clone();
    let mut logger = ConsoleLogger::new(ConsoleLoggerOptions {
        prefix: "Probe".into(),
        context: Some("Root".into()),
        timestamp: true,
        colors: Some(false),
        logLevels: Some(vec![]),
        writer: Some(Arc::new(move |_, line| {
            copy.lock().unwrap().push(line.to_owned())
        })),
        ..Default::default()
    });
    logger.setLogLevels(vec![LogLevel::Debug, LogLevel::Warn]);
    assert!(logger.isLevelEnabled(LogLevel::Error) && !logger.isLevelEnabled(LogLevel::Log));
    logger.setContext("Child");
    logger.warn("a");
    logger.resetContext();
    logger.error("b");
    let out = output.lock().unwrap();
    assert!(out[0].starts_with(&format!("[Probe] {}  - ", std::process::id())));
    assert!(out[0].contains("[Child] a"));
    assert!(out[1].contains("[Root] b +") && out[1].ends_with("ms"));
    assert!(ConsoleLogger::isStackFormat("Error\n\tat page.rs:1:2"));
    assert!(!ConsoleLogger::isStackFormat("Error\nat page.rs:1:2"));
}

#[test]
fn mapped_stream_skips_bytes_and_strings_and_retains_file_handler() {
    use nest_common::contracts::streaming_body::openStreamingBody;
    let handler: StreamableFileErrorHandler = Arc::new(|_, _, _| Ok(()));
    let file = StreamableFile::new(vec![1u8], Default::default()).setErrorHandler(handler.clone());
    assert!(Arc::ptr_eq(file.errorHandler(), &handler));
    let body = StreamingBody::fromValues(vec![
        HttpValue::Bytes(vec![0, 255]),
        HttpValue::from("x"),
        HttpValue::Null,
    ]);
    let value: Instance = Arc::new(body.clone());
    assert!(nest_common::utils::isStreamingBody(&value));
    let mapped = nest_common::utils::mapStreamingBody(
        &body,
        Arc::new(|v| {
            Box::pin(async move {
                assert_eq!(v, HttpValue::Null);
                Ok(HttpValue::Bool(true))
            })
        }),
    )
    .unwrap();
    let mut iter = openStreamingBody(&mapped).unwrap();
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            for expected in [
                HttpValue::Bytes(vec![0, 255]),
                HttpValue::from("x"),
                HttpValue::Bool(true),
            ] {
                assert_eq!(iter.next().await.unwrap(), Some(expected));
            }
            assert!(iter.next().await.unwrap().is_none());
        });
    use nest_common::utils::close_array_gaps::isArrayIndex;
    assert!(isArrayIndex("0") && isArrayIndex("4294967294"));
    for bad in ["-1", "00", "4294967295", "+1"] {
        assert!(!isArrayIndex(bad));
    }
}
