use nest_core::{Controller, Module, NestFactoryOptions, adapters::HttpValue};
use nest_platform_hyper::{
    AnyFilesInterceptor, BodyExt, Bytes, FileFieldsInterceptor, FileInterceptor, FilesInterceptor,
    NoFilesInterceptor, NodeRouter, Request, create,
};
use std::sync::Arc;

#[derive(Default)]
struct Routes;
#[Controller]
impl Routes {
    #[Get("pages/:id")]
    fn page(&self, #[Param("id")] id: String) -> String {
        id
    }
    #[Get("pages/list")]
    fn list(&self) -> String {
        "static".into()
    }
    #[Post("echo")]
    fn echo(&self, #[Body] value: HttpValue) -> HttpValue {
        value
    }
    #[Post("single")]
    #[UseInterceptors(FileInterceptor("avatar"))]
    fn single(&self, #[UploadedFile] file: HttpValue, #[Body("label")] label: String) -> String {
        assert_eq!(
            file.property("originalname"),
            Some(HttpValue::from("a.txt"))
        );
        label
    }
    #[Post("many")]
    #[UseInterceptors(FilesInterceptor("avatar", Some(1)))]
    fn many(&self, #[UploadedFiles] files: HttpValue) -> String {
        assert!(matches!(files, HttpValue::Array(_)));
        "many".into()
    }
    #[Post("any")]
    #[UseInterceptors(AnyFilesInterceptor())]
    fn any(&self, #[UploadedFiles] files: HttpValue) -> String {
        assert!(matches!(files, HttpValue::Array(_)));
        "any".into()
    }
    #[Post("fields")]
    #[UseInterceptors(FileFieldsInterceptor([("avatar".to_string(),Some(2))]))]
    fn fields(&self, #[UploadedFiles] files: HttpValue) -> String {
        assert!(matches!(
            files.property("avatar"),
            Some(HttpValue::Array(_))
        ));
        "grouped".into()
    }
    #[Post("none")]
    #[UseInterceptors(NoFilesInterceptor())]
    fn none(&self) -> String {
        "none".into()
    }
}
#[derive(Default)]
#[Module(controllers=[Routes])]
struct Root;

async fn send(
    app: &nest_core::NestApplication,
    path: &str,
    media: &str,
    data: impl Into<Bytes>,
) -> (u16, String) {
    let req = Request::builder()
        .method(if media.is_empty() { "GET" } else { "POST" })
        .uri(path)
        .header("content-type", media)
        .body(data.into())
        .unwrap();
    let res = app.inject(req).await.unwrap();
    let status = res.status().as_u16();
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_routes_use_specificity_decoding_and_parameter_limits() {
    let app = create(Root, NestFactoryOptions::embedded()).await.unwrap();
    assert_eq!(app.getHttpAdapter().getType(), "node");
    let router = NodeRouter::new(&app);
    router
        .get(
            Some("/manual"),
            Arc::new(|_, _| {
                Box::pin(async {
                    Ok(Arc::new(String::from("ok"))
                        as nest_core::injector::instance_wrapper::Instance)
                })
            }),
        )
        .unwrap();
    for (path, result) in [
        ("/fallback/:id", "ordinary"),
        ("/fallback/*rest", "wildcard"),
    ] {
        router
            .get(
                Some(path),
                Arc::new(move |_, _| {
                    Box::pin(async move {
                        Ok(Arc::new(result) as nest_core::injector::instance_wrapper::Instance)
                    })
                }),
            )
            .unwrap();
    }
    assert_eq!(send(&app, "/manual", "", "").await, (200, "ok".into()));
    assert_eq!(
        send(&app, &format!("/fallback/{}", "x".repeat(101)), "", "").await,
        (200, "wildcard".into())
    );
    assert_eq!(
        send(&app, "/%70ages/list?x=y", "", "").await,
        (200, "static".into())
    );
    assert_eq!(
        send(&app, "/pages/a%2Fb", "", "").await,
        (200, "a/b".into())
    );
    assert_eq!(send(&app, "/pages/%xx", "", "").await.0, 400);
    assert_eq!(
        send(&app, &format!("/pages/{}", "x".repeat(101)), "", "")
            .await
            .0,
        414
    );
    assert_eq!(
        send(&app, &format!("/pages/{}", "x".repeat(100)), "", "")
            .await
            .0,
        200
    );
    app.close().await.unwrap();
}
#[tokio::test]
async fn inject_decodes_json_forms_and_text_with_real_parser() {
    let app = create(Root, NestFactoryOptions::embedded()).await.unwrap();
    let utf16: Vec<_> = r#"{"value":12}"#.encode_utf16().flat_map(u16::to_be_bytes).collect();
    assert_eq!(
        send(&app, "/echo", "application/json; charset=utf-16", utf16).await,
        (201, r#"{"value":12}"#.into())
    );
    assert_eq!(
        send(&app, "/echo", "application/json", "").await,
        (201, "{}".into())
    );
    assert_eq!(
        send(&app, "/echo", "application/json", "false").await.0,
        400
    );
    assert_eq!(
        send(
            &app,
            "/echo",
            "application/json",
            r#"{"x":[{"__proto__":{}}]}"#
        )
        .await
        .0,
        400
    );
    assert_eq!(
        send(&app, "/echo", "application/json;charset=latin1", "{}")
            .await
            .0,
        415
    );
    assert_eq!(
        send(&app, "/echo", "text/plain;charset=windows-1252", vec![0x80])
            .await
            .1,
        "€"
    );
    assert_eq!(
        send(
            &app,
            "/echo",
            "application/x-www-form-urlencoded;charset=iso-8859-1",
            "v=%E9"
        )
        .await
        .1,
        r#"{"v":"é"}"#
    );
    app.close().await.unwrap();
}
#[tokio::test]
async fn upload_interceptors_enforce_fields_before_controller() {
    let app = create(Root, NestFactoryOptions::embedded()).await.unwrap();
    let content = "multipart/form-data; boundary=boundary";
    let field = "--boundary\r\nContent-Disposition: form-data; name=\"label\"\r\n\r\nvalue\r\n";
    let file = "--boundary\r\nContent-Disposition: form-data; name=\"avatar\"; filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\nhello\r\n";
    let one = format!("{field}{file}--boundary--\r\n");
    for (path, expected) in [
        ("/single", "value"),
        ("/many", "many"),
        ("/any", "any"),
        ("/fields", "grouped"),
    ] {
        assert_eq!(
            send(&app, path, content, one.clone()).await,
            (201, expected.into()),
            "{path}"
        );
    }
    assert_eq!(send(&app, "/none", content, one.clone()).await.0, 400);
    assert_eq!(
        send(&app, "/single", content, one.replace("avatar", "other"))
            .await
            .0,
        400
    );
    assert_eq!(
        send(
            &app,
            "/many",
            content,
            format!("{file}{file}--boundary--\r\n")
        )
        .await
        .0,
        400
    );
    assert_eq!(
        send(&app, "/any", content, one.replace("label", "__proto__[a]"))
            .await
            .0,
        400
    );
    app.close().await.unwrap();
}
#[tokio::test]
async fn view_locals_are_overridden_per_render() {
    use serde_json::{Value, json};
    let app = create(Root, NestFactoryOptions::embedded()).await.unwrap();
    app.setLocal("title", "default").unwrap();
    app.setViewEngine(Arc::new(
        |_: String, data: nest_core::injector::instance_wrapper::Instance| async move {
            Ok(data.downcast_ref::<Value>().unwrap()["title"]
                .as_str()
                .unwrap()
                .to_owned())
        },
    ))
    .unwrap();
    let render = app.getConfig().getViewRenderer().unwrap();
    assert_eq!(
        render("page".into(), Arc::new(json!({"title":"custom"})))
            .await
            .unwrap(),
        "custom"
    );
    assert_eq!(
        render("page".into(), Arc::new(json!({}))).await.unwrap(),
        "default"
    );
    app.close().await.unwrap();
}
#[test]
fn node_path_and_parser_utilities() {
    use nest_platform_hyper::{adapters::utils::*, body_parser::*, router::utils::*};
    assert_eq!(
        getRoutingPath("https://host/%61/%2F?q=1").unwrap(),
        "/a/%2F"
    );
    assert!(getRoutingPath("/x#y").is_err());
    assert_eq!(getRawPrefixEnd("/%61/b", "/a").unwrap(), 4);
    assert_eq!(getCommonPrefix(&["/α/b", "/α/c"]), "/α/");
    assert_eq!(getPrefixSkips(&[Some("/a"), Some("/ab"), None]), [2, 2, 3]);
    assert_eq!(
        getDecodedForms("/%40/%2525").unwrap(),
        ("/@/%25".into(), "/@/%".into())
    );
    assert_eq!(loosen("/a///"), "/a");
    assert_eq!(getHostname(Some("[::1]:9000")), Some("[::1]"));
    assert_eq!(
        getMediaTypeVersion(["text/plain;x=\";v=1\",app/json;v=2"], "v=").as_deref(),
        Some("2")
    );
    assert_eq!(parseLimit("1.5 kb").unwrap(), 1536);
    assert!(parseLimit("1.2.3 MB").is_err());
    assert_eq!(
        getCharset("text/plain; x=\";charset=bad\"; charset=\"UTF-8\"").as_deref(),
        Some("utf-8")
    );
    assert_eq!(decode(&[0xef, 0xbb, 0xbf, b'a'], "utf-8").unwrap(), "a");
}

use nest_platform_hyper::{
    FilesInterceptorWithOptions, MulterLimits, MulterModule, MulterModuleAsyncOptions,
    MulterModuleOptions,
};
fn limits() -> MulterModuleOptions {
    MulterModuleOptions {
        limits: MulterLimits {
            files: Some(1),
            fileSize: Some(3),
            ..Default::default()
        },
        ..Default::default()
    }
}
#[derive(Default)]
struct Uploads;
#[Controller("upload")]
impl Uploads {
    #[Post("sparse")]
    #[UseInterceptors(NoFilesInterceptor())]
    fn sparse(&self, #[Body] body: HttpValue) -> String {
        assert_eq!(
            body.property("tags"),
            Some(HttpValue::Array(vec![
                HttpValue::from("a"),
                HttpValue::from("b")
            ]))
        );
        assert_eq!(
            body.property("user").unwrap().property("ids"),
            Some(HttpValue::Array(vec![HttpValue::from("7")]))
        );
        "ok".into()
    }
    #[Post("small")]
    #[UseInterceptors(AnyFilesInterceptor())]
    fn small(&self) -> String {
        "small".into()
    }
    #[Post("large")]
    #[UseInterceptors(FilesInterceptorWithOptions("avatar",None,MulterModuleOptions{limits:MulterLimits{fileSize:Some(5),..Default::default()},..Default::default()}))]
    fn large(&self) -> String {
        "large".into()
    }
    #[Post("rejected")]
    #[UseInterceptors(FilesInterceptorWithOptions("avatar", None, cleanup_options()))]
    #[UsePipes(reject_upload())]
    fn rejected(&self, #[UploadedFiles] _files: HttpValue) -> String {
        panic!("rejected files reached handler")
    }
    #[Post("accepted")]
    #[UseInterceptors(FilesInterceptorWithOptions("avatar", None, cleanup_options()))]
    fn accepted(&self) -> String {
        "ok".into()
    }
    #[Post("skip")]
    #[UseInterceptors(FilesInterceptorWithOptions("avatar",None,MulterModuleOptions{limits:MulterLimits{fileSize:Some(5),..Default::default()},fileFilter:Some(Arc::new(|_,_|Ok(false))),storage:Some(Arc::new(|_,_|panic!("rejected file reached storage"))),..Default::default()}))]
    fn skip(&self, #[UploadedFiles] files: HttpValue) -> String {
        assert_eq!(files, HttpValue::Array(vec![]));
        "skip".into()
    }
}
#[derive(Default)]
#[Module(imports=[MulterModule::register(limits())],controllers=[Uploads])]
struct SyncUpload;
#[derive(Default)]
#[Module(imports=[MulterModule::registerAsync(MulterModuleAsyncOptions::useFactory(vec![],|_| async{tokio::task::yield_now().await;Ok(limits())}))],controllers=[Uploads])]
struct AsyncUpload;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_registration_local_override_and_filter_reach_http() {
    let content = "multipart/form-data; boundary=boundary";
    let file = "--boundary\r\nContent-Disposition: form-data; name=\"avatar\"; filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\nhello\r\n";
    for app in [
        create(SyncUpload, NestFactoryOptions::embedded())
            .await
            .unwrap(),
        create(AsyncUpload, NestFactoryOptions::embedded())
            .await
            .unwrap(),
    ] {
        let mut form = String::new();
        for (name, value) in [("tags[3]", "b"), ("tags[1]", "a"), ("user[ids][1000]", "7")] {
            form.push_str(&format!(
                "--boundary\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
            ));
        }
        form.push_str("--boundary--\r\n");
        assert_eq!(
            send(&app, "/upload/sparse", content, form).await,
            (201, "ok".into())
        );
        for (path, n, expected) in [
            ("small", 1, 413),
            ("large", 1, 201),
            ("large", 2, 400),
            ("skip", 1, 201),
        ] {
            let (status, body) = send(
                &app,
                &format!("/upload/{path}"),
                content,
                format!("{}--boundary--\r\n", file.repeat(n)),
            )
            .await;
            assert_eq!(status, expected, "{path}: {body}");
        }
        app.close().await.unwrap();
    }
}
#[test]
fn request_type_distinguishes_absent_body_and_suffixes() {
    use nest_platform_hyper::{
        NodeRequest,
        body_parser::{TypeMatch, createTypeMatcher, toVerifyError},
    };
    let mut req = nest_core::adapters::HttpRequest::new("POST", "/");
    req.setHeader("Content-Type", "Application/Problem+JSON; charset=utf-8");
    assert_eq!(NodeRequest::is(&req, &["json"]), TypeMatch::NoBody);
    req.setHeader("content-length", "0");
    assert_eq!(NodeRequest::is(&req, &["json"]), TypeMatch::Mismatch);
    assert_eq!(
        NodeRequest::is(&req, &["+json"]),
        TypeMatch::Matched("application/problem+json".into())
    );
    assert!(createTypeMatcher(
        Some(vec!["*/*+json".into()]),
        "text/plain"
    )(&req));
    let error = toVerifyError("denied", Some(200), None, vec![7]);
    assert_eq!(error.status, 403);
    assert!(error.expose);
    assert_eq!(error.body, [7]);
    assert!(!toVerifyError("failed", Some(500), None, vec![]).expose);
}

#[test]
fn manual_redirect_negotiates_and_commits_once() {
    use nest_core::adapters::{HttpRequest, ResponseRef};
    use nest_platform_hyper::NodeResponse;
    for (method, accept, content) in [
        ("HEAD", "text/html", "html"),
        ("GET", "text/html, text/plain;q=0.1", "html"),
        ("GET", "text/html;q=0,*/*", "plain"),
        ("GET", "application/json", ""),
    ] {
        let mut req = HttpRequest::new(method, "/");
        req.setHeader("accept", accept);
        let res = ResponseRef::default();
        res.lock()
            .unwrap()
            .headers
            .insert("vary".into(), vec!["Origin".into()]);
        let node = NodeResponse::new(&req, &res);
        node.redirect(302, "/a b?a=1&b=2").unwrap();
        assert!(node.sendStatus(404).is_err());
        let r = res.lock().unwrap();
        assert_eq!(r.headers["location"], ["/a%20b?a=1&b=2"]);
        assert_eq!(r.headers["vary"], ["Origin, Accept"]);
        if method == "HEAD" {
            assert!(r.body.is_none());
            assert_ne!(r.headers["content-length"], ["0"]);
        } else {
            let HttpValue::String(body) = r
                .body
                .as_ref()
                .unwrap()
                .downcast_ref::<HttpValue>()
                .unwrap()
            else {
                panic!()
            };
            assert_eq!(body.contains("&amp;"), content == "html");
            assert_eq!(body.is_empty(), content.is_empty());
        }
    }
}

#[tokio::test]
async fn manual_file_head_ranges_and_request_cleanup() {
    use nest_core::adapters::{HttpRequest, ResponseRef};
    use nest_platform_hyper::{NodeResponse, NodeSendFileOptions};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let options = || NodeSendFileOptions {
        root: Some(env!("CARGO_MANIFEST_DIR").into()),
        ..Default::default()
    };
    let mut req = HttpRequest::new("HEAD", "/download");
    req.setHeader("range", "bytes=0-3");
    let res = ResponseRef::default();
    let response = NodeResponse::new(&req, &res);
    let closes = Arc::new(AtomicUsize::new(0));
    let count = closes.clone();
    response.onClose(move || {
        count.fetch_add(1, Ordering::SeqCst);
    });
    response.sendFile("Cargo.toml", options()).await.unwrap();
    {
        let sent = res.lock().unwrap();
        assert_eq!(sent.status, Some(200));
        assert_eq!(
            sent.headers["content-length"],
            [include_bytes!("../Cargo.toml").len().to_string()]
        );
        assert!(sent.headers.contains_key("etag"));
        assert!(sent.body.is_none());
    }
    assert_eq!(closes.load(Ordering::SeqCst), 0);
    drop(req.lifetime());
    drop(req.lifetime());
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    let mut get = HttpRequest::new("GET", "/download");
    get.setHeader("range", "bytes=0-3");
    let part = ResponseRef::default();
    NodeResponse::new(&get, &part)
        .sendFile("Cargo.toml", options())
        .await
        .unwrap();
    {
        let sent = part.lock().unwrap();
        assert_eq!(sent.status, Some(206));
        assert!(sent.headers["content-range"][0].starts_with("bytes 0-3/"));
    }
    for (file, expected) in [
        ("not-found.txt", 404),
        ("../Cargo.toml", 403),
        ("adapters", 404),
    ] {
        let res = ResponseRef::default();
        let req = HttpRequest::new("GET", "/");
        let node = NodeResponse::new(&req, &res);
        let err = node.sendFile(file, options()).await.unwrap_err();
        assert_eq!(err.status(), expected);
        assert!(!res.lock().unwrap().sent);
    }
}
#[test]
fn text_response_preserves_explicit_charset() {
    use nest_core::adapters::{HttpRequest, ResponseRef};
    use nest_platform_hyper::NodeResponse;
    for (original, expected) in [
        ("text/html", "text/html; charset=utf-8"),
        ("text/plain; Charset=ascii", "text/plain; Charset=ascii"),
        ("image/png", "image/png"),
    ] {
        let req = HttpRequest::new("GET", "/");
        let res = ResponseRef::default();
        res.lock()
            .unwrap()
            .headers
            .insert("content-type".into(), vec![original.into()]);
        NodeResponse::new(&req, &res).send("hé").unwrap();
        let sent = res.lock().unwrap();
        assert_eq!(sent.headers["content-type"], [expected]);
        assert_eq!(sent.headers["content-length"], ["3"]);
    }
}

static REMOVED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
fn cleanup_options() -> MulterModuleOptions {
    MulterModuleOptions {
        removeFile: Some(Arc::new(|file| {
            if file.metadata.originalName == "a.txt" {
                REMOVED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        })),
        ..Default::default()
    }
}
fn reject_upload() -> nest_core::pipes::pipes_consumer::PipeTransform {
    Arc::new(|_, _| Box::pin(async { Err("invalid file".into()) }))
}
#[tokio::test]
async fn only_pipe_rejected_uploads_invoke_storage_removal_on_close() {
    let app = create(SyncUpload, NestFactoryOptions::embedded())
        .await
        .unwrap();
    let content = "multipart/form-data; boundary=boundary";
    let data = "--boundary\r\nContent-Disposition: form-data; name=\"avatar\"; filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\nabc\r\n--boundary--\r\n";
    assert_eq!(send(&app, "/upload/accepted", content, data).await.0, 201);
    assert_eq!(REMOVED.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(send(&app, "/upload/rejected", content, data).await.0 >= 400);
    assert_eq!(REMOVED.load(std::sync::atomic::Ordering::SeqCst), 1);
    app.close().await.unwrap();
}

#[derive(Default)]
struct OtherUploads;
#[Controller("other")]
impl OtherUploads {
    #[Post("small")]
    #[UseInterceptors(AnyFilesInterceptor())]
    fn small(&self) -> String {
        "second".into()
    }
}
fn larger_limit() -> MulterModuleOptions {
    let mut options = limits();
    options.limits.fileSize = Some(10);
    options
}
#[derive(Default)]
#[Module(imports=[MulterModule::register(larger_limit())],controllers=[OtherUploads])]
struct OtherUploadModule;
#[derive(Default)]
#[Module(imports=[SyncUpload,OtherUploadModule])]
struct TwoUploads;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_options_follow_the_declaring_controller_module() {
    let app = create(TwoUploads, NestFactoryOptions::embedded())
        .await
        .unwrap();
    let content = "multipart/form-data; boundary=local";
    let body = "--local\r\nContent-Disposition: form-data; name=\"avatar\"; filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\nhello\r\n--local--\r\n";
    let (a, b) = tokio::join!(
        send(&app, "/upload/small", content, body),
        send(&app, "/other/small", content, body)
    );
    assert_eq!(a.0, 413);
    assert_eq!(b, (201, "second".into()));
    app.close().await.unwrap();
}


#[tokio::test]
async fn custom_media_parser_and_transport_multipart_storage_run_before_routes() {
    let app = create(Root, NestFactoryOptions::embedded()).await.unwrap();
    app.registerBodyDecoder(
        "application/x-probe",
        Arc::new(|_, bytes| Ok(HttpValue::String(format!("probe-{}", bytes.len())))),
    )
    .unwrap();
    app.enableMultipart(Some(Default::default())).unwrap();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = calls.clone();
    app.setUploadStorage(Some(Arc::new(move |_, _| {
        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(None)
    })))
    .unwrap();
    assert_eq!(
        send(&app, "/echo", "application/x-probe; charset=utf-8", "abc").await,
        (201, "probe-3".into())
    );
    let form = "--x\r\nContent-Disposition: form-data; name=\"avatar\"; filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\ntext\r\n--x--\r\n";
    assert_eq!(
        send(&app, "/any", "multipart/form-data; boundary=x", form)
            .await
            .0,
        201
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    app.close().await.unwrap();
}
