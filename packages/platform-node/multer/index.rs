#[path = "interceptors/index.rs"]
pub mod interceptors;
pub use interceptors::*;
#[path = "multer/multer.constants.rs"]
pub mod constants;
#[path = "files.constants.rs"]
mod files_constants;
#[path = "multer.constants.rs"]
mod module_constants;
pub use files_constants::*;
pub use module_constants::*;
#[path = "interfaces/index.rs"]
pub mod interfaces;
pub use interfaces::*;
#[path = "multer.module.rs"]
mod multer_module;
pub use multer_module::MulterModule;
#[path = "multer/multer.utils.rs"]
pub mod utils;
pub use nest_core::MultipartOptions as MulterOptions;
use nest_core::{
    HttpError, RouteFailure,
    adapters::{
        HttpRequest, HttpValue, StoredUploads, parse_multipart, upload_storage::MultipartFields,
    },
    injector::instance_wrapper::Instance,
    interceptors::interceptors_consumer::NestInterceptor,
};
use std::{collections::BTreeMap, sync::Arc};
pub use utils::{applyDefaultLimits, mergeMulterOptions};

#[derive(Clone)]
enum Mode {
    Single(String),
    Many(String, Option<usize>),
    Fields(BTreeMap<String, Option<usize>>),
    Any,
    None,
}
fn interceptor(mode: Mode) -> NestInterceptor {
    with_options(mode, Default::default())
}
fn with_options(mode: Mode, options: MulterModuleOptions) -> NestInterceptor {
    let mode = Arc::new(mode);
    Arc::new(move |context, next| {
        let mode = mode.clone();
        let options = options.clone();
        Box::pin(async move {
            let req = context
                .switchToHttp()
                .request()
                .ok_or("upload interceptor requires HTTP")?;
            if let Err(error) = runMulter(&req, &mode, &options).await {
                return Ok(Arc::new(RouteFailure(error)) as Instance);
            }
            next().await
        })
    })
}
async fn runMulter(
    req: &HttpRequest,
    mode: &Mode,
    local: &MulterModuleOptions,
) -> Result<(), HttpError> {
    let media = req
        .header("content-type")
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if !media.starts_with("multipart/") {
        return Ok(());
    }
    if media != "multipart/form-data" {
        return Err(HttpError::new(
            415,
            constants::busboyExceptions::UNSUPPORTED_CONTENT_TYPE,
        ));
    }
    let global = if let Some(module) = req.extensions.get::<nest_core::ModuleRef>() {
        let token =
            nest_core::injector::instance_wrapper::InjectionToken::named(MULTER_MODULE_OPTIONS);
        module
            .getVisibleProvider(&token)
            .map_err(HttpError::Unknown)?
            .map(|value| {
                value
                    .downcast::<MulterModuleOptions>()
                    .map_err(|_| HttpError::Unknown("Invalid multer module options".into()))
            })
            .transpose()?
            .unwrap_or_default()
    } else {
        req.extensions
            .get::<MulterModuleOptions>()
            .unwrap_or_default()
    };
    let options = mergeMulterOptions(&global, local);
    let limits = applyDefaultLimits(&options.limits);
    let mut parsed = req.clone();
    let decisions = Arc::new(std::sync::Mutex::new(Vec::new()));
    let pre_parsed = StoredUploads::fromRequest(req).is_some();
    if !pre_parsed {
        let bytes = match std::mem::replace(&mut parsed.body, HttpValue::Null) {
            HttpValue::Bytes(bytes) => bytes,
            _ => std::mem::take(&mut parsed.rawBody),
        };
        let mode = mode.clone();
        let callbacks = options.clone();
        let choices = decisions.clone();
        let counts = std::sync::Mutex::new(BTreeMap::new());
        let selector: nest_core::adapters::UploadStorageSelector =
            Arc::new(move |request, metadata| {
                check_field(&mode, &metadata.fieldName, &mut counts.lock().unwrap())?;
                let accepted = keep_file(&callbacks, request, metadata)?;
                choices.lock().unwrap().push(accepted);
                if accepted && let Some(store) = &callbacks.storage {
                    return store(request, metadata);
                }
                Ok(None)
            });
        parse_multipart(&mut parsed, bytes, &limits, Some(&selector), None)
            .await
            .map_err(|err| match err {
                HttpError::Exception {
                    status: 413,
                    response: HttpValue::String(ref text),
                    ..
                } if text == "Too many uploaded files" => HttpError::new(400, "Too many files"),
                HttpError::Exception {
                    status: 413,
                    response: HttpValue::String(ref text),
                    ..
                } if text == "Too many multipart parts" => {
                    HttpError::new(400, constants::multerExceptions::LIMIT_PART_COUNT)
                }
                other => other,
            })?;
    }
    let uploads = StoredUploads::fromRequest(&parsed)
        .ok_or_else(|| HttpError::new(400, "Invalid multipart body"))?;
    let mut grouped: BTreeMap<String, Vec<HttpValue>> = BTreeMap::new();
    if uploads.0.len() > limits.maxFiles {
        return Err(HttpError::new(400, "Too many files"));
    }
    let choices = std::mem::take(&mut *decisions.lock().unwrap());
    let mut counts = BTreeMap::new();
    let mut accepted = Vec::new();
    let mut retained = Vec::new();
    for (index, file) in uploads.0.iter().enumerate() {
        let key = &file.metadata.fieldName;
        if file.metadata.size > limits.maxFileBytes as u64 {
            return Err(HttpError::new(
                413,
                constants::multerExceptions::LIMIT_FILE_SIZE,
            ));
        }
        let keep = if pre_parsed {
            check_field(mode, key, &mut counts)?;
            keep_file(&options, req, &file.metadata)?
        } else {
            *choices
                .get(index)
                .ok_or_else(|| HttpError::Unknown("Missing upload decision".into()))?
        };
        if keep {
            retained.push(file.clone());
            accepted.push(file.value.clone());
            grouped
                .entry(key.clone())
                .or_default()
                .push(file.value.clone());
        }
    }
    if let Some(remove) = options.removeFile {
        utils::removeFilesOnPipeRejection(req, StoredUploads(retained.clone()), remove);
    }
    if retained.len() != uploads.0.len() {
        req.extensions.insert(StoredUploads(retained));
    }
    let (file, files) = match mode {
        Mode::Single(_) => (accepted.pop(), None),
        Mode::None => (None, None),
        Mode::Fields(_) => (
            None,
            Some(HttpValue::Object(
                grouped
                    .into_iter()
                    .map(|(k, v)| (k, HttpValue::Array(v)))
                    .collect(),
            )),
        ),
        _ => (None, Some(HttpValue::Array(accepted))),
    };
    req.extensions.insert(MultipartFields {
        body: utils::closeArrayGaps(parsed.body)?,
        file,
        files,
    });
    Ok(())
}

fn check_field(
    mode: &Mode,
    key: &str,
    counts: &mut BTreeMap<String, usize>,
) -> Result<(), HttpError> {
    let max = match mode {
        Mode::Single(name) if name == key => 1,
        Mode::Many(name, limit) if name == key => limit.unwrap_or(usize::MAX),
        Mode::Fields(fields) => fields
            .get(key)
            .copied()
            .unwrap_or(Some(0))
            .unwrap_or(usize::MAX),
        Mode::Any => usize::MAX,
        _ => 0,
    };
    let count = counts.entry(key.to_owned()).or_default();
    if *count >= max {
        return Err(HttpError::new(
            400,
            format!(
                "{} - {key}",
                constants::multerExceptions::LIMIT_UNEXPECTED_FILE
            ),
        ));
    }
    *count += 1;
    Ok(())
}
fn keep_file(
    options: &MulterModuleOptions,
    req: &HttpRequest,
    meta: &nest_core::adapters::UploadMetadata,
) -> Result<bool, HttpError> {
    let Some(filter) = &options.fileFilter else {
        return Ok(true);
    };
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| filter(req, meta)))
        .map_err(|_| HttpError::Unknown("File filter failed".into()))?
}
