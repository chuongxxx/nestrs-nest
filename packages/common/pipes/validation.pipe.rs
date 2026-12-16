use super::{
    ExceptionFactory,
    native_pipe::{NativePipe, TransformFuture, asHttpValue, native_pipe},
};
use crate::{
    HttpError, HttpValue, Instance, contracts::json_value::to_json,
    contracts::pipe::PipeArgumentMetadata,
};
use crate::{
    HttpStatus,
    utils::{httpErrorByCode, strip_proto_keys::stripProtoKeys},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    any::TypeId,
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ValidationError {
    pub property: String,
    pub constraints: BTreeMap<String, String>,
    pub children: Vec<Self>,
}
impl ValidationError {
    pub fn new(property: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            property: property.into(),
            constraints: BTreeMap::from([("validation".into(), message.into())]),
            children: Vec::new(),
        }
    }
}

#[derive(Clone, Default)]
pub struct ValidatorOptions {
    pub whitelist: bool,
    pub forbidNonWhitelisted: bool,
    pub forbidUnknownValues: bool,
    pub stopAtFirstError: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum ValidationErrorFormat {
    #[default]
    List,
    Grouped,
}
#[derive(Clone)]
pub struct ValidationPipeOptions {
    pub errorFormat: ValidationErrorFormat,
    pub transform: bool,
    pub disableErrorMessages: bool,
    pub validateCustomDecorators: bool,
    pub expectedType: Option<TypeId>,
    pub errorHttpStatusCode: HttpStatus,
    pub exceptionFactory: Option<ExceptionFactory<Vec<ValidationError>>>,
    pub maxErrorMessagesLength: Option<usize>,
    pub validatorOptions: ValidatorOptions,
}
impl Default for ValidationPipeOptions {
    fn default() -> Self {
        Self {
            transform: false,
            errorFormat: ValidationErrorFormat::List,
            disableErrorMessages: false,
            validateCustomDecorators: false,
            expectedType: None,
            errorHttpStatusCode: HttpStatus::BAD_REQUEST,
            exceptionFactory: None,
            maxErrorMessagesLength: None,
            validatorOptions: ValidatorOptions::default(),
        }
    }
}

type DtoDecodeFn =
    dyn Fn(Value, &ValidatorOptions) -> Result<(Instance, Value), Vec<ValidationError>>
        + Send
        + Sync;
type DtoDecoder = Arc<DtoDecodeFn>;

/// Native DTO metadata carried with one parameter's pipe chain. Explicit
/// per-pipe decoder registration still takes precedence.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct NativeDtoValidation {
    metatype: TypeId,
    optional: bool,
    decode: fn(Value, &ValidatorOptions) -> Result<(Instance, Value), Vec<ValidationError>>,
}

impl NativeDtoValidation {
    #[doc(hidden)]
    pub fn of<T: DeserializeOwned + Serialize + validator::Validate + Send + Sync + 'static>(
        optional: bool,
    ) -> Self {
        Self {
            metatype: TypeId::of::<T>(),
            optional,
            decode: |input, options| {
                decode_dto(input, options, &crate::interfaces::SerdeTransformer, &Default::default(),
                    &validate_native_dto::<T>)
            },
        }
    }
}

tokio::task_local! {
    static ROUTE_DTO: Option<NativeDtoValidation>;
}

#[doc(hidden)]
pub async fn withRouteDtoValidation<F: std::future::Future>(
    dto: Option<NativeDtoValidation>,
    pipes: F,
) -> F::Output {
    if dto.is_some() || ROUTE_DTO.try_with(Option::is_some).unwrap_or(false) {
        ROUTE_DTO.scope(dto, pipes).await
    } else {
        pipes.await
    }
}

type AsyncValidation = Arc<
    dyn Fn(
            Instance,
            ValidatorOptions,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<ValidationError>> + Send>>
        + Send
        + Sync,
>;
#[derive(Clone, Default)]
pub struct ValidationPipe {
    options: ValidationPipeOptions,
    decoders: HashMap<TypeId, DtoDecoder>,
    async_validators: HashMap<TypeId, AsyncValidation>,
    nested_fields: HashMap<TypeId, Vec<Vec<String>>>,
    validated_types: std::collections::HashSet<TypeId>,
}
impl ValidationPipe {
    pub fn new(options: ValidationPipeOptions) -> Self {
        Self {
            options,
            ..Self::default()
        }
    }
    pub fn withDto<T: DeserializeOwned + Serialize + Send + Sync + 'static>(self) -> Self {
        let mut pipe = self.withValidator::<T>(|_, _| Vec::new());
        pipe.validated_types.remove(&TypeId::of::<T>());
        pipe
    }
    /// Mark the fields corresponding to ValidateNested. Array indices are
    /// supplied by the input, e.g. "pages.sections" covers every page.
    pub fn withNestedValidation<T: 'static>(mut self, path: &str) -> Self {
        let segments: Vec<_> = path.split('.').map(str::to_owned).collect();
        if segments.iter().all(|key| !key.is_empty()) {
            let paths = self.nested_fields.entry(TypeId::of::<T>()).or_default();
            if !paths.contains(&segments) {
                paths.push(segments);
            }
        }
        self
    }
    pub fn hasValidationRules(&self, metatype: TypeId) -> bool {
        self.validated_types.contains(&metatype) || self.nested_fields.contains_key(&metatype)
    }
    pub fn withValidatedDto<
        T: DeserializeOwned + Serialize + validator::Validate + Send + Sync + 'static,
    >(
        self,
    ) -> Self {
        self.withValidator::<T>(validate_native_dto::<T>)
    }
    pub fn withValidator<T>(
        self,
        validate: impl Fn(&T, &ValidatorOptions) -> Vec<ValidationError> + Send + Sync + 'static,
    ) -> Self
    where
        T: DeserializeOwned + Serialize + Send + Sync + 'static,
    {
        self.withValidatorPackage::<T>(validate)
    }
    pub fn withValidatorPackage<T>(
        self,
        validate: impl crate::interfaces::ValidatorPackage<T> + 'static,
    ) -> Self
    where
        T: DeserializeOwned + Serialize + Send + Sync + 'static,
    {
        self.withPackages::<T>(
            crate::interfaces::SerdeTransformer,
            Default::default(),
            validate,
        )
    }
    /// Use the application's class-transformer equivalent before validating
    /// the typed DTO. The same transformer supplies the whitelist projection.
    pub fn withPackages<T: Send + Sync + 'static>(
        mut self,
        transformer: impl crate::interfaces::TransformerPackage<T> + 'static,
        options: crate::interfaces::ClassTransformOptions,
        validate: impl crate::interfaces::ValidatorPackage<T> + 'static,
    ) -> Self {
        self.async_validators.remove(&TypeId::of::<T>());
        self.validated_types.insert(TypeId::of::<T>());
        self.decoders.insert(
            TypeId::of::<T>(),
            Arc::new(move |input, opts| {
                decode_dto(input, opts, &transformer, &options, &validate)
            }),
        );
        self
    }

    pub fn withAsyncValidatorPackage<T>(
        self,
        validator: impl crate::interfaces::AsyncValidatorPackage<T> + 'static,
    ) -> Self
    where
        T: DeserializeOwned + Serialize + Send + Sync + 'static,
    {
        self.withAsyncPackages::<T>(
            crate::interfaces::SerdeTransformer,
            Default::default(),
            validator,
        )
    }
    pub fn withAsyncPackages<T: Send + Sync + 'static>(
        self,
        transformer: impl crate::interfaces::TransformerPackage<T> + 'static,
        options: crate::interfaces::ClassTransformOptions,
        validator: impl crate::interfaces::AsyncValidatorPackage<T> + 'static,
    ) -> Self {
        let mut pipe =
            self.withPackages::<T>(transformer, options, |_: &T, _: &ValidatorOptions| {
                Vec::new()
            });
        pipe.validated_types.insert(TypeId::of::<T>());
        let validator = Arc::new(validator);
        pipe.async_validators.insert(
            TypeId::of::<T>(),
            Arc::new(move |dto, options| {
                let validator = validator.clone();
                Box::pin(async move {
                    match dto.downcast::<T>() {
                        Ok(dto) => validator.validate(dto, options).await,
                        Err(_) => vec![ValidationError::new("", "Invalid validator input type")],
                    }
                })
            }),
        );
        pipe
    }
    pub async fn transformAsync(
        &self,
        value: Instance,
        metadata: &PipeArgumentMetadata,
    ) -> Result<Instance, HttpError> {
        let metatype = self.options.expectedType.or(metadata.metatype);
        let Some((validator, decoder)) =
            metatype.and_then(|id| self.async_validators.get(&id).zip(self.decoders.get(&id)))
        else {
            return self.transform(value, metadata);
        };
        if metadata.r#type == "custom" && !self.options.validateCustomDecorators {
            return Ok(value);
        }
        let (dto, json) = self.decode(value, decoder.as_ref(), metatype, metadata)?;
        let errors = validator(dto.clone(), self.options.validatorOptions.clone()).await;
        if !errors.is_empty() {
            return Err(self.createExceptionFactory(errors));
        }
        if self.options.transform {
            Ok(dto)
        } else {
            Ok(Arc::new(json))
        }
    }
    pub fn transform(
        &self,
        value: Instance,
        metadata: &PipeArgumentMetadata,
    ) -> Result<Instance, HttpError> {
        if metadata.r#type == "custom" && !self.options.validateCustomDecorators {
            return Ok(value);
        }
        let metatype = self.options.expectedType.or(metadata.metatype);
        if metatype.is_some_and(|id| self.async_validators.contains_key(&id)) {
            return Err(HttpError::Unknown(
                "async validator requires transformAsync".into(),
            ));
        }
        let registered = metatype.and_then(|id| self.decoders.get(&id));
        let native = ROUTE_DTO.try_with(|dto| *dto).ok().flatten()
            .filter(|dto| Some(dto.metatype) == metatype);
        if registered.is_none()
            && native.is_some_and(|dto| dto.optional)
            && matches!(asHttpValue(&value), Some(HttpValue::Null))
        {
            return Ok(value);
        }
        let decoder = registered.map(Arc::as_ref)
            .or_else(|| native.as_ref().map(|dto| &dto.decode as &DtoDecodeFn));
        let Some(decoder) = decoder else {
            if self.options.validatorOptions.forbidUnknownValues
                && metatype.is_some()
                && asHttpValue(&value).is_some_and(|value| matches!(value, HttpValue::Object(_)))
            {
                return Err(self.createExceptionFactory(vec![ValidationError::new(
                    "",
                    "an unknown value was passed to the validate function",
                )]));
            }
            return Ok(if self.options.transform {
                transformPrimitive(value, metadata, metatype)
            } else {
                value
            });
        };
        let (dto, json) = self.decode(value, decoder, metatype, metadata)?;
        if self.options.transform {
            Ok(dto)
        } else {
            Ok(Arc::new(json))
        }
    }
    fn decode(
        &self,
        value: Instance,
        decoder: &DtoDecodeFn,
        metatype: Option<TypeId>,
        metadata: &PipeArgumentMetadata,
    ) -> Result<(Instance, Value), HttpError> {
        let input = asHttpValue(&value).ok_or_else(|| {
            self.createExceptionFactory(vec![ValidationError::new("", "Invalid value")])
        })?;
        if let Some(id) = metatype {
            if matches!(input, HttpValue::Bytes(_))
                && (self.hasValidationRules(id)
                    || ROUTE_DTO.try_with(|dto| dto.is_some_and(|dto| dto.metatype == id))
                        .unwrap_or(false))
            {
                return Err(self.createExceptionFactory(vec![ValidationError::new(
                    metadata.data.as_deref().unwrap_or(metadata.r#type),
                    "Validation failed (object is expected)",
                )]));
            }
            if let Some(paths) = self.nested_fields.get(&id) {
                let errors = findNestedBinaryValues(&input, paths);
                if !errors.is_empty() {
                    return Err(self.createExceptionFactory(errors));
                }
            }
        }
        let nil = matches!(input, HttpValue::Null);
        let mut json = if nil {
            Value::Object(Default::default())
        } else {
            to_json(&input).map_err(HttpError::Unknown)?
        };
        stripProtoKeys(&mut json);
        decoder(json, &self.options.validatorOptions)
            .map(|(dto, output)| (dto, if nil { Value::Null } else { output }))
            .map_err(|errors| self.createExceptionFactory(errors))
    }

    pub fn createExceptionFactory(&self, errors: Vec<ValidationError>) -> HttpError {
        if let Some(factory) = &self.options.exceptionFactory {
            return factory(errors);
        }
        if self.options.disableErrorMessages {
            return httpErrorByCode(self.options.errorHttpStatusCode, HttpValue::Null);
        }
        let status = self.options.errorHttpStatusCode;
        let grouped = self.options.errorFormat == ValidationErrorFormat::Grouped;
        let messages =
            formatValidationErrors(&errors, self.options.maxErrorMessagesLength, grouped);
        if grouped {
            let default = httpErrorByCode(status, HttpValue::Null);
            if let HttpError::Exception {
                response: HttpValue::Object(fields),
                ..
            } = default.responseError()
            {
                let mut body = fields.clone();
                if let Some(label) = body.insert("message".into(), messages.clone()) {
                    body.insert("error".into(), label);
                }
                return httpErrorByCode(status, HttpValue::Object(body));
            }
        }
        httpErrorByCode(status, messages)
    }
}
type PipeRef = std::sync::Weak<
    dyn Fn(Instance, PipeArgumentMetadata) -> crate::contracts::pipe::PipeFuture + Send + Sync,
>;
// Keep the callable ABI for user pipes. Weak identities cannot alias a later
// pipe allocated at the same address and never extend a pipe's lifetime.
static VALIDATORS: std::sync::RwLock<Vec<(PipeRef, bool)>> = std::sync::RwLock::new(Vec::new());
impl ValidationPipe {
    #[doc(hidden)]
    pub fn expectedTypeConfigured(
        callback: &crate::contracts::pipe::PipeTransform,
    ) -> Option<bool> {
        let key = Arc::downgrade(callback);
        VALIDATORS
            .read()
            .unwrap()
            .iter()
            .find_map(|(pipe, expected)| pipe.ptr_eq(&key).then_some(*expected))
    }
}
impl NativePipe for ValidationPipe {
    fn describe(&self, callback: &crate::contracts::pipe::PipeTransform) {
        let mut validators = VALIDATORS.write().unwrap();
        validators.retain(|(pipe, _)| pipe.strong_count() != 0);
        validators.push((
            Arc::downgrade(callback),
            self.options.expectedType.is_some(),
        ));
    }
    fn run(self: Arc<Self>, value: Instance, metadata: PipeArgumentMetadata) -> TransformFuture {
        Box::pin(async move { self.transformAsync(value, &metadata).await })
    }
}
native_pipe!(ValidationPipe);

fn validate_native_dto<T: validator::Validate>(
    dto: &T,
    opts: &ValidatorOptions,
) -> Vec<ValidationError> {
    dto.validate()
        .err()
        .map(|errors| validationErrors(errors, opts.stopAtFirstError))
        .unwrap_or_default()
}

fn decode_dto<T: Send + Sync + 'static>(
    input: Value,
    opts: &ValidatorOptions,
    transformer: &impl crate::interfaces::TransformerPackage<T>,
    options: &crate::interfaces::ClassTransformOptions,
    validate: &impl crate::interfaces::ValidatorPackage<T>,
) -> Result<(Instance, Value), Vec<ValidationError>> {
    let dto = transformer
        .plainToInstance(input.clone(), options)
        .map_err(|error| vec![ValidationError::new("", error)])?;
    let mut errors = validate.validate(&dto, opts);
    let mut output = input;
    if opts.whitelist {
        let serialized = transformer
            .classToPlain(&dto, options)
            .map_err(|error| vec![ValidationError::new("", error)])?;
        filterProperties(&mut output, &serialized, opts.forbidNonWhitelisted, "", &mut errors);
    }
    if errors.is_empty() {
        Ok((Arc::new(dto), output))
    } else {
        Err(errors)
    }
}

fn findNestedBinaryValues(input: &HttpValue, paths: &[Vec<String>]) -> Vec<ValidationError> {
    let mut errors = Vec::new();
    for path in paths {
        let mut stack = vec![(input, 0, Vec::<String>::new())];
        while let Some((current, depth, keys)) = stack.pop() {
            match current {
                HttpValue::Array(items) => {
                    for (index, item) in items.iter().enumerate().rev() {
                        let mut child = keys.clone();
                        child.push(index.to_string());
                        stack.push((item, depth, child));
                    }
                }
                HttpValue::Object(fields) if depth < path.len() => {
                    if let Some(child) = fields.get(&path[depth]) {
                        let mut keys = keys;
                        keys.push(path[depth].clone());
                        stack.push((child, depth + 1, keys));
                    }
                }
                HttpValue::Bytes(_) if depth == path.len() => {
                    if let Some(field) = path.last() {
                        errors.push(toNestedBinaryError(keys, field));
                    }
                }
                _ => {}
            }
        }
    }
    errors
}

fn toNestedBinaryError(mut keys: Vec<String>, field: &str) -> ValidationError {
    let mut error = ValidationError {
        property: keys.pop().unwrap_or_default(),
        constraints: BTreeMap::from([(
            "nestedValidation".into(),
            format!("nested property {field} must be either object or array"),
        )]),
        children: vec![],
    };
    for property in keys.into_iter().rev() {
        error = ValidationError {
            property,
            children: vec![error],
            ..Default::default()
        };
    }
    error
}

fn transformPrimitive(
    value: Instance,
    metadata: &PipeArgumentMetadata,
    metatype: Option<TypeId>,
) -> Instance {
    if !matches!(metadata.r#type, "param" | "query")
        || metadata.data.as_deref().is_none_or(str::is_empty)
    {
        return value;
    }
    let Some(input) = asHttpValue(&value) else {
        return value;
    };
    // Missing params are represented as Null by the transport.
    if matches!(input, HttpValue::Null) {
        return value;
    }
    if metatype == Some(TypeId::of::<bool>()) {
        Arc::new(HttpValue::Bool(
            matches!(input, HttpValue::Bool(true))
                || matches!(input,HttpValue::String(s) if s=="true"),
        ))
    } else if metatype == Some(TypeId::of::<String>()) {
        Arc::new(HttpValue::String(primitiveString(&input)))
    } else if metatype == Some(TypeId::of::<f64>()) || metatype == Some(TypeId::of::<f32>()) {
        let n = match input {
            HttpValue::Number(n) => n,
            HttpValue::Integer(n) => n as f64,
            HttpValue::Unsigned(n) => n as f64,
            HttpValue::Bool(v) => u8::from(v) as f64,
            _ => numberFromString(&primitiveString(&input)),
        };
        Arc::new(HttpValue::Number(n))
    } else {
        value
    }
}

pub(super) fn primitiveString(value: &HttpValue) -> String {
    match value {
        HttpValue::Null => "null".into(),
        HttpValue::String(s) => s.clone(),
        HttpValue::Bool(b) => b.to_string(),
        HttpValue::Object(_) => "[object Object]".into(),
        HttpValue::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        HttpValue::Array(values) => values
            .iter()
            .map(|item| {
                if matches!(item, HttpValue::Null) {
                    String::new()
                } else {
                    primitiveString(item)
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        _ => super::ParseEnumPipe::numericString(value).expect("numeric HTTP value"),
    }
}
pub(super) use crate::utils::shared::isJsWhitespace;
pub(super) fn numberFromString(text: &str) -> f64 {
    let text = text.trim_matches(isJsWhitespace);
    match text {
        "" => return 0.0,
        "Infinity" | "+Infinity" => return f64::INFINITY,
        "-Infinity" => return f64::NEG_INFINITY,
        _ => {}
    }
    if let Some(rest) = text.strip_prefix('0') {
        let radix = match rest.as_bytes().first() {
            Some(b'x' | b'X') => 16,
            Some(b'o' | b'O') => 8,
            Some(b'b' | b'B') => 2,
            _ => 0,
        };
        if radix != 0 {
            if rest.len() == 1 {
                return f64::NAN;
            }
            return rest[1..]
                .chars()
                .try_fold(0.0, |n, c| {
                    c.to_digit(radix).map(|v| n * radix as f64 + v as f64)
                })
                .unwrap_or(f64::NAN);
        }
    }
    if text
        .bytes()
        .any(|c| !matches!(c, b'0'..=b'9' | b'+' | b'-' | b'.' | b'e' | b'E'))
    {
        return f64::NAN;
    }
    text.parse().unwrap_or(f64::NAN)
}

fn formatValidationErrors(
    errors: &[ValidationError],
    limit: Option<usize>,
    grouped: bool,
) -> HttpValue {
    let mut pending: Vec<_> = errors
        .iter()
        .rev()
        .map(|error| (String::new(), error))
        .collect();
    let mut messages = Vec::new();
    let mut groups = BTreeMap::new();
    let mut remaining = super::validation_errors_constants::resolveMaxErrorMessagesLength(limit);
    while let Some((parent, error)) = pending.pop() {
        if remaining == 0 {
            let omitted = HttpValue::String(
                super::validation_errors_constants::OMITTED_ERRORS_MESSAGE.into(),
            );
            if grouped {
                groups.insert("...".into(), HttpValue::Array(vec![omitted]));
            } else {
                messages.push(omitted);
            }
            break;
        }
        let path = if parent.is_empty() {
            error.property.clone()
        } else {
            format!("{parent}.{}", error.property)
        };
        pending.extend(
            error
                .children
                .iter()
                .rev()
                .map(|child| (path.clone(), child)),
        );
        // Nest budgets whole errors before flattening, including the property
        // path for each constraint, measured in UTF-16 code units.
        let path_length = path.encode_utf16().count() + 1;
        let mut local = Vec::new();
        for message in error.constraints.values() {
            remaining = remaining.saturating_sub(path_length + message.encode_utf16().count());
            if grouped {
                local.push(HttpValue::String(message.clone()));
                continue;
            }
            messages.push(HttpValue::String(if parent.is_empty() {
                message.clone()
            } else {
                format!("{parent}.{message}")
            }));
        }
        if !local.is_empty() {
            groups.insert(path, HttpValue::Array(local));
        }
    }
    if grouped {
        HttpValue::Object(groups)
    } else {
        HttpValue::Array(messages)
    }
}

fn filterProperties(
    input: &mut Value,
    model: &Value,
    forbid: bool,
    parent: &str,
    errors: &mut Vec<ValidationError>,
) {
    match (input, model) {
        (Value::Object(input), Value::Object(model)) => {
            input.retain(|key, value| {
                let path = if parent.is_empty() {
                    key.clone()
                } else {
                    format!("{parent}.{key}")
                };
                if let Some(known) = model.get(key) {
                    filterProperties(value, known, forbid, &path, errors);
                    true
                } else {
                    if forbid {
                        errors.push(ValidationError::new(
                            &path,
                            format!("property {path} should not exist"),
                        ));
                    }
                    false
                }
            });
        }
        (Value::Array(input), Value::Array(model)) => {
            for (index, (value, known)) in input.iter_mut().zip(model).enumerate() {
                filterProperties(value, known, forbid, &format!("{parent}.{index}"), errors);
            }
        }
        _ => {}
    }
}

// class-validator stops after the first failed constraint on each property,
// not after the first property. Normalize before collecting constraints into
// a sorted map so the first reported constraint is still selected.
fn validationErrors(
    errors: validator::ValidationErrors,
    first_per_property: bool,
) -> Vec<ValidationError> {
    use validator::ValidationErrorsKind;
    errors
        .into_errors()
        .into_iter()
        .map(|(property, error)| match error {
            ValidationErrorsKind::Field(errors) => ValidationError {
                property: property.to_string(),
                constraints: errors
                    .into_iter()
                    .take(if first_per_property { 1 } else { usize::MAX })
                    .map(|error| {
                        let code = error.code.into_owned();
                        let message = error
                            .message
                            .map(|message| message.into_owned())
                            .unwrap_or_else(|| format!("{property}: {code}"));
                        (code, message)
                    })
                    .collect(),
                children: Vec::new(),
            },
            ValidationErrorsKind::Struct(errors) => ValidationError {
                property: property.into_owned(),
                children: validationErrors(*errors, first_per_property),
                ..Default::default()
            },
            ValidationErrorsKind::List(errors) => ValidationError {
                property: property.into_owned(),
                children: errors
                    .into_iter()
                    .map(|(index, errors)| ValidationError {
                        property: index.to_string(),
                        children: validationErrors(*errors, first_per_property),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
        })
        .collect()
}
