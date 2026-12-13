use super::{MulterLimits, MulterModuleOptions, MulterOptions};
pub fn mergeMulterOptions(
    global: &MulterModuleOptions,
    local: &MulterModuleOptions,
) -> MulterModuleOptions {
    let a = &global.limits;
    let b = &local.limits;
    MulterModuleOptions {
        limits: MulterLimits {
            files: b.files.or(a.files),
            fileSize: b.fileSize.or(a.fileSize),
            parts: b.parts.or(a.parts),
            fieldSize: b.fieldSize.or(a.fieldSize),
        },
        fileFilter: local
            .fileFilter
            .clone()
            .or_else(|| global.fileFilter.clone()),
        // A different storage engine must not inherit another engine's remover.
        removeFile: local.removeFile.clone().or_else(|| {
            if local.storage.is_none() {
                global.removeFile.clone()
            } else {
                None
            }
        }),
        storage: local.storage.clone().or_else(|| global.storage.clone()),
    }
}
pub fn applyDefaultLimits(limits: &MulterLimits) -> MulterOptions {
    let base = MulterOptions::default();
    MulterOptions {
        maxParts: limits
            .parts
            .unwrap_or(super::constants::DEFAULT_PARTS_LIMIT),
        maxFiles: limits.files.unwrap_or(base.maxFiles),
        maxFileBytes: limits.fileSize.unwrap_or(base.maxFileBytes),
        maxFieldBytes: limits.fieldSize.unwrap_or(base.maxFieldBytes),
    }
}

use super::constants::{DEFAULT_FIELD_NAME_LIMITS, multerExceptions};
use nest_core::{HttpError, adapters::HttpValue};
use std::collections::BTreeMap;

// Keep index keys sparse until the entire form has arrived. No Vec allocation
// proportional to the highest index, including inside nested objects.
#[derive(Default)]
struct Fields {
    values: Vec<HttpValue>,
    children: BTreeMap<String, Fields>,
}
impl Fields {
    fn insert(&mut self, path: &[&str], value: HttpValue) {
        if let Some((key, tail)) = path.split_first() {
            self.children
                .entry((*key).into())
                .or_default()
                .insert(tail, value)
        } else if let HttpValue::Array(values) = value {
            self.values.extend(values)
        } else {
            self.values.push(value)
        }
    }
    fn finish(mut self) -> HttpValue {
        if self.children.is_empty() {
            return if self.values.len() == 1 {
                self.values.pop().unwrap()
            } else {
                HttpValue::Array(self.values)
            };
        }
        if self.values.is_empty()
            && self
                .children
                .keys()
                .all(|k| k.is_empty() || k.parse::<usize>().is_ok())
        {
            let append = self.children.remove("");
            let mut indexed: Vec<_> = self.children.into_iter().collect();
            indexed.sort_by_key(|(k, _)| k.parse::<usize>().unwrap());
            let mut out: Vec<_> = indexed.into_iter().map(|(_, v)| v.finish()).collect();
            if let Some(extra) = append {
                if extra.children.is_empty() {
                    out.extend(extra.values)
                } else {
                    out.push(extra.finish())
                }
            }
            return HttpValue::Array(out);
        }
        let mut obj: BTreeMap<_, _> = self
            .children
            .into_iter()
            .map(|(k, v)| (k, v.finish()))
            .collect();
        if !self.values.is_empty() {
            obj.insert(
                String::new(),
                if self.values.len() == 1 {
                    self.values.pop().unwrap()
                } else {
                    HttpValue::Array(self.values)
                },
            );
        }
        HttpValue::Object(obj)
    }
}
pub fn closeArrayGaps(body: HttpValue) -> Result<HttpValue, HttpError> {
    let HttpValue::Object(fields) = body else {
        return Ok(body);
    };
    let mut roots = BTreeMap::<String, Fields>::new();
    for (name, value) in fields {
        let (base, mut rest) = name.split_at(name.find('[').unwrap_or(name.len()));
        let mut path = Vec::new();
        while !rest.is_empty() {
            let Some((key, next)) = rest.strip_prefix('[').and_then(|s| s.split_once(']')) else {
                path.clear();
                break;
            };
            if path.len() >= DEFAULT_FIELD_NAME_LIMITS.0 {
                return Err(HttpError::new(400, multerExceptions::LIMIT_FIELD_NESTING));
            }
            if !key.is_empty()
                && key.bytes().all(|v| v.is_ascii_digit())
                && key.parse::<usize>().unwrap_or(usize::MAX) > DEFAULT_FIELD_NAME_LIMITS.1
            {
                return Err(HttpError::new(
                    400,
                    multerExceptions::LIMIT_FIELD_ARRAY_INDEX,
                ));
            }
            path.push(key);
            rest = next;
        }
        if base == "__proto__"
            || path.contains(&"__proto__")
            || base == "constructor" && path.first() == Some(&"prototype")
            || path.windows(2).any(|s| s == ["constructor", "prototype"])
        {
            return Err(HttpError::new(400, multerExceptions::INVALID_FIELD_NAME));
        }
        let key = if path.is_empty() { name.as_str() } else { base };
        roots
            .entry(key.to_string())
            .or_default()
            .insert(&path, value);
    }
    Ok(HttpValue::Object(
        roots.into_iter().map(|(k, v)| (k, v.finish())).collect(),
    ))
}
pub fn isMulterExceptionCode(code: &str) -> bool {
    multerExceptions::message(code).is_some()
}

pub fn removeFilesOnPipeRejection(
    req: &nest_core::adapters::HttpRequest,
    uploads: nest_core::adapters::StoredUploads,
    remove: super::RemoveFile,
) {
    let rejected = req.rejected.clone();
    // Keep the leases alive for exception filters, without retaining the request.
    req.cancellation().onClose(move || {
        if nest_core::router::rejected_by_pipes::isRejectedByPipes(Some(&rejected)) {
            for file in &uploads.0 {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| remove(file)));
            }
        }
    });
}
