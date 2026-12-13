use crate::RequestMethod;

pub struct RequestMappingMetadata {
    pub path: Vec<String>,
    pub method: String,
}

pub trait MappingPath {
    fn mappingPath(self) -> Vec<String>;
}
impl MappingPath for () {
    fn mappingPath(self) -> Vec<String> {
        Vec::new()
    }
}
impl<const N: usize> MappingPath for [&str; N] {
    fn mappingPath(self) -> Vec<String> {
        self.into_iter().map(str::to_owned).collect()
    }
}
impl MappingPath for Vec<String> {
    fn mappingPath(self) -> Vec<String> {
        self
    }
}
impl MappingPath for &str {
    fn mappingPath(self) -> Vec<String> {
        if self.is_empty() {
            Vec::new()
        } else {
            vec![self.into()]
        }
    }
}
impl MappingPath for String {
    fn mappingPath(self) -> Vec<String> {
        if self.is_empty() {
            Vec::new()
        } else {
            vec![self]
        }
    }
}
pub fn RequestMapping(path: impl MappingPath, method: Option<&str>) -> RequestMappingMetadata {
    let mut path = path.mappingPath();
    if path.is_empty() {
        path = vec!["/".into()];
    }
    RequestMappingMetadata {
        path,
        method: method.filter(|m| !m.is_empty()).unwrap_or("GET").to_owned(),
    }
}

pub fn createMappingDecorator<P: MappingPath>(
    method: RequestMethod,
) -> impl Fn(P) -> RequestMappingMetadata {
    move |path| RequestMapping(path, Some(method.as_str()))
}

macro_rules! routes {
    ($($name:ident => $method:ident),* $(,)?) => {$(
        pub fn $name(path: impl MappingPath) -> RequestMappingMetadata {
            createMappingDecorator(RequestMethod::$method)(path)
        }
    )*};
}
routes! {
    Get => GET, Post => POST, Put => PUT, Delete => DELETE, Patch => PATCH,
    All => ALL, Options => OPTIONS, Head => HEAD, Search => SEARCH, QueryMethod => QUERY,
    Propfind => PROPFIND, Proppatch => PROPPATCH, Mkcol => MKCOL, Copy => COPY,
    Move => MOVE, Lock => LOCK, Unlock => UNLOCK,
}
