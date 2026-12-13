pub trait IntoRoutes {
    fn into_routes(self) -> Vec<RouteInfo>;
}
impl<T: IntoRoutes> IntoRoutes for Vec<T> {
    fn into_routes(self) -> Vec<RouteInfo> {
        self.into_iter().flat_map(IntoRoutes::into_routes).collect()
    }
}
impl IntoRoutes for RouteInfo {
    fn into_routes(self) -> Vec<RouteInfo> {
        vec![self]
    }
}
impl IntoRoutes for &str {
    fn into_routes(self) -> Vec<RouteInfo> {
        vec![RouteInfo::new(self, None)]
    }
}
impl IntoRoutes for String {
    fn into_routes(self) -> Vec<RouteInfo> {
        vec![RouteInfo::new(self, None)]
    }
}
impl<T: IntoRoutes, const N: usize> IntoRoutes for [T; N] {
    fn into_routes(self) -> Vec<RouteInfo> {
        self.into_iter().flat_map(IntoRoutes::into_routes).collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteInfo {
    pub path: String,
    pub method: Option<String>,
    /// None = no version restriction; Some([None]) = explicitly version-neutral.
    pub version: Option<Vec<Option<String>>>,
}
impl RouteInfo {
    pub fn new(path: impl Into<String>, method: Option<&str>) -> Self {
        Self {
            path: path.into(),
            method: method.map(str::to_ascii_uppercase),
            version: None,
        }
    }
    pub fn withVersion(mut self, version: Vec<Option<String>>) -> Self {
        self.version = Some(version);
        self
    }
}

/// Mixed route arguments, e.g. exclude(("/health", RouteInfo::new("/jobs", Some("POST")))).
/// Arrays and vectors remain available for arbitrary-length homogeneous lists.
macro_rules! route_tuple {
    ($($ty:ident:$index:tt),+) => {
        impl<$($ty: IntoRoutes),+> IntoRoutes for ($($ty,)+) {
            fn into_routes(self) -> Vec<RouteInfo> {
                let mut routes = Vec::new();
                $(routes.extend(self.$index.into_routes());)+
                routes
            }
        }
    };
}
route_tuple!(A:0, B:1);
route_tuple!(A:0, B:1, C:2);
route_tuple!(A:0, B:1, C:2, D:3);
