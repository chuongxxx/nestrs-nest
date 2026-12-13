use crate::contracts::parameter_metadata::{ParamMetadata, ParamsMetadata};
use crate::contracts::pipe::PipeTransform;
use crate::internal::{ParameterDecoratorOptions, RouteParamtypes, getParamArgsMetadata};
use std::any::TypeId;

#[derive(Clone)]
pub struct ParamProperties {
    pub index: usize,
    pub kind: RouteParamtypes,
    pub data: Option<String>,
    pub metatype: Option<TypeId>,
    pub schema: Option<crate::Instance>,
    pub pipes: Vec<PipeTransform>,
}

pub fn createRouteParamDecorator(
    kind: RouteParamtypes,
    index: usize,
    data: Option<String>,
) -> ParamProperties {
    ParamProperties {
        index,
        kind,
        data,
        metatype: None,
        schema: None,
        pipes: Vec::new(),
    }
}

pub fn createPipesRouteParamDecorator(
    kind: RouteParamtypes,
    index: usize,
    data: Option<String>,
    pipes: Vec<PipeTransform>,
) -> ParamProperties {
    ParamProperties {
        pipes,
        ..createRouteParamDecorator(kind, index, data)
    }
}

macro_rules! parameters {
    ($($name:ident => $kind:ident),* $(,)?) => {$(
        pub fn $name(index: usize, data: Option<String>, pipes: Vec<PipeTransform>) -> ParamProperties {
            createPipesRouteParamDecorator(RouteParamtypes::$kind, index, data, pipes)
        }
    )*};
}
parameters! {
    Request => Request, Response => Response, Next => Next, Ip => Ip, Session => Session,
    UploadedFile => File, UploadedFiles => Files, Query => Query, Body => Body,
    RawBody => RawBody, Param => Param, HostParam => Host, Cookies => Cookies,
    SignedCookies => SignedCookies, Headers => Headers,
}
pub use self::Request as Req;
pub use self::Response as Res;

pub fn assignMetadata(
    inherited: &ParamsMetadata,
    own: &ParamsMetadata,
    kind: RouteParamtypes,
    index: usize,
    options: ParameterDecoratorOptions,
) -> ParamsMetadata {
    let mut args = getParamArgsMetadata(inherited, own, index);
    args.insert(
        index,
        createRouteParamDecorator(kind, index, None)
            .withOptions(options)
            .into(),
    );
    args
}

impl ParamProperties {
    pub fn withOptions(mut self, options: ParameterDecoratorOptions) -> Self {
        if let Some(data) = options.data {
            self.data = Some(data);
        }
        if let Some(schema) = options.schema {
            self.schema = Some(schema);
        }
        self.pipes.extend(options.pipes.into_iter().flatten());
        self
    }
}
impl From<ParamProperties> for ParamMetadata {
    fn from(parameter: ParamProperties) -> Self {
        Self {
            index: parameter.index,
            kind: parameter.kind,
            data: parameter.data,
            metatype: parameter.metatype,
            schema: parameter.schema,
            pipes: parameter.pipes,
            factory: None,
        }
    }
}
