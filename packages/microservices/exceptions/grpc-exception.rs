use crate::GrpcStatus;
#[derive(Debug, Clone)]
pub struct GrpcException {
    pub message: String,
    code: GrpcStatus,
}
impl GrpcException {
    pub fn new(message: impl Into<String>, code: GrpcStatus) -> Self {
        Self {
            message: message.into(),
            code,
        }
    }
    pub fn getCode(&self) -> GrpcStatus {
        self.code
    }
    pub fn getError(&self) -> serde_json::Value {
        serde_json::json!({"code":self.code as i32,"message":self.message})
    }
}
impl std::fmt::Display for GrpcException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for GrpcException {}
#[cfg(feature = "grpc")]
impl From<GrpcException> for tonic::Status {
    fn from(e: GrpcException) -> Self {
        Self::new(tonic::Code::from_i32(e.code as i32), e.message)
    }
}
macro_rules! grpc_error {
    ($name:ident,$code:ident,$text:literal) => {
        #[derive(Debug, Clone)]
        pub struct $name(GrpcException);
        impl $name {
            pub fn new(message: impl Into<String>) -> Self {
                Self(GrpcException::new(message, GrpcStatus::$code))
            }
        }
        impl Default for $name {
            fn default() -> Self {
                Self::new($text)
            }
        }
        impl std::ops::Deref for $name {
            type Target = GrpcException;
            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }
        impl From<$name> for GrpcException {
            fn from(e: $name) -> Self {
                e.0
            }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }
        impl std::error::Error for $name {}
        #[cfg(feature = "grpc")]
        impl From<$name> for tonic::Status {
            fn from(e: $name) -> Self {
                e.0.into()
            }
        }
    };
}
grpc_error!(GrpcCancelledException, CANCELLED, "Cancelled");
grpc_error!(GrpcUnknownException, UNKNOWN, "Unknown");
grpc_error!(
    GrpcInvalidArgumentException,
    INVALID_ARGUMENT,
    "Invalid argument"
);
grpc_error!(
    GrpcDeadlineExceededException,
    DEADLINE_EXCEEDED,
    "Deadline exceeded"
);
grpc_error!(GrpcNotFoundException, NOT_FOUND, "Not found");
grpc_error!(GrpcAlreadyExistsException, ALREADY_EXISTS, "Already exists");
grpc_error!(
    GrpcPermissionDeniedException,
    PERMISSION_DENIED,
    "Permission denied"
);
grpc_error!(
    GrpcResourceExhaustedException,
    RESOURCE_EXHAUSTED,
    "Resource exhausted"
);
grpc_error!(
    GrpcFailedPreconditionException,
    FAILED_PRECONDITION,
    "Failed precondition"
);
grpc_error!(GrpcAbortedException, ABORTED, "Aborted");
grpc_error!(GrpcOutOfRangeException, OUT_OF_RANGE, "Out of range");
grpc_error!(GrpcUnimplementedException, UNIMPLEMENTED, "Unimplemented");
grpc_error!(GrpcInternalException, INTERNAL, "Internal");
grpc_error!(GrpcUnavailableException, UNAVAILABLE, "Unavailable");
grpc_error!(GrpcDataLossException, DATA_LOSS, "Data loss");
grpc_error!(
    GrpcUnauthenticatedException,
    UNAUTHENTICATED,
    "Unauthenticated"
);
