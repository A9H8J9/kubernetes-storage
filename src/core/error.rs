use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("Configuration error: {0}")]
    Configuration(String),

    #[error("Storage error: {0}")]
    Storage(String),

    #[error("Storage engine error: {0}")]
    Engine(String),

    #[error("Invalid argument: {0}")]
    InvalidArgument(String),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Already exists: {0}")]
    AlreadyExists(String),

    #[error("Failed precondition: {0}")]
    FailedPrecondition(String),

    #[error("Permission denied: {0}")]
    PermissionDenied(String),

    #[error("Unavailable: {0}")]
    Unavailable(String),

    #[error("Timeout: {0}")]
    Timeout(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

impl AppError {
    /// Converts the error into a gRPC status with an appropriate code.
    pub fn to_grpc(&self) -> tonic::Status {
        match self {
            Self::InvalidArgument(message) => tonic::Status::invalid_argument(message),
            Self::NotFound(message) => tonic::Status::not_found(message),
            Self::AlreadyExists(message) => tonic::Status::already_exists(message),
            Self::FailedPrecondition(message) => tonic::Status::failed_precondition(message),
            Self::PermissionDenied(message) => tonic::Status::permission_denied(message),
            Self::Unavailable(message) => tonic::Status::unavailable(message),
            Self::Timeout(message) => tonic::Status::deadline_exceeded(message),
            Self::Configuration(message)
            | Self::Storage(message)
            | Self::Engine(message)
            | Self::Internal(message) => tonic::Status::internal(message),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_message_is_correct() {
        let error = AppError::Storage("Disk unavailable".to_string());

        assert_eq!(error.to_string(), "Storage error: Disk unavailable");
    }

    #[test]
    fn errors_map_to_grpc_codes() {
        use tonic::Code;
        assert_eq!(
            AppError::InvalidArgument("x".into()).to_grpc().code(),
            Code::InvalidArgument
        );
        assert_eq!(
            AppError::NotFound("x".into()).to_grpc().code(),
            Code::NotFound
        );
        assert_eq!(
            AppError::PermissionDenied("x".into()).to_grpc().code(),
            Code::PermissionDenied
        );
        assert_eq!(
            AppError::Unavailable("x".into()).to_grpc().code(),
            Code::Unavailable
        );
    }
}
