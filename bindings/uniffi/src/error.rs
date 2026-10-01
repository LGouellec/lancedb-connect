use thiserror::Error;

/// Binding-only failures that never reach `lancedb` itself, such as an
/// empty table name or a malformed JSON row.
#[derive(Debug, Error)]
pub(crate) enum LanceDbBindingError {
    #[error("table name cannot be empty")]
    EmptyTableName,

    #[error("at least one column must be provided")]
    EmptyColumnList,

    #[error("query vector cannot be empty")]
    EmptyVector,

    #[error("full-text search query cannot be empty")]
    EmptyFtsQuery,

    #[error("at least one row must be provided")]
    EmptyRows,

    #[error("row {index} is not valid JSON: {message}")]
    InvalidRowJson { index: usize, message: String },

    #[error("column type {type_name} is not supported by these bindings yet")]
    UnsupportedColumnType { type_name: String },
}

/// Error type returned by the UniFFI bindings.
///
/// This mirrors the shape of `lancedb::Error` but flattens it into a small,
/// stable set of categories that are cheap to represent across the FFI
/// boundary; the original message is preserved on every variant.
#[derive(Debug, Error, uniffi::Error)]
pub enum Error {
    /// No table exists with the requested name.
    #[error("{message}")]
    TableNotFound { message: String },

    /// A table with the requested name already exists.
    #[error("{message}")]
    TableAlreadyExists { message: String },

    /// No database/connection could be found at the requested location.
    #[error("{message}")]
    DatabaseNotFound { message: String },

    /// No index exists with the requested name.
    #[error("{message}")]
    IndexNotFound { message: String },

    /// Invalid input or invalid API usage, including malformed JSON rows,
    /// empty required fields, and predicates or expressions LanceDB rejected.
    #[error("{message}")]
    Invalid { message: String },

    /// The requested schema is invalid or incompatible with existing data.
    #[error("{message}")]
    Schema { message: String },

    /// The operation is not supported, either by LanceDB itself or by the
    /// current coverage of these bindings.
    #[error("{message}")]
    NotSupported { message: String },

    /// Internal failure inside LanceDB or the binding layer.
    #[error("{message}")]
    Internal { message: String },
}

impl From<LanceDbBindingError> for Error {
    fn from(error: LanceDbBindingError) -> Self {
        Self::Invalid {
            message: error.to_string(),
        }
    }
}

impl From<lancedb::Error> for Error {
    fn from(error: lancedb::Error) -> Self {
        let message = error.to_string();
        match error {
            lancedb::Error::TableNotFound { .. } => Self::TableNotFound { message },
            lancedb::Error::TableAlreadyExists { .. } => Self::TableAlreadyExists { message },
            lancedb::Error::DatabaseNotFound { .. } | lancedb::Error::DatabaseAlreadyExists { .. } => {
                Self::DatabaseNotFound { message }
            }
            lancedb::Error::IndexNotFound { .. } => Self::IndexNotFound { message },
            lancedb::Error::InvalidTableName { .. }
            | lancedb::Error::InvalidInput { .. }
            | lancedb::Error::InvalidExpression { .. }
            | lancedb::Error::ColumnNotFound { .. }
            | lancedb::Error::ColumnAlreadyExists { .. }
            | lancedb::Error::EmbeddingFunctionNotFound { .. } => Self::Invalid { message },
            lancedb::Error::Schema { .. } | lancedb::Error::Arrow { .. } => {
                Self::Schema { message }
            }
            lancedb::Error::NotSupported { .. } => Self::NotSupported { message },
            _ => Self::Internal { message },
        }
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Invalid {
            message: error.to_string(),
        }
    }
}

impl From<arrow_schema::ArrowError> for Error {
    fn from(error: arrow_schema::ArrowError) -> Self {
        Self::Schema {
            message: error.to_string(),
        }
    }
}
