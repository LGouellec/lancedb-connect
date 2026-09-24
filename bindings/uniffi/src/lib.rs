mod builder;
mod connection;
mod convert;
mod embedding;
mod embedding_providers;
mod error;
mod index;
mod table;
mod types;
mod validation;

pub use builder::{connect, connect_with_options};
pub use connection::Connection;
pub use embedding::{EmbeddingColumn, EmbeddingFunction, EmbeddingRegistry};
pub use embedding_providers::{
    BedrockEmbeddingConfig, BedrockEmbeddingModel, CohereEmbeddingConfig, GeminiEmbeddingConfig,
    IbmWatsonxEmbeddingConfig, OpenAiEmbeddingConfig, OpenAiEmbeddingModel,
    SentenceTransformersConfig,
};
pub use error::Error;
pub use index::Index;
pub use table::Table;
pub use types::{
    AddMode, AddOptions, AddResult, ClientConfig, ColumnUpdate, ConnectOptions,
    CreateIndexOptions, DataType, DeleteResult, DistanceType, IndexInfo, OAuthConfig, OAuthFlow,
    OpenTableOptions, QueryOptions, RetryConfig, SchemaField, TimeoutConfig, TlsConfig,
    UpdateOptions, UpdateResult, VectorQueryOptions,
};

uniffi::setup_scaffolding!("lancedb");
