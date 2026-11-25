mod builder;
mod connection;
mod convert;
mod embedding;
mod embedding_providers;
mod error;
mod index;
mod rte;
mod reranker;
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
pub use rte::{
    merge_insert_upsert_options, RteTableShardStats, RteSsTableStats, RteMemtableStats,
    RteSharding, RteStats, RteWriteSpec, MergeInsertOptions, MergeResult,
};
pub use reranker::{CohereRerankerConfig, CustomReranker, RerankCandidate, Reranker};
pub use table::Table;
pub use types::{
    AddMode, AddOptions, AddResult, ClientConfig, ColumnUpdate, ConnectOptions,
    CreateIndexOptions, DataType, DeleteResult, DistanceType, FullTextSearchOptions,
    HybridQueryOptions, IndexInfo, NormalizeMethod, OAuthConfig, OAuthFlow, OpenTableOptions,
    QueryOptions, RetryConfig, SchemaField, TimeoutConfig, TlsConfig, UpdateOptions,
    UpdateResult, VectorQueryOptions,
};

uniffi::setup_scaffolding!("lancedb");
