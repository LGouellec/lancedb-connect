/// Supported column data types for a [`SchemaField`].
///
/// This is a curated subset of Arrow types covering the common cases
/// (scalars plus fixed-size float32 vectors); more variants can be added as
/// binding coverage grows. Any other Arrow type found in an existing table's
/// schema is reported as [`DataType::Other`] so that reading a schema never
/// fails because of a column these bindings cannot model.
#[derive(Clone, Debug, PartialEq, uniffi::Enum)]
pub enum DataType {
    Boolean,
    Int32,
    Int64,
    Float32,
    Float64,
    Utf8,
    /// A fixed-size list of `Float32`, LanceDB's vector column representation.
    Vector { dimension: u32 },
    /// Any Arrow type not covered above (e.g. a struct, a variable-size list,
    /// a timestamp), described by its Arrow debug representation. It is only
    /// ever returned by [`crate::Table::schema`]; it cannot be used to create
    /// a table or add a column.
    Other { arrow_type: String },
}

/// One column of a table [`schema`][crate::Table::schema].
#[derive(Clone, Debug, PartialEq, uniffi::Record)]
pub struct SchemaField {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

/// Distance metric used by a vector index or vector search.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, uniffi::Enum)]
pub enum DistanceType {
    /// Euclidean distance.
    #[default]
    L2,
    Cosine,
    Dot,
    Hamming,
}

impl From<DistanceType> for lancedb::DistanceType {
    fn from(distance_type: DistanceType) -> Self {
        match distance_type {
            DistanceType::L2 => Self::L2,
            DistanceType::Cosine => Self::Cosine,
            DistanceType::Dot => Self::Dot,
            DistanceType::Hamming => Self::Hamming,
        }
    }
}

/// Whether [`crate::Table::add_with_options`] appends to or replaces a
/// table's contents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, uniffi::Enum)]
pub enum AddMode {
    #[default]
    Append,
    Overwrite,
}

impl From<AddMode> for lancedb::table::AddDataMode {
    fn from(mode: AddMode) -> Self {
        match mode {
            AddMode::Append => Self::Append,
            AddMode::Overwrite => Self::Overwrite,
        }
    }
}

/// Options for [`crate::Table::add_with_options`].
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct AddOptions {
    pub mode: AddMode,
}

/// Metadata returned by [`crate::Table::add`] and
/// [`crate::Table::add_with_options`].
#[derive(Clone, Debug, PartialEq, Eq, Default, uniffi::Record)]
pub struct AddResult {
    /// The commit version associated with the write, or `0` if unknown.
    pub version: u64,
}

impl From<lancedb::table::AddResult> for AddResult {
    fn from(result: lancedb::table::AddResult) -> Self {
        Self {
            version: result.version,
        }
    }
}

/// Metadata returned by [`crate::Table::delete`].
#[derive(Clone, Debug, PartialEq, Eq, Default, uniffi::Record)]
pub struct DeleteResult {
    pub num_deleted_rows: u64,
    /// The commit version associated with the delete, or `0` if unknown.
    pub version: u64,
}

impl From<lancedb::table::DeleteResult> for DeleteResult {
    fn from(result: lancedb::table::DeleteResult) -> Self {
        Self {
            num_deleted_rows: result.num_deleted_rows,
            version: result.version,
        }
    }
}

/// One `SET column = expression` clause for [`crate::Table::update`] and
/// [`crate::Table::update_with_options`].
///
/// `expression` is a SQL expression evaluated against the existing row, for
/// example `"price"` (copy another column) or `"price * 1.1"`.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ColumnUpdate {
    pub column: String,
    pub expression: String,
}

/// Options for [`crate::Table::update_with_options`].
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct UpdateOptions {
    /// Restricts the update to rows matching this SQL filter. When absent,
    /// every row is updated.
    pub filter: Option<String>,
}

/// Metadata returned by [`crate::Table::update`] and
/// [`crate::Table::update_with_options`].
#[derive(Clone, Debug, PartialEq, Eq, Default, uniffi::Record)]
pub struct UpdateResult {
    pub rows_updated: u64,
    /// The commit version associated with the update, or `0` if unknown.
    pub version: u64,
}

impl From<lancedb::table::UpdateResult> for UpdateResult {
    fn from(result: lancedb::table::UpdateResult) -> Self {
        Self {
            rows_updated: result.rows_updated,
            version: result.version,
        }
    }
}

/// Options for [`crate::Table::create_index_with_options`].
#[derive(Clone, Debug, uniffi::Record)]
pub struct CreateIndexOptions {
    /// A custom name for the index. When absent, LanceDB derives one from
    /// the indexed columns.
    pub name: Option<String>,
    /// Replace an existing index with the same name, if one exists.
    pub replace: bool,
    /// Train the index on existing data. Set to `false` to create an empty
    /// index for a scalar column that will be trained incrementally.
    pub train: bool,
}

impl Default for CreateIndexOptions {
    fn default() -> Self {
        Self {
            name: None,
            replace: false,
            train: true,
        }
    }
}

/// Summary of one index, as returned by [`crate::Table::list_indices`].
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct IndexInfo {
    pub name: String,
    pub columns: Vec<String>,
    /// The index kind, formatted as LanceDB reports it (e.g. `"IVF_PQ"`).
    pub index_type: String,
}

/// Options for [`crate::Connection::open_table_with_options`].
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct OpenTableOptions {
    /// Number of index pages to cache in memory. Larger values trade memory
    /// for lower-latency vector search.
    pub index_cache_size: Option<u32>,
}

/// Options for [`crate::connect_with_options`].
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct ConnectOptions {
    /// API key for LanceDB Cloud/Enterprise connections.
    pub api_key: Option<String>,
    /// Region for LanceDB Cloud/Enterprise connections.
    pub region: Option<String>,
    /// Overrides the LanceDB Cloud/Enterprise REST host. Ignored for other URIs.
    pub host_override: Option<String>,
    /// Overrides the LanceDB Cloud/Enterprise SQL service host. Ignored for other URIs.
    pub sql_host_override: Option<String>,
    /// Storage backend options (e.g. S3/GCS/Azure credentials), passed
    /// through to the underlying object store.
    pub storage_options: std::collections::HashMap<String, String>,
    /// Additional properties passed through to the equivalent namespace client.
    pub namespace_client_properties: std::collections::HashMap<String, String>,
    /// Enables manifest-backed directory namespace mode for local native connections.
    pub manifest_enabled: bool,
    /// How often to check for updates from other processes, in milliseconds. When
    /// absent, read consistency is not checked (the default, and fastest for reads).
    /// `0` checks on every read (strongest consistency); a positive value is an
    /// eventual-consistency compromise between the two.
    pub read_consistency_interval_millis: Option<u64>,
    /// HTTP client configuration for LanceDB Cloud/Enterprise connections.
    pub client_config: Option<ClientConfig>,
    /// OAuth configuration for LanceDB Cloud/Enterprise connections. Cannot be combined
    /// with `api_key`.
    pub oauth_config: Option<OAuthConfig>,
    /// A custom [`crate::EmbeddingRegistry`] to use for this connection, e.g. one already
    /// populated with functions registered via [`crate::EmbeddingRegistry::register`]. When
    /// absent, the connection gets a fresh, empty registry -- reachable afterwards via
    /// [`crate::Connection::embedding_registry`].
    pub embedding_registry: Option<std::sync::Arc<crate::EmbeddingRegistry>>,
}

/// TLS/mTLS settings for a LanceDB Cloud/Enterprise connection's HTTP client.
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct TlsConfig {
    /// Path to the client certificate file (PEM format).
    pub cert_file: Option<String>,
    /// Path to the client private key file (PEM format).
    pub key_file: Option<String>,
    /// Path to the CA certificate file for server verification (PEM format).
    pub ssl_ca_cert: Option<String>,
    /// Whether to verify the hostname in the server's certificate.
    pub assert_hostname: bool,
}

impl From<TlsConfig> for lancedb::remote::TlsConfig {
    fn from(config: TlsConfig) -> Self {
        Self {
            cert_file: config.cert_file,
            key_file: config.key_file,
            ssl_ca_cert: config.ssl_ca_cert,
            assert_hostname: config.assert_hostname,
        }
    }
}

/// Timeout settings for a LanceDB Cloud/Enterprise connection's HTTP client. Durations
/// are milliseconds; absent means "use LanceDB's default".
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct TimeoutConfig {
    /// Overall timeout for an entire request (connect + send + read).
    pub timeout_millis: Option<u64>,
    /// Timeout for establishing a connection to the server.
    pub connect_timeout_millis: Option<u64>,
    /// Timeout for reading a response from the server.
    pub read_timeout_millis: Option<u64>,
    /// Timeout for keeping idle connections alive.
    pub pool_idle_timeout_millis: Option<u64>,
}

impl From<TimeoutConfig> for lancedb::remote::TimeoutConfig {
    fn from(config: TimeoutConfig) -> Self {
        Self {
            timeout: config.timeout_millis.map(std::time::Duration::from_millis),
            connect_timeout: config
                .connect_timeout_millis
                .map(std::time::Duration::from_millis),
            read_timeout: config
                .read_timeout_millis
                .map(std::time::Duration::from_millis),
            pool_idle_timeout: config
                .pool_idle_timeout_millis
                .map(std::time::Duration::from_millis),
        }
    }
}

/// Retry settings for a LanceDB Cloud/Enterprise connection's HTTP client.
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct RetryConfig {
    /// Number of times to retry a failed request.
    pub retries: Option<u8>,
    /// Number of times to retry a request that failed to connect.
    pub connect_retries: Option<u8>,
    /// Number of times to retry a request that failed to read.
    pub read_retries: Option<u8>,
    /// Exponential backoff factor applied between retries.
    pub backoff_factor: Option<f32>,
    /// Random jitter factor (seconds) added to the backoff between retries.
    pub backoff_jitter: Option<f32>,
    /// HTTP status codes that trigger a retry.
    pub statuses: Option<Vec<u16>>,
}

impl From<RetryConfig> for lancedb::remote::RetryConfig {
    fn from(config: RetryConfig) -> Self {
        Self {
            retries: config.retries,
            connect_retries: config.connect_retries,
            read_retries: config.read_retries,
            backoff_factor: config.backoff_factor,
            backoff_jitter: config.backoff_jitter,
            statuses: config.statuses,
        }
    }
}

/// HTTP client configuration for a LanceDB Cloud/Enterprise connection. See
/// [`crate::connect_with_options`].
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct ClientConfig {
    pub timeout_config: TimeoutConfig,
    pub retry_config: RetryConfig,
    /// User agent to send with requests. When absent, LanceDB's own default is used.
    pub user_agent: Option<String>,
    /// Extra headers to send with every request.
    pub extra_headers: std::collections::HashMap<String, String>,
    /// Delimiter used when constructing object identifiers, if not the default.
    pub id_delimiter: Option<String>,
    /// mTLS configuration.
    pub tls_config: Option<TlsConfig>,
    /// User identifier sent as the `x-lancedb-user-id` header, for tracking purposes.
    pub user_id: Option<String>,
    /// Maximum bytes to send in a single insert HTTP request before splitting into
    /// multiple parts. `Some(0)` disables splitting.
    pub max_bytes_per_request: Option<u64>,
    /// Maximum wall-clock time (milliseconds) to spend uploading a single insert HTTP
    /// request part.
    pub max_request_duration_millis: Option<u64>,
}

impl From<ClientConfig> for lancedb::remote::ClientConfig {
    fn from(config: ClientConfig) -> Self {
        let defaults = Self::default();
        Self {
            timeout_config: config.timeout_config.into(),
            retry_config: config.retry_config.into(),
            user_agent: config.user_agent.unwrap_or(defaults.user_agent),
            extra_headers: config.extra_headers,
            id_delimiter: config.id_delimiter,
            tls_config: config.tls_config.map(Into::into),
            header_provider: None,
            user_id: config.user_id,
            max_bytes_per_request: config.max_bytes_per_request,
            max_request_duration: config
                .max_request_duration_millis
                .map(std::time::Duration::from_millis),
            blob_request_concurrency: None,
        }
    }
}

/// OAuth authentication flow for [`OAuthConfig`].
#[derive(Clone, Debug, uniffi::Enum)]
pub enum OAuthFlow {
    /// Client Credentials grant (service-to-service / M2M). Requires `client_secret`
    /// on [`OAuthConfig`].
    ClientCredentials,
    /// Azure Managed Identity via IMDS (Azure VMs, AKS, App Service, Azure Functions).
    AzureManagedIdentity {
        /// Client ID for a user-assigned managed identity. Omit for system-assigned.
        client_id: Option<String>,
    },
}

impl From<OAuthFlow> for lancedb::remote::OAuthFlow {
    fn from(flow: OAuthFlow) -> Self {
        match flow {
            OAuthFlow::ClientCredentials => Self::ClientCredentials,
            OAuthFlow::AzureManagedIdentity { client_id } => {
                Self::AzureManagedIdentity { client_id }
            }
        }
    }
}

/// OAuth configuration for a LanceDB Cloud/Enterprise connection. Token acquisition and
/// refresh are handled entirely by the underlying Rust client. Cannot be combined with
/// [`ConnectOptions::api_key`].
#[derive(Clone, Debug, uniffi::Record)]
pub struct OAuthConfig {
    /// OIDC issuer URL or OAuth authority URL (e.g. for Azure:
    /// `https://login.microsoftonline.com/{tenant_id}/v2.0`).
    pub issuer_url: String,
    /// Application / client ID.
    pub client_id: String,
    /// Client secret. Required for `ClientCredentials`, optional for other flows.
    pub client_secret: Option<String>,
    /// OAuth scopes to request. For Azure managed identity, exactly one scope or
    /// resource is required, e.g. `["api://{app_id}/.default"]`.
    pub scopes: Vec<String>,
    /// Authentication flow to use.
    pub flow: OAuthFlow,
    /// Seconds before token expiry to trigger a proactive refresh. Defaults to 300
    /// when absent; keep this well below the token TTL.
    pub refresh_buffer_secs: Option<u64>,
}

impl From<OAuthConfig> for lancedb::remote::OAuthConfig {
    fn from(config: OAuthConfig) -> Self {
        Self {
            issuer_url: config.issuer_url,
            client_id: config.client_id,
            client_secret: config.client_secret,
            scopes: config.scopes,
            flow: config.flow.into(),
            refresh_buffer_secs: config.refresh_buffer_secs,
            // New in lancedb 0.41; not exposed by these bindings yet.
            resource: None,
            audience: None,
            client_auth_method: None,
            token_cache: None,
        }
    }
}

/// Options for [`crate::Table::query_with_options`].
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct QueryOptions {
    /// SQL filter restricting which rows are returned.
    pub filter: Option<String>,
    /// Columns to project. When absent, every column is returned.
    pub select_columns: Option<Vec<String>>,
    /// Maximum number of rows to return.
    pub limit: Option<u32>,
    /// MemWAL read routing. Unset reads through the LSM tiers when the table has an LSM write
    /// spec (so un-compacted upserts are visible); `true` requires a spec; `false` reads the
    /// base table only.
    pub use_rte: Option<bool>,
}

/// Options for [`crate::Table::vector_search_with_options`].
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct VectorQueryOptions {
    /// SQL filter restricting which rows are considered.
    pub filter: Option<String>,
    /// Columns to project. When absent, every column is returned.
    pub select_columns: Option<Vec<String>>,
    /// Maximum number of rows to return. Defaults to LanceDB's own default
    /// (10) when absent.
    pub limit: Option<u32>,
    /// The vector column to search. Required when a table has more than one
    /// vector column; otherwise LanceDB infers it.
    pub column: Option<String>,
    /// Number of IVF partitions to probe. Higher values trade latency for
    /// recall.
    pub nprobes: Option<u32>,
    /// Over-fetch this many times `limit` candidates before final ranking.
    pub refine_factor: Option<u32>,
    /// Distance metric to use. Defaults to the metric the index was built
    /// with, or L2 for an unindexed search.
    pub distance_type: Option<DistanceType>,
    /// MemWAL read routing. Unset reads through the LSM tiers when the table has an LSM write
    /// spec (so un-compacted upserts are visible); `true` requires a spec; `false` reads the
    /// base table only.
    pub use_rte: Option<bool>,
}

/// Options for [`crate::Table::full_text_search_with_options`].
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct FullTextSearchOptions {
    /// Columns to search. When absent, every column with an FTS index is searched.
    pub columns: Option<Vec<String>>,
    /// SQL filter restricting which rows are considered.
    pub filter: Option<String>,
    /// Columns to project. When absent, every column is returned.
    pub select_columns: Option<Vec<String>>,
    /// Maximum number of rows to return. Defaults to LanceDB's own default (10) when absent.
    pub limit: Option<u32>,
    /// MemWAL read routing. Unset reads through the LSM tiers when the table has an LSM write
    /// spec (so un-compacted upserts are visible); `true` requires a spec; `false` reads the
    /// base table only.
    pub use_rte: Option<bool>,
}

/// How [`crate::Table::hybrid_search`] normalizes each sub-query's scores before reranking.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, uniffi::Enum)]
pub enum NormalizeMethod {
    /// Min-max normalize the raw distances/scores into `[0, 1]`.
    #[default]
    Score,
    /// Replace the distances/scores with their ranks, then normalize those into `[0, 1]`.
    Rank,
}

impl From<NormalizeMethod> for lancedb::rerankers::NormalizeMethod {
    fn from(method: NormalizeMethod) -> Self {
        match method {
            NormalizeMethod::Score => Self::Score,
            NormalizeMethod::Rank => Self::Rank,
        }
    }
}

/// Options for [`crate::Table::hybrid_search`].
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct HybridQueryOptions {
    /// Reranker combining the vector and full-text results. Defaults to
    /// [`crate::Reranker::rrf`] with `k = 60` when absent.
    pub reranker: Option<std::sync::Arc<crate::Reranker>>,
    /// How each sub-query's scores are normalized before reranking. Defaults to
    /// [`NormalizeMethod::Score`].
    pub normalize: Option<NormalizeMethod>,
    /// Columns the full-text sub-query searches. When absent, every column with an FTS index is
    /// searched.
    pub fts_columns: Option<Vec<String>>,
    /// SQL filter applied to both sub-queries.
    pub filter: Option<String>,
    /// Columns to project. When absent, every column is returned. A
    /// [`crate::Reranker::cohere`] reranker's text column must be included.
    pub select_columns: Option<Vec<String>>,
    /// Maximum number of rows each sub-query fetches and the reranked result keeps. Defaults to
    /// LanceDB's own default (10) when absent.
    pub limit: Option<u32>,
    /// The vector column to search. Required when a table has more than one vector column;
    /// otherwise LanceDB infers it.
    pub column: Option<String>,
    /// Number of IVF partitions to probe. Higher values trade latency for recall.
    pub nprobes: Option<u32>,
    /// Over-fetch this many times `limit` vector candidates before final ranking.
    pub refine_factor: Option<u32>,
    /// Distance metric for the vector sub-query. Defaults to the metric the index was built
    /// with, or L2 for an unindexed search.
    pub distance_type: Option<DistanceType>,
    /// MemWAL read routing. Unset reads through the LSM tiers when the table has an LSM write
    /// spec (so un-compacted upserts are visible); `true` requires a spec; `false` reads the
    /// base table only.
    pub use_rte: Option<bool>,
}
