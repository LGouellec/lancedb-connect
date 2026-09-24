use std::sync::Arc;

use crate::connection::Connection;
use crate::error::Error;
use crate::types::ConnectOptions;

/// Opens a connection to a LanceDB database at `uri`.
///
/// `uri` may be a local directory path or a remote URI such as
/// `s3://bucket/path`, `gs://bucket/path`, or a LanceDB Cloud/Enterprise
/// database URI.
#[uniffi::export(async_runtime = "tokio")]
pub async fn connect(uri: String) -> Result<Arc<Connection>, Error> {
    let registry: Arc<dyn lancedb::embeddings::EmbeddingRegistry> =
        Arc::new(lancedb::embeddings::MemoryRegistry::new());
    let connection = lancedb::connect(&uri)
        .embedding_registry(registry.clone())
        .execute()
        .await?;
    Ok(Arc::new(Connection::new(connection, registry)))
}

/// Opens a connection to a LanceDB database at `uri` using custom options: API key,
/// region, host overrides, and OAuth config for LanceDB Cloud/Enterprise; storage and
/// namespace-client options; manifest mode; read consistency; and HTTP client tuning
/// (timeouts, retries, TLS) for remote connections. See [`ConnectOptions`].
#[uniffi::export(async_runtime = "tokio")]
pub async fn connect_with_options(
    uri: String,
    options: ConnectOptions,
) -> Result<Arc<Connection>, Error> {
    let registry: Arc<dyn lancedb::embeddings::EmbeddingRegistry> = options
        .embedding_registry
        .map(|registry| registry.inner())
        .unwrap_or_else(|| Arc::new(lancedb::embeddings::MemoryRegistry::new()));
    let mut builder = lancedb::connect(&uri).embedding_registry(registry.clone());
    if let Some(api_key) = options.api_key.as_deref() {
        builder = builder.api_key(api_key);
    }
    if let Some(region) = options.region.as_deref() {
        builder = builder.region(region);
    }
    if let Some(host_override) = options.host_override.as_deref() {
        builder = builder.host_override(host_override);
    }
    if let Some(sql_host_override) = options.sql_host_override.as_deref() {
        builder = builder.sql_host_override(sql_host_override);
    }
    if !options.storage_options.is_empty() {
        builder = builder.storage_options(options.storage_options);
    }
    if !options.namespace_client_properties.is_empty() {
        builder = builder.namespace_client_properties(options.namespace_client_properties);
    }
    builder = builder.manifest_enabled(options.manifest_enabled);
    if let Some(millis) = options.read_consistency_interval_millis {
        builder = builder.read_consistency_interval(std::time::Duration::from_millis(millis));
    }
    if let Some(client_config) = options.client_config {
        builder = builder.client_config(client_config.into());
    }
    if let Some(oauth_config) = options.oauth_config {
        builder = builder.oauth_config(oauth_config.into());
    }
    let connection = builder.execute().await?;
    Ok(Arc::new(Connection::new(connection, registry)))
}
