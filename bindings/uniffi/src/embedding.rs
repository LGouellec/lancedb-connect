//! Bridges LanceDB's [`lancedb::embeddings`] machinery across the FFI boundary.
//!
//! [`lancedb::embeddings::EmbeddingFunction`] operates on Arrow arrays, which are not
//! FFI-safe. This module exposes a narrower, text-embedding-only surface instead: a
//! foreign-implemented [`EmbeddingFunction`] callback interface that takes/returns plain
//! strings and float vectors, matching this binding's existing JSON-rows-plus-scalars
//! convention (see `convert.rs`). [`ForeignEmbeddingFunction`] adapts one of these into the
//! real `lancedb::embeddings::EmbeddingFunction` so it can be registered with a table.

use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::{Array, FixedSizeListArray, Float32Array, StringArray};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField};

use crate::error::Error;

/// A user-supplied function that embeds text into a fixed-size vector.
///
/// Implement this on the foreign side (e.g. a Java class calling out to an embedding model
/// or API) and register it with an [`EmbeddingRegistry`] under a name, then reference that
/// name from an [`EmbeddingColumn`] passed to
/// [`crate::Connection::create_table_with_embeddings`] or
/// [`crate::Connection::create_empty_table_with_embeddings`]. Once a table has an embedding
/// column, every subsequent [`crate::Table::add`] recomputes it automatically from the source
/// column -- that wiring lives entirely in `lancedb::Table::add`, not in this binding.
///
/// Only text (UTF-8) source columns are supported; `lancedb::embeddings::EmbeddingFunction`
/// itself is generic over any Arrow type, but text-to-vector is by far the common case and
/// avoids needing a general Arrow-array FFI bridge.
#[uniffi::export(with_foreign)]
pub trait EmbeddingFunction: Send + Sync {
    /// The fixed dimension of the vectors this function produces. Every vector returned by
    /// [`compute_source_embeddings`][Self::compute_source_embeddings] and
    /// [`compute_query_embeddings`][Self::compute_query_embeddings] must have this length.
    fn dimension(&self) -> u32;

    /// Computes one embedding per input string, in the same order, for a batch of source
    /// data being written to a table.
    fn compute_source_embeddings(&self, inputs: Vec<String>) -> Result<Vec<Vec<f32>>, Error>;

    /// Computes an embedding for a single query string.
    ///
    /// Not currently invoked by this binding -- `lancedb` 0.39.0 does not yet wire text
    /// queries into `Table::vector_search` itself -- but exposed for API parity and so
    /// callers can embed a query manually (`EmbeddingFunction::compute_query_embeddings`,
    /// then [`crate::Table::vector_search`] with the result).
    fn compute_query_embeddings(&self, query: String) -> Result<Vec<f32>, Error>;
}

/// An embedding column definition: mirrors
/// [`lancedb::embeddings::EmbeddingDefinition`].
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct EmbeddingColumn {
    /// The name of the source (text) column in the input data.
    pub source_column: String,
    /// The name of the embedding column. When absent, defaults to `{source_column}_embedding`.
    pub dest_column: Option<String>,
    /// The name an [`EmbeddingFunction`] was registered under in the [`EmbeddingRegistry`].
    pub embedding_name: String,
}

impl From<EmbeddingColumn> for lancedb::embeddings::EmbeddingDefinition {
    fn from(column: EmbeddingColumn) -> Self {
        Self {
            source_column: column.source_column,
            dest_column: column.dest_column,
            embedding_name: column.embedding_name,
        }
    }
}

/// A registry of named [`EmbeddingFunction`]s.
///
/// Created empty with [`EmbeddingRegistry::new`], or fetched from an existing connection or
/// table with [`crate::Connection::embedding_registry`] / [`crate::Table::embedding_registry`]
/// (which share the same underlying registry as that connection/table, so registering a
/// function through either handle makes it visible to the other).
///
/// The registry lives only in this process's memory: it is not persisted with the database,
/// so a table with an embedding column can only accept new writes (`Table::add`) from a
/// connection whose registry has a same-named function registered again.
#[derive(Debug, uniffi::Object)]
pub struct EmbeddingRegistry {
    inner: Arc<dyn lancedb::embeddings::EmbeddingRegistry>,
}

impl EmbeddingRegistry {
    pub(crate) fn from_inner(inner: Arc<dyn lancedb::embeddings::EmbeddingRegistry>) -> Self {
        Self { inner }
    }

    pub(crate) fn inner(&self) -> Arc<dyn lancedb::embeddings::EmbeddingRegistry> {
        self.inner.clone()
    }
}

#[uniffi::export]
impl EmbeddingRegistry {
    /// Creates a new, empty, in-memory embedding registry.
    #[uniffi::constructor]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::from_inner(Arc::new(
            lancedb::embeddings::MemoryRegistry::new(),
        )))
    }

    /// Registers `function` under `name`, replacing any function already registered under
    /// that name.
    pub fn register(&self, name: String, function: Arc<dyn EmbeddingFunction>) -> Result<(), Error> {
        let dimension = function.dimension();
        let adapter = Arc::new(ForeignEmbeddingFunction {
            name: name.clone(),
            dimension: dimension as i32,
            inner: function,
        });
        self.inner
            .register(&name, adapter)
            .map_err(Into::into)
    }

    /// Returns the names of every currently registered embedding function.
    pub fn functions(&self) -> Vec<String> {
        self.inner.functions().into_iter().collect()
    }

    /// Registers a built-in OpenAI embedding function under `name`, replacing any function
    /// already registered under that name. See `lancedb::embeddings::openai`.
    pub fn register_openai(
        &self,
        name: String,
        config: crate::embedding_providers::OpenAiEmbeddingConfig,
    ) -> Result<(), Error> {
        let function = crate::embedding_providers::build_openai(config)?;
        self.inner.register(&name, function).map_err(Into::into)
    }

    /// Registers a built-in local sentence-transformers embedding function under `name`,
    /// replacing any function already registered under that name. See
    /// `lancedb::embeddings::sentence_transformers`.
    ///
    /// Blocks the calling thread while the model is downloaded (on first use; cached
    /// afterwards) and loaded.
    pub fn register_sentence_transformers(
        &self,
        name: String,
        config: crate::embedding_providers::SentenceTransformersConfig,
    ) -> Result<(), Error> {
        let function = crate::embedding_providers::build_sentence_transformers(&name, config)?;
        self.inner.register(&name, function).map_err(Into::into)
    }

    /// Registers a Cohere embedding function under `name`, replacing any function already
    /// registered under that name. Unlike `register_openai`/`register_bedrock`/
    /// `register_sentence_transformers`, this calls Cohere's API directly -- there is no Rust
    /// implementation of it in the `lancedb` crate. See
    /// [`crate::embedding_providers::CohereEmbeddingConfig`].
    pub fn register_cohere(
        &self,
        name: String,
        config: crate::embedding_providers::CohereEmbeddingConfig,
    ) -> Result<(), Error> {
        let function = crate::embedding_providers::build_cohere(config)?;
        self.inner.register(&name, function).map_err(Into::into)
    }

    /// Registers a Google Gemini embedding function under `name`, replacing any function
    /// already registered under that name. Calls the Gemini API directly -- there is no Rust
    /// implementation of it in the `lancedb` crate. See
    /// [`crate::embedding_providers::GeminiEmbeddingConfig`].
    pub fn register_gemini(
        &self,
        name: String,
        config: crate::embedding_providers::GeminiEmbeddingConfig,
    ) -> Result<(), Error> {
        let function = crate::embedding_providers::build_gemini(config)?;
        self.inner.register(&name, function).map_err(Into::into)
    }

    /// Registers an IBM watsonx.ai embedding function under `name`, replacing any function
    /// already registered under that name. Calls the watsonx.ai API directly -- there is no
    /// Rust implementation of it in the `lancedb` crate. See
    /// [`crate::embedding_providers::IbmWatsonxEmbeddingConfig`].
    pub fn register_ibm_watsonx(
        &self,
        name: String,
        config: crate::embedding_providers::IbmWatsonxEmbeddingConfig,
    ) -> Result<(), Error> {
        let function = crate::embedding_providers::build_ibm_watsonx(config)?;
        self.inner.register(&name, function).map_err(Into::into)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl EmbeddingRegistry {
    /// Registers a built-in AWS Bedrock embedding function under `name`, replacing any
    /// function already registered under that name. See `lancedb::embeddings::bedrock`.
    pub async fn register_bedrock(
        &self,
        name: String,
        config: crate::embedding_providers::BedrockEmbeddingConfig,
    ) -> Result<(), Error> {
        let function = crate::embedding_providers::build_bedrock(config).await?;
        self.inner.register(&name, function).map_err(Into::into)
    }
}

/// Adapts a foreign [`EmbeddingFunction`] into `lancedb`'s own Arrow-array-based
/// `EmbeddingFunction` trait.
struct ForeignEmbeddingFunction {
    name: String,
    dimension: i32,
    inner: Arc<dyn EmbeddingFunction>,
}

impl std::fmt::Debug for ForeignEmbeddingFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForeignEmbeddingFunction")
            .field("name", &self.name)
            .field("dimension", &self.dimension)
            .finish()
    }
}

impl lancedb::embeddings::EmbeddingFunction for ForeignEmbeddingFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn source_type(&self) -> lancedb::error::Result<Cow<'_, ArrowDataType>> {
        Ok(Cow::Owned(ArrowDataType::Utf8))
    }

    fn dest_type(&self) -> lancedb::error::Result<Cow<'_, ArrowDataType>> {
        Ok(Cow::Owned(ArrowDataType::FixedSizeList(
            Arc::new(ArrowField::new("item", ArrowDataType::Float32, true)),
            self.dimension,
        )))
    }

    fn compute_source_embeddings(
        &self,
        source: Arc<dyn Array>,
    ) -> lancedb::error::Result<Arc<dyn Array>> {
        let inputs = string_array_to_vec(source.as_ref())?;
        let vectors = self
            .inner
            .compute_source_embeddings(inputs)
            .map_err(|e| runtime_error(&self.name, e))?;
        vectors_to_fixed_size_list(vectors, self.dimension)
    }

    fn compute_query_embeddings(
        &self,
        input: Arc<dyn Array>,
    ) -> lancedb::error::Result<Arc<dyn Array>> {
        let inputs = string_array_to_vec(input.as_ref())?;
        let mut vectors = Vec::with_capacity(inputs.len());
        for query in inputs {
            vectors.push(
                self.inner
                    .compute_query_embeddings(query)
                    .map_err(|e| runtime_error(&self.name, e))?,
            );
        }
        vectors_to_fixed_size_list(vectors, self.dimension)
    }
}

fn runtime_error(embedding_name: &str, error: Error) -> lancedb::Error {
    lancedb::Error::Runtime {
        message: format!("embedding function '{embedding_name}' failed: {error}"),
    }
}

pub(crate) fn string_array_to_vec(array: &dyn Array) -> lancedb::error::Result<Vec<String>> {
    let strings = array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| lancedb::Error::Runtime {
            message: format!(
                "embedding source column must be a UTF-8 string column, got {:?}",
                array.data_type()
            ),
        })?;
    if strings.null_count() > 0 {
        return Err(lancedb::Error::Runtime {
            message: "embedding source column must not contain null values".to_string(),
        });
    }
    Ok(strings
        .iter()
        .map(|value| value.expect("null already rejected above").to_string())
        .collect())
}

pub(crate) fn vectors_to_fixed_size_list(
    vectors: Vec<Vec<f32>>,
    dimension: i32,
) -> lancedb::error::Result<Arc<dyn Array>> {
    for (row, vector) in vectors.iter().enumerate() {
        if vector.len() as i32 != dimension {
            return Err(lancedb::Error::Runtime {
                message: format!(
                    "embedding function returned a vector of length {} at row {row}, expected {dimension}",
                    vector.len()
                ),
            });
        }
    }
    let flattened: Vec<f32> = vectors.into_iter().flatten().collect();
    let values = Arc::new(Float32Array::from(flattened));
    let field = Arc::new(ArrowField::new("item", ArrowDataType::Float32, true));
    let list = FixedSizeListArray::try_new(field, dimension, values, None)
        .map_err(|e| lancedb::Error::Runtime {
            message: e.to_string(),
        })?;
    Ok(Arc::new(list))
}
