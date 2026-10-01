//! Built-in embedding function providers.
//!
//! `openai`/`bedrock`/`sentence_transformers` below are backported from `lancedb::embeddings` --
//! that crate ships a real Rust `EmbeddingFunction` implementation for each, so registering one
//! here is mostly a matter of building it from FFI-safe config. `cohere`/`gemini`/`ibm_watsonx`
//! have no Rust implementation anywhere in the `lancedb` crate (only in its Python SDK); the
//! functions backing them are written from scratch in this module, calling each provider's REST
//! API directly with `reqwest`.
//!
//! Unlike [`crate::embedding::EmbeddingFunction`] (a foreign-implemented callback interface),
//! every provider here is registered directly -- e.g. [`crate::EmbeddingRegistry::register_openai`],
//! [`crate::EmbeddingRegistry::register_cohere`] -- building one of `lancedb`'s own
//! `EmbeddingFunction` implementations (or, for cohere/gemini/ibm_watsonx, one implemented in
//! this module) from FFI-safe config and registering it, with no Java-side round-trip.

use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField};
use lancedb::embeddings::EmbeddingFunction as LanceDbEmbeddingFunction;
use serde_json::Value as JsonValue;

use crate::embedding::{string_array_to_vec, vectors_to_fixed_size_list};
use crate::error::Error;

/// Which OpenAI embedding model to use. See `lancedb::embeddings::openai::EmbeddingModel`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, uniffi::Enum)]
pub enum OpenAiEmbeddingModel {
    #[default]
    TextEmbeddingAda002,
    TextEmbedding3Small,
    TextEmbedding3Large,
}

impl OpenAiEmbeddingModel {
    /// The model name `lancedb::embeddings::openai::EmbeddingModel` parses from, e.g. via
    /// `OpenAIEmbeddingFunction::new_with_model`.
    fn as_str(&self) -> &'static str {
        match self {
            Self::TextEmbeddingAda002 => "text-embedding-ada-002",
            Self::TextEmbedding3Small => "text-embedding-3-small",
            Self::TextEmbedding3Large => "text-embedding-3-large",
        }
    }
}

/// Configuration for [`crate::EmbeddingRegistry::register_openai`]. See
/// `lancedb::embeddings::openai::OpenAIEmbeddingFunction`.
#[derive(Clone, Debug, uniffi::Record)]
pub struct OpenAiEmbeddingConfig {
    pub api_key: String,
    pub model: OpenAiEmbeddingModel,
    /// Overrides the default `https://api.openai.com/v1` base URL, e.g. for Azure OpenAI or a
    /// proxy.
    pub api_base: Option<String>,
    pub org_id: Option<String>,
}

pub(crate) fn build_openai(
    config: OpenAiEmbeddingConfig,
) -> Result<Arc<dyn LanceDbEmbeddingFunction>, Error> {
    let mut function = lancedb::embeddings::openai::OpenAIEmbeddingFunction::new_with_model(
        config.api_key,
        config.model.as_str(),
    )?;
    if let Some(api_base) = config.api_base {
        function = function.api_base(api_base);
    }
    if let Some(org_id) = config.org_id {
        function = function.org_id(org_id);
    }
    Ok(Arc::new(function))
}

/// Which Bedrock embedding model to use. See
/// `lancedb::embeddings::bedrock::BedrockEmbeddingModel`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, uniffi::Enum)]
pub enum BedrockEmbeddingModel {
    #[default]
    TitanEmbedding,
    CohereLarge,
}

impl From<BedrockEmbeddingModel> for lancedb::embeddings::bedrock::BedrockEmbeddingModel {
    fn from(model: BedrockEmbeddingModel) -> Self {
        match model {
            BedrockEmbeddingModel::TitanEmbedding => Self::TitanEmbedding,
            BedrockEmbeddingModel::CohereLarge => Self::CohereLarge,
        }
    }
}

/// Configuration for [`crate::EmbeddingRegistry::register_bedrock`]. `lancedb`'s own
/// `BedrockEmbeddingFunction::new` takes a live `aws_sdk_bedrockruntime::Client`, which isn't
/// FFI-safe, so this builds one internally from plain config instead.
///
/// When `access_key_id`/`secret_access_key` are absent, credentials come from the standard AWS
/// provider chain (environment, shared config/credentials files, container/IMDS credentials).
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct BedrockEmbeddingConfig {
    pub model: BedrockEmbeddingModel,
    /// AWS region, e.g. `"us-east-1"`. Falls back to the standard AWS region provider chain
    /// when absent.
    pub region: Option<String>,
    /// Overrides the Bedrock runtime endpoint (e.g. for a VPC endpoint or test double).
    pub endpoint_url: Option<String>,
    /// Explicit static credentials. Both must be set together; `session_token` is optional and
    /// only meaningful alongside temporary credentials.
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
}

pub(crate) async fn build_bedrock(
    config: BedrockEmbeddingConfig,
) -> Result<Arc<dyn LanceDbEmbeddingFunction>, Error> {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(region) = config.region.clone() {
        loader = loader.region(aws_config::Region::new(region));
    }
    if let Some(endpoint_url) = config.endpoint_url.clone() {
        loader = loader.endpoint_url(endpoint_url);
    }
    if let (Some(access_key_id), Some(secret_access_key)) =
        (config.access_key_id.clone(), config.secret_access_key.clone())
    {
        let credentials = aws_sdk_bedrockruntime::config::Credentials::new(
            access_key_id,
            secret_access_key,
            config.session_token.clone(),
            None,
            "lancedb-uniffi",
        );
        loader = loader.credentials_provider(credentials);
    } else if config.session_token.is_some() {
        return Err(Error::Invalid {
            message: "BedrockEmbeddingConfig.session_token requires access_key_id and \
                      secret_access_key to also be set"
                .to_string(),
        });
    }
    let sdk_config = loader.load().await;
    let client = aws_sdk_bedrockruntime::Client::new(&sdk_config);
    let function = lancedb::embeddings::bedrock::BedrockEmbeddingFunction::with_model(
        client,
        config.model.into(),
    );
    Ok(Arc::new(function))
}

/// Configuration for [`crate::EmbeddingRegistry::register_sentence_transformers`]. See
/// `lancedb::embeddings::sentence_transformers::SentenceTransformersEmbeddingsBuilder`.
///
/// Model files are downloaded from HuggingFace Hub on first use and cached locally by
/// `hf-hub`; registering one of these functions blocks the calling thread while that download
/// (and a one-time model load) happens. CPU inference only -- there is no way to select a GPU
/// device through this binding.
#[derive(Clone, Debug, Default, uniffi::Record)]
pub struct SentenceTransformersConfig {
    /// HuggingFace `sentence-transformers/{model}` model name. Defaults to `all-MiniLM-L6-v2`.
    pub model: Option<String>,
    /// L2-normalize output vectors. Defaults to `true`.
    pub normalize: Option<bool>,
    /// Skips a model inference call to detect the embedding dimension, if already known.
    pub dimension: Option<u32>,
    pub revision: Option<String>,
    /// Path to the config file *inside* the HuggingFace repo. Defaults to `config.json`.
    pub config_path: Option<String>,
    /// Path to the tokenizer file *inside* the HuggingFace repo. Defaults to `tokenizer.json`.
    pub tokenizer_path: Option<String>,
    /// Path to the model weights file *inside* the HuggingFace repo. Defaults to
    /// `model.safetensors`.
    pub model_path: Option<String>,
}

pub(crate) fn build_sentence_transformers(
    name: &str,
    config: SentenceTransformersConfig,
) -> Result<Arc<dyn LanceDbEmbeddingFunction>, Error> {
    let mut builder = lancedb::embeddings::sentence_transformers::SentenceTransformersEmbeddings::builder();
    if let Some(model) = config.model {
        builder = builder.model(model);
    }
    builder = builder.normalize(config.normalize.unwrap_or(true));
    if let Some(dimension) = config.dimension {
        builder = builder.ndims(dimension as usize);
    }
    if let Some(revision) = config.revision {
        builder = builder.revision(revision);
    }
    if let Some(config_path) = config.config_path {
        builder = builder.config_path(config_path);
    }
    if let Some(tokenizer_path) = config.tokenizer_path {
        builder = builder.tokenizer_path(tokenizer_path);
    }
    if let Some(model_path) = config.model_path {
        builder = builder.model_path(model_path);
    }
    let function = builder.build()?;

    // This binding's `DataType::Vector` (see types.rs / convert.rs) is always a fixed-size list
    // of Float32; reject a model whose output dtype doesn't match rather than fail confusingly
    // much later, at the first `Table::add`.
    match function.dest_type()?.as_ref() {
        arrow_schema::DataType::FixedSizeList(field, _)
            if field.data_type() == &arrow_schema::DataType::Float32 => {}
        other => {
            return Err(Error::Invalid {
                message: format!(
                    "sentence-transformers model for embedding function '{name}' produces {other:?} \
                     embeddings; this binding only supports float32 vector output"
                ),
            });
        }
    }

    Ok(Arc::new(function))
}

/// Configuration for [`crate::EmbeddingRegistry::register_cohere`]. Calls Cohere's Embed API
/// (<https://docs.cohere.com/reference/embed>) directly -- there is no Rust implementation of
/// it in the `lancedb` crate.
#[derive(Clone, Debug, uniffi::Record)]
pub struct CohereEmbeddingConfig {
    pub api_key: String,
    /// e.g. `"embed-english-v3.0"`, `"embed-multilingual-v3.0"`, `"embed-english-light-v3.0"`.
    /// See <https://docs.cohere.com/docs/cohere-embed> for the full, evolving model list.
    pub model: String,
    /// Output vector dimension for `model` (e.g. 1024 for `embed-english-v3.0`, 384 for
    /// `embed-english-light-v3.0`). Cohere has no small fixed model enum the way OpenAI/Bedrock
    /// do, and no API to discover this without spending a real request, so it must be supplied
    /// explicitly.
    pub dimension: u32,
    /// `search_document`, `search_query`, `classification`, or `clustering`; required by
    /// Cohere's v3 embedding models. Defaults to `search_document` for
    /// `compute_source_embeddings` and `search_query` for `compute_query_embeddings`.
    pub input_type: Option<String>,
    /// Overrides the default `https://api.cohere.com` base URL.
    pub api_base: Option<String>,
}

struct CohereEmbeddingFunction {
    model: String,
    dimension: i32,
    api_key: String,
    input_type: Option<String>,
    api_base: String,
}

impl std::fmt::Debug for CohereEmbeddingFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CohereEmbeddingFunction")
            .field("model", &self.model)
            .field("dimension", &self.dimension)
            .finish()
    }
}

impl CohereEmbeddingFunction {
    async fn embed(&self, texts: Vec<String>, default_input_type: &str) -> lancedb::Result<Vec<Vec<f32>>> {
        let body = serde_json::json!({
            "model": self.model,
            "texts": texts,
            "input_type": self.input_type.as_deref().unwrap_or(default_input_type),
        });
        let json = post_json(
            &format!("{}/v1/embed", self.api_base),
            Some(&self.api_key),
            &body,
        )
        .await?;
        let embeddings = json.get("embeddings").and_then(JsonValue::as_array).ok_or_else(|| {
            runtime_error("cohere", &format!("response missing 'embeddings' array: {json}"))
        })?;
        embeddings.iter().map(json_array_to_f32).collect()
    }
}

impl LanceDbEmbeddingFunction for CohereEmbeddingFunction {
    fn name(&self) -> &str {
        "cohere"
    }

    fn source_type(&self) -> lancedb::error::Result<Cow<'_, ArrowDataType>> {
        Ok(Cow::Owned(ArrowDataType::Utf8))
    }

    fn dest_type(&self) -> lancedb::error::Result<Cow<'_, ArrowDataType>> {
        Ok(Cow::Owned(fixed_size_float32_list(self.dimension)))
    }

    fn compute_source_embeddings(
        &self,
        source: Arc<dyn Array>,
    ) -> lancedb::error::Result<Arc<dyn Array>> {
        let inputs = string_array_to_vec(source.as_ref())?;
        let vectors = block_on_http(self.embed(inputs, "search_document"))?;
        vectors_to_fixed_size_list(vectors, self.dimension)
    }

    fn compute_query_embeddings(
        &self,
        input: Arc<dyn Array>,
    ) -> lancedb::error::Result<Arc<dyn Array>> {
        let inputs = string_array_to_vec(input.as_ref())?;
        let vectors = block_on_http(self.embed(inputs, "search_query"))?;
        vectors_to_fixed_size_list(vectors, self.dimension)
    }
}

pub(crate) fn build_cohere(
    config: CohereEmbeddingConfig,
) -> Result<Arc<dyn LanceDbEmbeddingFunction>, Error> {
    validate_dimension("CohereEmbeddingConfig", config.dimension)?;
    Ok(Arc::new(CohereEmbeddingFunction {
        model: config.model,
        dimension: config.dimension as i32,
        api_key: config.api_key,
        input_type: config.input_type,
        api_base: config.api_base.unwrap_or_else(|| "https://api.cohere.com".to_string()),
    }))
}

/// Configuration for [`crate::EmbeddingRegistry::register_gemini`]. Calls the Google Gemini
/// embeddings API (<https://ai.google.dev/gemini-api/docs/embeddings>) directly -- there is no
/// Rust implementation of it in the `lancedb` crate.
#[derive(Clone, Debug, uniffi::Record)]
pub struct GeminiEmbeddingConfig {
    pub api_key: String,
    /// e.g. `"text-embedding-004"` or `"gemini-embedding-001"`, with or without the `models/`
    /// prefix Gemini's API itself uses.
    pub model: String,
    /// Output vector dimension for `model` (768 for `text-embedding-004`; `gemini-embedding-001`
    /// defaults to 3072 but supports smaller values via `output_dimensionality`, passed through
    /// as this field). Gemini has no small fixed model enum the way OpenAI/Bedrock do, so it
    /// must be supplied explicitly.
    pub dimension: u32,
    /// `RETRIEVAL_DOCUMENT`, `RETRIEVAL_QUERY`, `SEMANTIC_SIMILARITY`, `CLASSIFICATION`,
    /// `CLUSTERING`, `QUESTION_ANSWERING`, `FACT_VERIFICATION`, or `CODE_RETRIEVAL_QUERY`.
    /// Defaults to `RETRIEVAL_DOCUMENT` for `compute_source_embeddings` and `RETRIEVAL_QUERY`
    /// for `compute_query_embeddings`.
    pub task_type: Option<String>,
    /// Overrides the default `https://generativelanguage.googleapis.com` base URL.
    pub api_base: Option<String>,
}

struct GeminiEmbeddingFunction {
    model: String,
    dimension: i32,
    api_key: String,
    task_type: Option<String>,
    api_base: String,
}

impl std::fmt::Debug for GeminiEmbeddingFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GeminiEmbeddingFunction")
            .field("model", &self.model)
            .field("dimension", &self.dimension)
            .finish()
    }
}

impl GeminiEmbeddingFunction {
    fn qualified_model(&self) -> String {
        match self.model.strip_prefix("models/") {
            Some(stripped) => format!("models/{stripped}"),
            None => format!("models/{}", self.model),
        }
    }

    async fn embed(&self, texts: Vec<String>, default_task_type: &str) -> lancedb::Result<Vec<Vec<f32>>> {
        let model = self.qualified_model();
        let task_type = self.task_type.as_deref().unwrap_or(default_task_type);
        let requests: Vec<JsonValue> = texts
            .iter()
            .map(|text| {
                serde_json::json!({
                    "model": model,
                    "content": {"parts": [{"text": text}]},
                    "taskType": task_type,
                    "outputDimensionality": self.dimension,
                })
            })
            .collect();
        let body = serde_json::json!({"requests": requests});
        let url = format!("{}/v1beta/{}:batchEmbedContents?key={}", self.api_base, model, self.api_key);
        let json = post_json(&url, None, &body).await?;
        let embeddings = json.get("embeddings").and_then(JsonValue::as_array).ok_or_else(|| {
            runtime_error("gemini", &format!("response missing 'embeddings' array: {json}"))
        })?;
        embeddings
            .iter()
            .map(|embedding| {
                embedding
                    .get("values")
                    .ok_or_else(|| runtime_error("gemini", &format!("embedding missing 'values': {embedding}")))
                    .and_then(json_array_to_f32)
            })
            .collect()
    }
}

impl LanceDbEmbeddingFunction for GeminiEmbeddingFunction {
    fn name(&self) -> &str {
        "gemini"
    }

    fn source_type(&self) -> lancedb::error::Result<Cow<'_, ArrowDataType>> {
        Ok(Cow::Owned(ArrowDataType::Utf8))
    }

    fn dest_type(&self) -> lancedb::error::Result<Cow<'_, ArrowDataType>> {
        Ok(Cow::Owned(fixed_size_float32_list(self.dimension)))
    }

    fn compute_source_embeddings(
        &self,
        source: Arc<dyn Array>,
    ) -> lancedb::error::Result<Arc<dyn Array>> {
        let inputs = string_array_to_vec(source.as_ref())?;
        let vectors = block_on_http(self.embed(inputs, "RETRIEVAL_DOCUMENT"))?;
        vectors_to_fixed_size_list(vectors, self.dimension)
    }

    fn compute_query_embeddings(
        &self,
        input: Arc<dyn Array>,
    ) -> lancedb::error::Result<Arc<dyn Array>> {
        let inputs = string_array_to_vec(input.as_ref())?;
        let vectors = block_on_http(self.embed(inputs, "RETRIEVAL_QUERY"))?;
        vectors_to_fixed_size_list(vectors, self.dimension)
    }
}

pub(crate) fn build_gemini(
    config: GeminiEmbeddingConfig,
) -> Result<Arc<dyn LanceDbEmbeddingFunction>, Error> {
    validate_dimension("GeminiEmbeddingConfig", config.dimension)?;
    Ok(Arc::new(GeminiEmbeddingFunction {
        model: config.model,
        dimension: config.dimension as i32,
        api_key: config.api_key,
        task_type: config.task_type,
        api_base: config
            .api_base
            .unwrap_or_else(|| "https://generativelanguage.googleapis.com".to_string()),
    }))
}

/// Configuration for [`crate::EmbeddingRegistry::register_ibm_watsonx`]. Calls the IBM
/// watsonx.ai text embeddings API
/// (<https://cloud.ibm.com/apidocs/watsonx-ai#text-embeddings>) directly -- there is no Rust
/// implementation of it in the `lancedb` crate.
///
/// `api_key` is an IBM Cloud API key, exchanged for a short-lived IAM bearer token before every
/// embedding call (no caching in this first pass -- an embedding call happens at most once per
/// `Table::add` batch, not per row, so this is one extra HTTP round trip per batch rather than
/// per row).
#[derive(Clone, Debug, uniffi::Record)]
pub struct IbmWatsonxEmbeddingConfig {
    pub api_key: String,
    /// e.g. `"ibm/slate-125m-english-rtrvr-v2"`. See
    /// <https://cloud.ibm.com/apidocs/watsonx-ai#text-embeddings> for the full model list.
    pub model_id: String,
    /// Output vector dimension for `model_id` (768 for the `slate` models). watsonx.ai has no
    /// small fixed model enum the way OpenAI/Bedrock do, so it must be supplied explicitly.
    pub dimension: u32,
    pub project_id: String,
    /// Overrides the default `https://us-south.ml.cloud.ibm.com` watsonx.ai service URL --
    /// pick the one matching your project's region.
    pub url: Option<String>,
    /// Overrides the default `https://iam.cloud.ibm.com/identity/token` IAM token endpoint.
    pub iam_url: Option<String>,
}

struct IbmWatsonxEmbeddingFunction {
    model_id: String,
    dimension: i32,
    api_key: String,
    project_id: String,
    url: String,
    iam_url: String,
}

impl std::fmt::Debug for IbmWatsonxEmbeddingFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IbmWatsonxEmbeddingFunction")
            .field("model_id", &self.model_id)
            .field("dimension", &self.dimension)
            .finish()
    }
}

impl IbmWatsonxEmbeddingFunction {
    async fn fetch_iam_token(&self) -> lancedb::Result<String> {
        let client = reqwest::Client::new();
        let response = client
            .post(&self.iam_url)
            .form(&[
                ("grant_type", "urn:ibm:params:oauth:grant-type:apikey"),
                ("apikey", self.api_key.as_str()),
            ])
            .send()
            .await
            .map_err(|e| runtime_error("ibm-watsonx", &format!("IAM token request failed: {e}")))?;
        let status = response.status();
        let json: JsonValue = response
            .json()
            .await
            .map_err(|e| runtime_error("ibm-watsonx", &format!("failed to parse IAM token response: {e}")))?;
        if !status.is_success() {
            return Err(runtime_error(
                "ibm-watsonx",
                &format!("IAM token request failed with status {status}: {json}"),
            ));
        }
        json.get("access_token")
            .and_then(JsonValue::as_str)
            .map(str::to_string)
            .ok_or_else(|| runtime_error("ibm-watsonx", &format!("IAM token response missing 'access_token': {json}")))
    }

    async fn embed(&self, texts: Vec<String>) -> lancedb::Result<Vec<Vec<f32>>> {
        let token = self.fetch_iam_token().await?;
        let body = serde_json::json!({
            "inputs": texts,
            "model_id": self.model_id,
            "project_id": self.project_id,
        });
        let url = format!("{}/ml/v1/text/embeddings?version=2023-10-25", self.url);
        let json = post_json(&url, Some(&token), &body).await?;
        let results = json.get("results").and_then(JsonValue::as_array).ok_or_else(|| {
            runtime_error("ibm-watsonx", &format!("response missing 'results' array: {json}"))
        })?;
        results
            .iter()
            .map(|result| {
                result
                    .get("embedding")
                    .ok_or_else(|| runtime_error("ibm-watsonx", &format!("result missing 'embedding': {result}")))
                    .and_then(json_array_to_f32)
            })
            .collect()
    }
}

impl LanceDbEmbeddingFunction for IbmWatsonxEmbeddingFunction {
    fn name(&self) -> &str {
        "ibm-watsonx"
    }

    fn source_type(&self) -> lancedb::error::Result<Cow<'_, ArrowDataType>> {
        Ok(Cow::Owned(ArrowDataType::Utf8))
    }

    fn dest_type(&self) -> lancedb::error::Result<Cow<'_, ArrowDataType>> {
        Ok(Cow::Owned(fixed_size_float32_list(self.dimension)))
    }

    fn compute_source_embeddings(
        &self,
        source: Arc<dyn Array>,
    ) -> lancedb::error::Result<Arc<dyn Array>> {
        let inputs = string_array_to_vec(source.as_ref())?;
        let vectors = block_on_http(self.embed(inputs))?;
        vectors_to_fixed_size_list(vectors, self.dimension)
    }

    fn compute_query_embeddings(
        &self,
        input: Arc<dyn Array>,
    ) -> lancedb::error::Result<Arc<dyn Array>> {
        let inputs = string_array_to_vec(input.as_ref())?;
        let vectors = block_on_http(self.embed(inputs))?;
        vectors_to_fixed_size_list(vectors, self.dimension)
    }
}

pub(crate) fn build_ibm_watsonx(
    config: IbmWatsonxEmbeddingConfig,
) -> Result<Arc<dyn LanceDbEmbeddingFunction>, Error> {
    validate_dimension("IbmWatsonxEmbeddingConfig", config.dimension)?;
    Ok(Arc::new(IbmWatsonxEmbeddingFunction {
        model_id: config.model_id,
        dimension: config.dimension as i32,
        api_key: config.api_key,
        project_id: config.project_id,
        url: config.url.unwrap_or_else(|| "https://us-south.ml.cloud.ibm.com".to_string()),
        iam_url: config
            .iam_url
            .unwrap_or_else(|| "https://iam.cloud.ibm.com/identity/token".to_string()),
    }))
}

fn validate_dimension(config_name: &str, dimension: u32) -> Result<(), Error> {
    if dimension == 0 {
        return Err(Error::Invalid {
            message: format!("{config_name}.dimension must be greater than 0"),
        });
    }
    Ok(())
}

fn fixed_size_float32_list(dimension: i32) -> ArrowDataType {
    ArrowDataType::FixedSizeList(Arc::new(ArrowField::new("item", ArrowDataType::Float32, true)), dimension)
}

fn runtime_error(provider: &str, message: &str) -> lancedb::Error {
    lancedb::Error::Runtime {
        message: format!("{provider} embedding request failed: {message}"),
    }
}

fn json_array_to_f32(value: &JsonValue) -> lancedb::Result<Vec<f32>> {
    let array = value.as_array().ok_or_else(|| lancedb::Error::Runtime {
        message: format!("expected a JSON array of numbers, got: {value}"),
    })?;
    array
        .iter()
        .map(|element| {
            element.as_f64().map(|f| f as f32).ok_or_else(|| lancedb::Error::Runtime {
                message: format!("non-numeric value in embedding array: {element}"),
            })
        })
        .collect()
}

/// POSTs `body` as JSON to `url`, optionally with a bearer token, and returns the parsed JSON
/// response. Returns a typed [`lancedb::Error::Runtime`] for a request/parse failure or a
/// non-2xx response, rather than panicking on a malformed provider response.
pub(crate) async fn post_json(url: &str, bearer_token: Option<&str>, body: &JsonValue) -> lancedb::Result<JsonValue> {
    let client = reqwest::Client::new();
    let mut request = client.post(url).json(body);
    if let Some(token) = bearer_token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.map_err(|e| lancedb::Error::Runtime {
        message: format!("request to {url} failed: {e}"),
    })?;
    let status = response.status();
    let json: JsonValue = response.json().await.map_err(|e| lancedb::Error::Runtime {
        message: format!("failed to parse response from {url}: {e}"),
    })?;
    if !status.is_success() {
        return Err(lancedb::Error::Runtime {
            message: format!("request to {url} failed with status {status}: {json}"),
        });
    }
    Ok(json)
}

/// Bridges an async HTTP call into `lancedb::embeddings::EmbeddingFunction`'s synchronous
/// `compute_source_embeddings`/`compute_query_embeddings`, the same way
/// `lancedb::embeddings::bedrock`/`openai` bridge their own async HTTP clients. Requires a
/// multi-threaded Tokio runtime, which this crate always runs (see `uniffi::export(async_runtime
/// = "tokio")` throughout, backed by Tokio's `rt-multi-thread` feature in `Cargo.toml`).
fn block_on_http<F>(future: F) -> lancedb::Result<Vec<Vec<f32>>>
where
    F: std::future::Future<Output = lancedb::Result<Vec<Vec<f32>>>>,
{
    let handle = current_multi_thread_handle()?;
    tokio::task::block_in_place(|| handle.block_on(future))
}

/// Returns a handle to the current multi-threaded Tokio runtime, or a typed
/// [`lancedb::Error::Runtime`] when called outside a runtime or on a current-thread runtime,
/// mirroring `lancedb::embeddings::bedrock`'s own such check.
fn current_multi_thread_handle() -> lancedb::Result<tokio::runtime::Handle> {
    let handle = tokio::runtime::Handle::try_current().map_err(|e| lancedb::Error::Runtime {
        message: format!("embedding provider must be called from within a Tokio runtime: {e}"),
    })?;
    if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread {
        return Err(lancedb::Error::Runtime {
            message: "embedding provider requires a multi-threaded Tokio runtime; the \
                      current-thread runtime cannot use `block_in_place`"
                .to_string(),
        });
    }
    Ok(handle)
}
