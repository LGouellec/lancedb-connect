using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>Which OpenAI embedding model to use. See <see cref="OpenAiEmbeddingConfig"/>.</summary>
public enum OpenAiEmbeddingModel
{
    TextEmbeddingAda002,
    TextEmbedding3Small,
    TextEmbedding3Large,
}

internal static class OpenAiEmbeddingModelExtensions
{
    public static Interop.OpenAiEmbeddingModel ToInterop(this OpenAiEmbeddingModel value) =>
        value switch
        {
            OpenAiEmbeddingModel.TextEmbeddingAda002 => Interop.OpenAiEmbeddingModel.TextEmbeddingAda002,
            OpenAiEmbeddingModel.TextEmbedding3Small => Interop.OpenAiEmbeddingModel.TextEmbedding3Small,
            OpenAiEmbeddingModel.TextEmbedding3Large => Interop.OpenAiEmbeddingModel.TextEmbedding3Large,
            _ => throw new LanceDbException($"Unsupported OpenAiEmbeddingModel: {value}"),
        };
}

/// <summary>
/// Configuration for <see cref="EmbeddingRegistry.RegisterOpenai"/>. See
/// <c>lancedb::embeddings::openai::OpenAIEmbeddingFunction</c>.
/// </summary>
public sealed record OpenAiEmbeddingConfig(
    string ApiKey,
    OpenAiEmbeddingModel Model = OpenAiEmbeddingModel.TextEmbeddingAda002,
    /// <summary>
    /// Overrides the default <c>https://api.openai.com/v1</c> base URL, e.g. for Azure OpenAI
    /// or a proxy.
    /// </summary>
    string? ApiBase = null,
    string? OrgId = null
)
{
    internal Interop.OpenAiEmbeddingConfig ToInterop() => new(ApiKey, Model.ToInterop(), ApiBase, OrgId);
}

/// <summary>Which Bedrock embedding model to use. See <see cref="BedrockEmbeddingConfig"/>.</summary>
public enum BedrockEmbeddingModel
{
    TitanEmbedding,
    CohereLarge,
}

internal static class BedrockEmbeddingModelExtensions
{
    public static Interop.BedrockEmbeddingModel ToInterop(this BedrockEmbeddingModel value) =>
        value switch
        {
            BedrockEmbeddingModel.TitanEmbedding => Interop.BedrockEmbeddingModel.TitanEmbedding,
            BedrockEmbeddingModel.CohereLarge => Interop.BedrockEmbeddingModel.CohereLarge,
            _ => throw new LanceDbException($"Unsupported BedrockEmbeddingModel: {value}"),
        };
}

/// <summary>
/// Configuration for <see cref="EmbeddingRegistry.RegisterBedrockAsync"/>. LanceDB's own
/// <c>BedrockEmbeddingFunction::new</c> takes a live <c>aws_sdk_bedrockruntime::Client</c>, which
/// isn't FFI-safe, so this binding builds one internally from plain config instead.
///
/// When <see cref="AccessKeyId"/>/<see cref="SecretAccessKey"/> are absent, credentials come
/// from the standard AWS provider chain (environment, shared config/credentials files,
/// container/IMDS credentials).
/// </summary>
public sealed record BedrockEmbeddingConfig(
    BedrockEmbeddingModel Model = BedrockEmbeddingModel.TitanEmbedding,
    /// <summary>
    /// AWS region, e.g. <c>"us-east-1"</c>. Falls back to the standard AWS region provider
    /// chain when absent.
    /// </summary>
    string? Region = null,
    /// <summary>Overrides the Bedrock runtime endpoint (e.g. for a VPC endpoint or test double).</summary>
    string? EndpointUrl = null,
    /// <summary>
    /// Explicit static credentials. Both must be set together; <see cref="SessionToken"/> is
    /// optional and only meaningful alongside temporary credentials.
    /// </summary>
    string? AccessKeyId = null,
    string? SecretAccessKey = null,
    string? SessionToken = null
)
{
    internal Interop.BedrockEmbeddingConfig ToInterop() =>
        new(Model.ToInterop(), Region, EndpointUrl, AccessKeyId, SecretAccessKey, SessionToken);
}

/// <summary>
/// Configuration for <see cref="EmbeddingRegistry.RegisterSentenceTransformers"/>. See
/// <c>lancedb::embeddings::sentence_transformers::SentenceTransformersEmbeddingsBuilder</c>.
///
/// Model files are downloaded from HuggingFace Hub on first use and cached locally by
/// <c>hf-hub</c>; registering one of these functions blocks the calling thread while that
/// download (and a one-time model load) happens. CPU inference only -- there is no way to
/// select a GPU device through this binding.
/// </summary>
public sealed record SentenceTransformersConfig(
    /// <summary>
    /// HuggingFace <c>sentence-transformers/{Model}</c> model name. Defaults to
    /// <c>all-MiniLM-L6-v2</c>.
    /// </summary>
    string? Model = null,
    /// <summary>L2-normalize output vectors. Defaults to <c>true</c>.</summary>
    bool? Normalize = null,
    /// <summary>Skips a model inference call to detect the embedding dimension, if already known.</summary>
    uint? Dimension = null,
    string? Revision = null,
    /// <summary>Path to the config file *inside* the HuggingFace repo. Defaults to <c>config.json</c>.</summary>
    string? ConfigPath = null,
    /// <summary>Path to the tokenizer file *inside* the HuggingFace repo. Defaults to <c>tokenizer.json</c>.</summary>
    string? TokenizerPath = null,
    /// <summary>
    /// Path to the model weights file *inside* the HuggingFace repo. Defaults to
    /// <c>model.safetensors</c>.
    /// </summary>
    string? ModelPath = null
)
{
    internal Interop.SentenceTransformersConfig ToInterop() =>
        new(Model, Normalize, Dimension, Revision, ConfigPath, TokenizerPath, ModelPath);
}

/// <summary>
/// Configuration for <see cref="EmbeddingRegistry.RegisterCohere"/>. Calls Cohere's Embed API
/// (<c>https://docs.cohere.com/reference/embed</c>) directly -- there is no Rust implementation
/// of it in the <c>lancedb</c> crate, unlike OpenAI/Bedrock/sentence-transformers above.
/// </summary>
public sealed record CohereEmbeddingConfig(
    string ApiKey,
    /// <summary>
    /// e.g. <c>"embed-english-v3.0"</c>, <c>"embed-multilingual-v3.0"</c>,
    /// <c>"embed-english-light-v3.0"</c>. See <c>https://docs.cohere.com/docs/cohere-embed</c>
    /// for the full, evolving model list.
    /// </summary>
    string Model,
    /// <summary>
    /// Output vector dimension for <see cref="Model"/> (e.g. 1024 for
    /// <c>embed-english-v3.0</c>, 384 for <c>embed-english-light-v3.0</c>). Cohere has no small
    /// fixed model enum the way OpenAI/Bedrock do, and no API to discover this without spending
    /// a real request, so it must be supplied explicitly.
    /// </summary>
    uint Dimension,
    /// <summary>
    /// <c>search_document</c>, <c>search_query</c>, <c>classification</c>, or
    /// <c>clustering</c>; required by Cohere's v3 embedding models. Defaults to
    /// <c>search_document</c> when computing source embeddings and <c>search_query</c> when
    /// computing query embeddings.
    /// </summary>
    string? InputType = null,
    /// <summary>Overrides the default <c>https://api.cohere.com</c> base URL.</summary>
    string? ApiBase = null
)
{
    internal Interop.CohereEmbeddingConfig ToInterop() => new(ApiKey, Model, Dimension, InputType, ApiBase);
}

/// <summary>
/// Configuration for <see cref="EmbeddingRegistry.RegisterGemini"/>. Calls the Google Gemini
/// embeddings API (<c>https://ai.google.dev/gemini-api/docs/embeddings</c>) directly -- there
/// is no Rust implementation of it in the <c>lancedb</c> crate.
/// </summary>
public sealed record GeminiEmbeddingConfig(
    string ApiKey,
    /// <summary>
    /// e.g. <c>"text-embedding-004"</c> or <c>"gemini-embedding-001"</c>, with or without the
    /// <c>models/</c> prefix Gemini's API itself uses.
    /// </summary>
    string Model,
    /// <summary>
    /// Output vector dimension for <see cref="Model"/> (768 for <c>text-embedding-004</c>;
    /// <c>gemini-embedding-001</c> defaults to 3072 but supports smaller values via
    /// <c>output_dimensionality</c>, passed through as this field). Gemini has no small fixed
    /// model enum the way OpenAI/Bedrock do, so it must be supplied explicitly.
    /// </summary>
    uint Dimension,
    /// <summary>
    /// <c>RETRIEVAL_DOCUMENT</c>, <c>RETRIEVAL_QUERY</c>, <c>SEMANTIC_SIMILARITY</c>,
    /// <c>CLASSIFICATION</c>, <c>CLUSTERING</c>, <c>QUESTION_ANSWERING</c>,
    /// <c>FACT_VERIFICATION</c>, or <c>CODE_RETRIEVAL_QUERY</c>. Defaults to
    /// <c>RETRIEVAL_DOCUMENT</c> when computing source embeddings and <c>RETRIEVAL_QUERY</c>
    /// when computing query embeddings.
    /// </summary>
    string? TaskType = null,
    /// <summary>Overrides the default <c>https://generativelanguage.googleapis.com</c> base URL.</summary>
    string? ApiBase = null
)
{
    internal Interop.GeminiEmbeddingConfig ToInterop() => new(ApiKey, Model, Dimension, TaskType, ApiBase);
}

/// <summary>
/// Configuration for <see cref="EmbeddingRegistry.RegisterIbmWatsonx"/>. Calls the IBM
/// watsonx.ai text embeddings API (<c>https://cloud.ibm.com/apidocs/watsonx-ai#text-embeddings</c>)
/// directly -- there is no Rust implementation of it in the <c>lancedb</c> crate.
///
/// <see cref="ApiKey"/> is an IBM Cloud API key, exchanged for a short-lived IAM bearer token
/// before every embedding call (no caching in this first pass -- an embedding call happens at
/// most once per <see cref="Table.AddAsync"/> batch, not per row, so this is one extra HTTP
/// round trip per batch rather than per row).
/// </summary>
public sealed record IbmWatsonxEmbeddingConfig(
    string ApiKey,
    /// <summary>
    /// e.g. <c>"ibm/slate-125m-english-rtrvr-v2"</c>. See
    /// <c>https://cloud.ibm.com/apidocs/watsonx-ai#text-embeddings</c> for the full model list.
    /// </summary>
    string ModelId,
    /// <summary>
    /// Output vector dimension for <see cref="ModelId"/> (768 for the <c>slate</c> models).
    /// watsonx.ai has no small fixed model enum the way OpenAI/Bedrock do, so it must be
    /// supplied explicitly.
    /// </summary>
    uint Dimension,
    string ProjectId,
    /// <summary>
    /// Overrides the default <c>https://us-south.ml.cloud.ibm.com</c> watsonx.ai service URL --
    /// pick the one matching your project's region.
    /// </summary>
    string? Url = null,
    /// <summary>Overrides the default <c>https://iam.cloud.ibm.com/identity/token</c> IAM token endpoint.</summary>
    string? IamUrl = null
)
{
    internal Interop.IbmWatsonxEmbeddingConfig ToInterop() =>
        new(ApiKey, ModelId, Dimension, ProjectId, Url, IamUrl);
}
