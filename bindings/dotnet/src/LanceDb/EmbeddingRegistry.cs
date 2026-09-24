using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// A registry of named <see cref="EmbeddingFunction"/>s.
///
/// Created empty with the parameterless constructor, or fetched from an existing connection or
/// table with <see cref="Connection.EmbeddingRegistry"/> / <see cref="Table.EmbeddingRegistry"/>
/// (which share the same underlying registry as that connection/table, so registering a function
/// through either handle makes it visible to the other).
///
/// The registry lives only in this process's memory: it is not persisted with the database, so
/// a table with an embedding column can only accept new writes (<see cref="Table.AddAsync"/>)
/// from a connection whose registry has a same-named function registered again.
/// </summary>
public sealed class EmbeddingRegistry : IDisposable
{
    private readonly Interop.EmbeddingRegistry _inner;

    internal EmbeddingRegistry(Interop.EmbeddingRegistry inner)
    {
        _inner = inner;
    }

    /// <summary>Creates a new, empty, in-memory embedding registry.</summary>
    public EmbeddingRegistry()
        : this(new Interop.EmbeddingRegistry()) { }

    /// <summary>Returns the names of every currently registered embedding function.</summary>
    public string[] Functions() => _inner.Functions();

    /// <summary>
    /// Registers <paramref name="function"/> under <paramref name="name"/>, replacing any
    /// function already registered under that name.
    /// </summary>
    public void Register(string name, EmbeddingFunction function) =>
        Guard.Run(() => _inner.Register(name, new EmbeddingFunctionAdapter(function)));

    /// <summary>
    /// Registers a built-in OpenAI embedding function under <paramref name="name"/>, replacing
    /// any function already registered under that name. See <c>lancedb::embeddings::openai</c>.
    /// </summary>
    public void RegisterOpenai(string name, OpenAiEmbeddingConfig config) =>
        Guard.Run(() => _inner.RegisterOpenai(name, config.ToInterop()));

    /// <summary>
    /// Registers a built-in AWS Bedrock embedding function under <paramref name="name"/>,
    /// replacing any function already registered under that name. See
    /// <c>lancedb::embeddings::bedrock</c>.
    /// </summary>
    public Task RegisterBedrockAsync(string name, BedrockEmbeddingConfig config) =>
        Guard.RunAsync(() => _inner.RegisterBedrock(name, config.ToInterop()));

    /// <summary>
    /// Registers a built-in local sentence-transformers embedding function under
    /// <paramref name="name"/>, replacing any function already registered under that name. See
    /// <c>lancedb::embeddings::sentence_transformers</c>.
    ///
    /// Blocks the calling thread while the model is downloaded (on first use; cached
    /// afterwards) and loaded.
    /// </summary>
    public void RegisterSentenceTransformers(string name, SentenceTransformersConfig config) =>
        Guard.Run(() => _inner.RegisterSentenceTransformers(name, config.ToInterop()));

    /// <summary>
    /// Registers a Cohere embedding function under <paramref name="name"/>, replacing any
    /// function already registered under that name. Unlike
    /// <see cref="RegisterOpenai"/>/<see cref="RegisterBedrockAsync"/>/
    /// <see cref="RegisterSentenceTransformers"/>, this calls Cohere's API directly -- there is
    /// no Rust implementation of it in the <c>lancedb</c> crate.
    /// </summary>
    public void RegisterCohere(string name, CohereEmbeddingConfig config) =>
        Guard.Run(() => _inner.RegisterCohere(name, config.ToInterop()));

    /// <summary>
    /// Registers a Google Gemini embedding function under <paramref name="name"/>, replacing
    /// any function already registered under that name. Calls the Gemini API directly -- there
    /// is no Rust implementation of it in the <c>lancedb</c> crate.
    /// </summary>
    public void RegisterGemini(string name, GeminiEmbeddingConfig config) =>
        Guard.Run(() => _inner.RegisterGemini(name, config.ToInterop()));

    /// <summary>
    /// Registers an IBM watsonx.ai embedding function under <paramref name="name"/>, replacing
    /// any function already registered under that name. Calls the watsonx.ai API directly --
    /// there is no Rust implementation of it in the <c>lancedb</c> crate.
    /// </summary>
    public void RegisterIbmWatsonx(string name, IbmWatsonxEmbeddingConfig config) =>
        Guard.Run(() => _inner.RegisterIbmWatsonx(name, config.ToInterop()));

    internal Interop.EmbeddingRegistry ToInterop() => _inner;

    /// <inheritdoc/>
    public void Dispose() => _inner.Dispose();
}
