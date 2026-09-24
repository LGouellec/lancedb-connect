using LanceDb;

namespace LanceDbUnitTests;

/// <summary>
/// Exercises the built-in embedding function providers backported from `lancedb::embeddings`
/// (OpenAI, Bedrock, sentence-transformers) -- registration and the resulting table schema
/// shape, without ever calling out to a real provider: constructing these functions performs
/// no network I/O, only computing embeddings does (which none of these tests trigger for
/// OpenAI/Bedrock, since that would require real credentials).
/// </summary>
public class LanceDbEmbeddingProvidersTest
{
    [Test]
    public async Task RegisterOpenaiAndCreateTableWithMatchingDimension()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using (var registry = connection.EmbeddingRegistry())
        {
            registry.RegisterOpenai(
                "openai-large",
                new OpenAiEmbeddingConfig("fake-api-key", OpenAiEmbeddingModel.TextEmbedding3Large)
            );
            Assert.That(registry.Functions(), Is.EqualTo(new[] { "openai-large" }));
        }

        var schema = new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("text", new DataType.Utf8(), Nullable: false),
        };
        var embeddings = new[] { new EmbeddingColumn("text", "text_embedding", "openai-large") };

        using var table = await connection.CreateEmptyTableWithEmbeddingsAsync(
            TestSupport.UniqueName("items"),
            schema,
            embeddings
        );

        var embeddingField = (await table.SchemaAsync()).Single(f => f.Name == "text_embedding");
        Assert.That(((DataType.Vector)embeddingField.DataType).Dimension, Is.EqualTo(3072U));
    }

    [Test]
    public async Task RegisterBedrockWithExplicitCredentialsAndCreateTableWithMatchingDimension()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using (var registry = connection.EmbeddingRegistry())
        {
            // Explicit region + static credentials so the AWS config loader needs no network
            // access (no IMDS/env/SSO probing) to resolve -- registration builds the client but
            // never calls Bedrock.
            var config = new BedrockEmbeddingConfig(
                BedrockEmbeddingModel.CohereLarge,
                Region: "us-east-1",
                AccessKeyId: "fake-access-key",
                SecretAccessKey: "fake-secret-key"
            );
            await registry.RegisterBedrockAsync("bedrock-cohere", config);
            Assert.That(registry.Functions(), Is.EqualTo(new[] { "bedrock-cohere" }));
        }

        var schema = new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("text", new DataType.Utf8(), Nullable: false),
        };
        var embeddings = new[] { new EmbeddingColumn("text", "text_embedding", "bedrock-cohere") };

        using var table = await connection.CreateEmptyTableWithEmbeddingsAsync(
            TestSupport.UniqueName("items"),
            schema,
            embeddings
        );

        var embeddingField = (await table.SchemaAsync()).Single(f => f.Name == "text_embedding");
        Assert.That(((DataType.Vector)embeddingField.DataType).Dimension, Is.EqualTo(1024U));
    }

    [Test]
    public async Task RegisterBedrockRejectsSessionTokenWithoutStaticCredentials()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var registry = connection.EmbeddingRegistry();

        var config = new BedrockEmbeddingConfig(
            BedrockEmbeddingModel.TitanEmbedding,
            Region: "us-east-1",
            SessionToken: "session-token-only"
        );
        Assert.ThrowsAsync<LanceDbException>(() => registry.RegisterBedrockAsync("bad", config));
    }

    [Test]
    public async Task RegisterCohereAndCreateTableWithMatchingDimension()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using (var registry = connection.EmbeddingRegistry())
        {
            registry.RegisterCohere(
                "cohere-english",
                new CohereEmbeddingConfig("fake-api-key", "embed-english-v3.0", 1024)
            );
            Assert.That(registry.Functions(), Is.EqualTo(new[] { "cohere-english" }));
        }

        var schema = new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("text", new DataType.Utf8(), Nullable: false),
        };
        var embeddings = new[] { new EmbeddingColumn("text", "text_embedding", "cohere-english") };

        using var table = await connection.CreateEmptyTableWithEmbeddingsAsync(
            TestSupport.UniqueName("items"),
            schema,
            embeddings
        );

        var embeddingField = (await table.SchemaAsync()).Single(f => f.Name == "text_embedding");
        Assert.That(((DataType.Vector)embeddingField.DataType).Dimension, Is.EqualTo(1024U));
    }

    [Test]
    public void RegisterCohereRejectsZeroDimension()
    {
        using var registry = new EmbeddingRegistry();
        Assert.Throws<LanceDbException>(
            () => registry.RegisterCohere("bad", new CohereEmbeddingConfig("k", "m", 0))
        );
    }

    [Test]
    public async Task RegisterGeminiAndCreateTableWithMatchingDimension()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using (var registry = connection.EmbeddingRegistry())
        {
            registry.RegisterGemini(
                "gemini-text",
                new GeminiEmbeddingConfig("fake-api-key", "text-embedding-004", 768)
            );
            Assert.That(registry.Functions(), Is.EqualTo(new[] { "gemini-text" }));
        }

        var schema = new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("text", new DataType.Utf8(), Nullable: false),
        };
        var embeddings = new[] { new EmbeddingColumn("text", "text_embedding", "gemini-text") };

        using var table = await connection.CreateEmptyTableWithEmbeddingsAsync(
            TestSupport.UniqueName("items"),
            schema,
            embeddings
        );

        var embeddingField = (await table.SchemaAsync()).Single(f => f.Name == "text_embedding");
        Assert.That(((DataType.Vector)embeddingField.DataType).Dimension, Is.EqualTo(768U));
    }

    [Test]
    public async Task RegisterIbmWatsonxAndCreateTableWithMatchingDimension()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using (var registry = connection.EmbeddingRegistry())
        {
            registry.RegisterIbmWatsonx(
                "watsonx-slate",
                new IbmWatsonxEmbeddingConfig(
                    "fake-api-key",
                    "ibm/slate-125m-english-rtrvr-v2",
                    768,
                    "fake-project-id"
                )
            );
            Assert.That(registry.Functions(), Is.EqualTo(new[] { "watsonx-slate" }));
        }

        var schema = new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("text", new DataType.Utf8(), Nullable: false),
        };
        var embeddings = new[] { new EmbeddingColumn("text", "text_embedding", "watsonx-slate") };

        using var table = await connection.CreateEmptyTableWithEmbeddingsAsync(
            TestSupport.UniqueName("items"),
            schema,
            embeddings
        );

        var embeddingField = (await table.SchemaAsync()).Single(f => f.Name == "text_embedding");
        Assert.That(((DataType.Vector)embeddingField.DataType).Dimension, Is.EqualTo(768U));
    }

    /// <summary>
    /// Downloads and runs a real local sentence-transformers model from HuggingFace Hub --
    /// opt-in only, since it needs network access and can take a while on first run (cached
    /// afterwards by `hf-hub`). Enable with the <c>LANCEDB_TEST_SENTENCE_TRANSFORMERS=true</c>
    /// environment variable.
    /// </summary>
    [Test]
    public async Task RegisterSentenceTransformersDownloadsAndRunsARealModel()
    {
        if (Environment.GetEnvironmentVariable("LANCEDB_TEST_SENTENCE_TRANSFORMERS") != "true")
        {
            Assert.Ignore(
                "set LANCEDB_TEST_SENTENCE_TRANSFORMERS=true to run (downloads a real model from HuggingFace)"
            );
        }

        using var connection = await TestSupport.OpenConnectionAsync();
        using (var registry = connection.EmbeddingRegistry())
        {
            registry.RegisterSentenceTransformers("minilm", new SentenceTransformersConfig());
            Assert.That(registry.Functions(), Is.EqualTo(new[] { "minilm" }));
        }

        var schema = new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("text", new DataType.Utf8(), Nullable: false),
        };
        var embeddings = new[] { new EmbeddingColumn("text", "text_embedding", "minilm") };

        using var table = await connection.CreateTableWithEmbeddingsAsync(
            TestSupport.UniqueName("items"),
            schema,
            new[] { """{"id": 1, "text": "hello world"}""" },
            embeddings
        );

        Assert.That(await table.CountRowsAsync(), Is.EqualTo(1UL));

        var rows = await table.QueryAsync();
        Assert.That(rows, Has.Length.EqualTo(1));
        Assert.That(rows[0], Does.Contain("\"text_embedding\":["));
    }
}
