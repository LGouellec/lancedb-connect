using LanceDb;

namespace LanceDbUnitTests;

public class LanceDbEmbeddingTest
{
    /// <summary>Deterministic fake embedding: [text.Length, first char code point (0 if empty)].</summary>
    private sealed class FakeEmbeddingFunction : EmbeddingFunction
    {
        public uint Dimension() => 2;

        public float[][] ComputeSourceEmbeddings(string[] inputs) =>
            inputs.Select(Embed).ToArray();

        public float[] ComputeQueryEmbeddings(string query) => Embed(query);

        private static float[] Embed(string text) =>
            new[] { (float)text.Length, text.Length == 0 ? 0f : (float)text[0] };
    }

    [Test]
    public async Task CreateTableWithEmbeddingsComputesVectorColumn()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using (var registry = connection.EmbeddingRegistry())
        {
            registry.Register("fake", new FakeEmbeddingFunction());
        }

        var schema = new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("text", new DataType.Utf8(), Nullable: false),
        };
        var rows = new[] { """{"id": 1, "text": "hi"}""", """{"id": 2, "text": "world"}""" };
        var embeddings = new[] { new EmbeddingColumn("text", "text_embedding", "fake") };

        using var table = await connection.CreateTableWithEmbeddingsAsync(
            TestSupport.UniqueName("items"),
            schema,
            rows,
            embeddings
        );

        Assert.That(await table.CountRowsAsync(), Is.EqualTo(2UL));

        var tableSchema = await table.SchemaAsync();
        var embeddingField = tableSchema.Single(f => f.Name == "text_embedding");
        Assert.That(embeddingField.DataType, Is.InstanceOf<DataType.Vector>());
        Assert.That(((DataType.Vector)embeddingField.DataType).Dimension, Is.EqualTo(2U));

        var queried = await table.QueryWithOptionsAsync(new QueryOptions(Filter: "id = 1"));
        Assert.That(queried, Has.Length.EqualTo(1));
        Assert.That(queried[0], Does.Contain("\"text_embedding\":[2.0,104.0]"));
    }

    [Test]
    public async Task AddAfterCreateRecomputesEmbeddingFromTheSameRegistry()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using (var registry = connection.EmbeddingRegistry())
        {
            registry.Register("fake", new FakeEmbeddingFunction());
        }

        var schema = new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("text", new DataType.Utf8(), Nullable: false),
        };
        var embeddings = new[] { new EmbeddingColumn("text", "text_embedding", "fake") };

        using var table = await connection.CreateEmptyTableWithEmbeddingsAsync(
            TestSupport.UniqueName("items"),
            schema,
            embeddings
        );

        await table.AddAsync(new[] { """{"id": 1, "text": "abc"}""" });
        Assert.That(await table.CountRowsAsync(), Is.EqualTo(1UL));

        var queried = await table.QueryAsync();
        Assert.That(queried, Has.Length.EqualTo(1));
        Assert.That(queried[0], Does.Contain("\"text_embedding\":[3.0,97.0]"));
    }

    [Test]
    public async Task CreateTableWithUnknownEmbeddingNameFails()
    {
        using var connection = await TestSupport.OpenConnectionAsync();

        var schema = new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("text", new DataType.Utf8(), Nullable: false),
        };
        var embeddings = new[] { new EmbeddingColumn("text", "text_embedding", "nonexistent") };

        Assert.ThrowsAsync<LanceDbException>(
            () =>
                connection.CreateTableWithEmbeddingsAsync(
                    TestSupport.UniqueName("items"),
                    schema,
                    new[] { """{"id": 1, "text": "hi"}""" },
                    embeddings
                )
        );
    }

    [Test]
    public async Task RegistryIsSharedBetweenConnectionAndTableHandles()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using (var registry = connection.EmbeddingRegistry())
        {
            registry.Register("fake", new FakeEmbeddingFunction());
        }

        var schema = new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("text", new DataType.Utf8(), Nullable: false),
        };
        var embeddings = new[] { new EmbeddingColumn("text", "text_embedding", "fake") };

        using var table = await connection.CreateEmptyTableWithEmbeddingsAsync(
            TestSupport.UniqueName("items"),
            schema,
            embeddings
        );

        using var fromTable = table.EmbeddingRegistry();
        Assert.That(fromTable.Functions(), Is.EqualTo(new[] { "fake" }));
    }
}
