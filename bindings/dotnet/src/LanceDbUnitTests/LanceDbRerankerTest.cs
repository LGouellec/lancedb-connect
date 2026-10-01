using System.Text.Json;
using LanceDb;

namespace LanceDbUnitTests;

public class LanceDbRerankerTest
{
    // "fox" matches rows 1 and 3 in full-text search (row 3 more strongly, since it repeats the
    // term); the query vector is closest to row 2.
    private static readonly string[] SeedRows =
    {
        """{"id": 1, "text": "the quick brown fox", "vector": [1.0, 1.0, 1.0, 1.0]}""",
        """{"id": 2, "text": "a lazy dog sleeps", "vector": [2.0, 2.0, 2.0, 2.0]}""",
        """{"id": 3, "text": "a fox and another fox chase the dog", "vector": [3.0, 3.0, 3.0, 3.0]}""",
    };

    private static readonly float[] QueryVector = { 2.0f, 2.0f, 2.0f, 2.0f };

    private static async Task<Table> CreateTextTableAsync(Connection connection)
    {
        var table = await connection.CreateTableAsync(
            TestSupport.UniqueName("docs"),
            new[]
            {
                new SchemaField("id", new DataType.Int64(), Nullable: false),
                new SchemaField("text", new DataType.Utf8(), Nullable: false),
                new SchemaField("vector", new DataType.Vector(4), Nullable: false),
            },
            SeedRows
        );
        await table.CreateIndexAsync(new[] { "text" }, new IndexSpec.Fts());
        return table;
    }

    private static long[] Ids(string[] rows) =>
        rows.Select(row => JsonDocument.Parse(row).RootElement.GetProperty("id").GetInt64()).ToArray();

    [Test]
    public async Task FullTextSearchReturnsOnlyMatchingRows()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await CreateTextTableAsync(connection);

        var rows = await table.FullTextSearchAsync("fox");

        Assert.That(Ids(rows), Is.EquivalentTo(new long[] { 1, 3 }));
        Assert.That(rows[0], Does.Contain("\"_score\""));
    }

    [Test]
    public async Task HybridSearchDefaultsToRrfAndReturnsRelevanceScore()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await CreateTextTableAsync(connection);

        var rows = await table.HybridSearchAsync("fox", QueryVector);

        Assert.That(Ids(rows), Is.EquivalentTo(new long[] { 1, 2, 3 }));
        foreach (var row in rows)
        {
            var element = JsonDocument.Parse(row).RootElement;
            Assert.That(element.TryGetProperty("_relevance_score", out _), Is.True, row);
            Assert.That(element.TryGetProperty("_rowid", out _), Is.False, row);
            Assert.That(element.TryGetProperty("_distance", out _), Is.False, row);
            Assert.That(element.TryGetProperty("_score", out _), Is.False, row);
        }
    }

    [Test]
    public async Task LinearCombinationWeightSelectsWhichSubQueryWins()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await CreateTextTableAsync(connection);

        using var vectorOnly = Reranker.LinearCombination(1.0f);
        var byVector = await table.HybridSearchAsync("fox", QueryVector, new HybridQueryOptions(Reranker: vectorOnly));
        Assert.That(Ids(byVector)[0], Is.EqualTo(2L));

        using var ftsOnly = Reranker.LinearCombination(0.0f);
        var byText = await table.HybridSearchAsync("fox", QueryVector, new HybridQueryOptions(Reranker: ftsOnly));
        Assert.That(Ids(byText)[0], Is.EqualTo(3L));
    }

    private sealed class PreferLowestId : CustomReranker
    {
        public RerankCandidate[] Seen { get; private set; } = Array.Empty<RerankCandidate>();

        public float[] Rerank(string query, RerankCandidate[] candidates)
        {
            Assert.That(query, Is.EqualTo("fox"));
            Seen = candidates;
            return candidates
                .Select(c => -(float)JsonDocument.Parse(c.RowJson).RootElement.GetProperty("id").GetInt64())
                .ToArray();
        }
    }

    [Test]
    public async Task CustomRerankerScoresEveryCandidate()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await CreateTextTableAsync(connection);
        var custom = new PreferLowestId();
        using var reranker = Reranker.Custom(custom);

        var rows = await table.HybridSearchAsync("fox", QueryVector, new HybridQueryOptions(Reranker: reranker));

        Assert.That(Ids(rows), Is.EqualTo(new long[] { 1, 2, 3 }));
        Assert.That(custom.Seen, Has.Length.EqualTo(3));
        Assert.That(custom.Seen.All(c => c.VectorDistance is not null), Is.True);
        Assert.That(custom.Seen.Count(c => c.FtsScore is not null), Is.EqualTo(2));
        Assert.That(custom.Seen.All(c => !c.RowJson.Contains("_rowid")), Is.True);
    }

    private sealed class Throwing : CustomReranker
    {
        public float[] Rerank(string query, RerankCandidate[] candidates) =>
            throw new InvalidOperationException("model unavailable");
    }

    [Test]
    public async Task CustomRerankerFailureSurfacesAsLanceDbException()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await CreateTextTableAsync(connection);
        using var reranker = Reranker.Custom(new Throwing());

        var error = Assert.ThrowsAsync<LanceDbException>(
            () => table.HybridSearchAsync("fox", QueryVector, new HybridQueryOptions(Reranker: reranker))
        );
        Assert.That(error!.Message, Does.Contain("model unavailable"));
    }

    [Test]
    public void InvalidRerankerParametersAreRejected()
    {
        Assert.Throws<LanceDbException>(() => Reranker.Rrf(0.0f));
        Assert.Throws<LanceDbException>(() => Reranker.LinearCombination(1.5f));
        Assert.Throws<LanceDbException>(() => Reranker.Cohere(new CohereRerankerConfig("key", Column: " ")));
    }
}
