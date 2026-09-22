using LanceDb;

namespace LanceDbUnitTests;

public class LanceDbTableTest
{
    private static readonly string[] SeedRows =
    {
        """{"id": 1, "vector": [1.0, 1.0, 1.0, 1.0]}""",
        """{"id": 2, "vector": [2.0, 2.0, 2.0, 2.0]}""",
        """{"id": 3, "vector": [3.0, 3.0, 3.0, 3.0]}""",
    };

    [Test]
    public async Task CreateTableWithInitialRowsAndCountThem()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await connection.CreateTableAsync(
            TestSupport.UniqueName("items"),
            TestSupport.IdAndVectorSchema(4),
            SeedRows
        );

        Assert.That(await table.CountRowsAsync(), Is.EqualTo(3UL));
    }

    [Test]
    public async Task AddQueryAndDeleteRows()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await connection.CreateTableAsync(
            TestSupport.UniqueName("items"),
            TestSupport.IdAndVectorSchema(4),
            SeedRows
        );

        var added = await table.AddAsync(new[] { """{"id": 4, "vector": [4.0, 4.0, 4.0, 4.0]}""" });
        Assert.That(added.Version, Is.GreaterThan(0UL));
        Assert.That(await table.CountRowsAsync(), Is.EqualTo(4UL));

        Assert.That(await table.QueryAsync(), Has.Length.EqualTo(4));

        var filtered = await table.QueryWithOptionsAsync(new QueryOptions(Filter: "id > 2"));
        Assert.That(filtered, Has.Length.EqualTo(2));

        var deleted = await table.DeleteAsync("id = 4");
        Assert.That(deleted.NumDeletedRows, Is.EqualTo(1UL));
        Assert.That(await table.CountRowsAsync(), Is.EqualTo(3UL));
    }

    [Test]
    public async Task VectorSearchReturnsNearestNeighborFirst()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await connection.CreateTableAsync(
            TestSupport.UniqueName("items"),
            TestSupport.IdAndVectorSchema(4),
            SeedRows
        );

        var nearest = await table.VectorSearchAsync(new[] { 1.0f, 1.0f, 1.0f, 1.0f });
        Assert.That(nearest, Is.Not.Empty);
        Assert.That(nearest[0], Does.Contain("\"id\":1"), $"expected the exact match to rank first: {string.Join(", ", nearest)}");
    }

    [Test]
    public async Task CreateAndListAndDropIndex()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await connection.CreateTableAsync(
            TestSupport.UniqueName("items"),
            TestSupport.IdAndVectorSchema(4),
            SeedRows
        );

        await table.CreateIndexAsync(new[] { "id" }, new IndexSpec.BTree());

        var indices = await table.ListIndicesAsync();
        Assert.That(indices, Has.Length.EqualTo(1));

        await table.DropIndexAsync(indices[0].Name);
        Assert.That(await table.ListIndicesAsync(), Is.Empty);
    }

    [Test]
    public async Task UpdateSetsColumnValues()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await connection.CreateTableAsync(
            TestSupport.UniqueName("items"),
            TestSupport.IdAndVectorSchema(4),
            SeedRows
        );

        var updated = await table.UpdateWithOptionsAsync(
            new[] { new ColumnUpdate("id", "100") },
            new UpdateOptions(Filter: "id = 1")
        );
        Assert.That(updated.RowsUpdated, Is.EqualTo(1UL));

        var rows = await table.QueryWithOptionsAsync(new QueryOptions(Filter: "id = 100"));
        Assert.That(rows, Has.Length.EqualTo(1));
    }
}
