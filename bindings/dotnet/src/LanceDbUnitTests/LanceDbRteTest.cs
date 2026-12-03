using LanceDb;

namespace LanceDbUnitTests;

public class LanceDbRteTest
{
    private static SchemaField[] IdAndNameSchema() =>
        new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("name", new DataType.Utf8(), Nullable: true),
        };

    [Test]
    public async Task MergeInsertUpsertReportsInsertAndUpdateCounts()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await connection.CreateTableAsync(
            TestSupport.UniqueName("items"),
            IdAndNameSchema(),
            new[] { """{"id": 1, "name": "a"}""" }
        );

        var result = await table.MergeInsertAsync(
            new[] { """{"id": 1, "name": "a2"}""", """{"id": 2, "name": "b"}""" },
            MergeInsertOptions.Upsert("id")
        );

        Assert.That(result.NumInsertedRows, Is.EqualTo(1UL));
        Assert.That(result.NumUpdatedRows, Is.EqualTo(1UL));
        Assert.That(await table.CountRowsAsync(), Is.EqualTo(2UL));
    }

    [Test]
    public async Task RteUpsertIsVisibleThroughLsmReadsBeforeCompaction()
    {
        using var connection = await TestSupport.OpenConnectionAsync();
        using var table = await connection.CreateTableAsync(
            TestSupport.UniqueName("items"),
            IdAndNameSchema(),
            new[] { """{"id": 1, "name": "a"}""" }
        );

        Assert.That(await table.GetRteSpecAsync(), Is.Null);
        await table.SetUnenforcedPrimaryKeyAsync("id");
        await table.EnableRteAsync(new RteWriteSpec(new RteSharding.Unsharded(), MaintainedIndexes: Array.Empty<string>()));

        var spec = await table.GetRteSpecAsync();
        Assert.That(spec, Is.Not.Null);
        Assert.That(spec!.Sharding, Is.InstanceOf<RteSharding.Unsharded>());

        var result = await table.MergeInsertAsync(
            new[] { """{"id": 1, "name": "a2"}""", """{"id": 2, "name": "b"}""" },
            MergeInsertOptions.Upsert()
        );
        Assert.That(result.NumRows, Is.EqualTo(2UL));

        var fresh = await table.QueryWithOptionsAsync(new QueryOptions());
        Assert.That(fresh, Has.Length.EqualTo(2));
        Assert.That(fresh, Has.Some.Contains("a2"));

        var baseOnly = await table.QueryWithOptionsAsync(new QueryOptions(UseRte: false));
        Assert.That(baseOnly, Has.Length.EqualTo(1));

        Assert.ThrowsAsync<LanceDbException>(
            () => table.MergeInsertAsync(
                new[] { """{"id": 3, "name": "c"}""" },
                MergeInsertOptions.Upsert() with { WhenMatchedUpdateAll = false }
            )
        );

        // DisableRte refuses while the RTE holds rows not yet merged into the base table
        // (merging them, CompactRte, is remote-only), so the spec stays installed.
        await table.CloseRteWritersAsync();
        Assert.ThrowsAsync<LanceDbException>(() => table.DisableRteAsync());
        Assert.That(await table.GetRteSpecAsync(), Is.Not.Null);
    }
}
