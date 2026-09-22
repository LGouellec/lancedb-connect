using LanceDb;

var dbPath = Path.Combine(AppContext.BaseDirectory, "lancedb-data");
Console.WriteLine($"Opening local LanceDB at {dbPath}");

var schema = new[]
{
    new SchemaField("id", new DataType.Int64(), Nullable: false),
    new SchemaField("title", new DataType.Utf8(), Nullable: false),
    new SchemaField("vector", new DataType.Vector(4), Nullable: false),
};

var rows = new[]
{
    """{"id": 1, "title": "first item", "vector": [0.1, 0.2, 0.3, 0.4]}""",
    """{"id": 2, "title": "second item", "vector": [0.2, 0.1, 0.4, 0.3]}""",
    """{"id": 3, "title": "third item", "vector": [0.9, 0.8, 0.7, 0.6]}""",
};

using var connection = await Connection.ConnectAsync(dbPath);
using var table = await connection.CreateTableAsync("items", schema, rows);

var count = await table.CountRowsAsync();
Console.WriteLine($"Inserted {count} rows into table '{table.Name}'");

Console.WriteLine("All rows:");
foreach (var row in await table.QueryAsync())
{
    Console.WriteLine($"  {row}");
}

Console.WriteLine("Nearest to [0.1, 0.2, 0.3, 0.4]:");
var nearest = await table.VectorSearchAsync(new[] { 0.1f, 0.2f, 0.3f, 0.4f });
foreach (var row in nearest)
{
    Console.WriteLine($"  {row}");
}

Console.WriteLine($"Done. Database files are under {dbPath}");
