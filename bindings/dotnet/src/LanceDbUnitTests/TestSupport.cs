using LanceDb;

namespace LanceDbUnitTests;

internal static class TestSupport
{
    public static Task<Connection> OpenConnectionAsync() =>
        Connection.ConnectAsync(Path.Combine(Path.GetTempPath(), UniqueName("lancedb-uniffi-test")));

    public static SchemaField[] IdAndVectorSchema(uint dimension) =>
        new[]
        {
            new SchemaField("id", new DataType.Int64(), Nullable: false),
            new SchemaField("vector", new DataType.Vector(dimension), Nullable: false),
        };

    public static string UniqueName(string prefix) => $"{prefix}-{Guid.NewGuid()}";
}
