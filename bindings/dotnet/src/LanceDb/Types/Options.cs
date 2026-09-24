using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>Whether <see cref="Table.AddWithOptionsAsync"/> appends to or replaces a table's contents.</summary>
public enum AddMode
{
    Append,
    Overwrite,
}

internal static class AddModeExtensions
{
    public static Interop.AddMode ToInterop(this AddMode value) =>
        value switch
        {
            AddMode.Append => Interop.AddMode.Append,
            AddMode.Overwrite => Interop.AddMode.Overwrite,
            _ => throw new LanceDbException($"Unsupported AddMode: {value}"),
        };
}

/// <summary>Options for <see cref="Table.AddWithOptionsAsync"/>.</summary>
public sealed record AddOptions(AddMode Mode = AddMode.Append)
{
    internal Interop.AddOptions ToInterop() => new(Mode.ToInterop());
}

/// <summary>Metadata returned by <see cref="Table.AddAsync"/> and <see cref="Table.AddWithOptionsAsync"/>.</summary>
public sealed record AddResult(ulong Version)
{
    internal static AddResult FromInterop(Interop.AddResult interop) => new(interop.Version);
}

/// <summary>
/// One <c>SET column = expression</c> clause for <see cref="Table.UpdateAsync"/> and
/// <see cref="Table.UpdateWithOptionsAsync"/>.
/// </summary>
public sealed record ColumnUpdate(string Column, string Expression)
{
    internal Interop.ColumnUpdate ToInterop() => new(Column, Expression);
}

/// <summary>Options for <see cref="Table.UpdateWithOptionsAsync"/>.</summary>
public sealed record UpdateOptions(string? Filter = null)
{
    internal Interop.UpdateOptions ToInterop() => new(Filter);
}

/// <summary>Metadata returned by <see cref="Table.UpdateAsync"/> and <see cref="Table.UpdateWithOptionsAsync"/>.</summary>
public sealed record UpdateResult(ulong RowsUpdated, ulong Version)
{
    internal static UpdateResult FromInterop(Interop.UpdateResult interop) =>
        new(interop.RowsUpdated, interop.Version);
}

/// <summary>Metadata returned by <see cref="Table.DeleteAsync"/>.</summary>
public sealed record DeleteResult(ulong NumDeletedRows, ulong Version)
{
    internal static DeleteResult FromInterop(Interop.DeleteResult interop) =>
        new(interop.NumDeletedRows, interop.Version);
}

/// <summary>Options for <see cref="Table.CreateIndexWithOptionsAsync"/>.</summary>
public sealed record CreateIndexOptions(string? Name = null, bool Replace = false, bool Train = true)
{
    internal Interop.CreateIndexOptions ToInterop() => new(Name, Replace, Train);
}

/// <summary>Summary of one index, as returned by <see cref="Table.ListIndicesAsync"/>.</summary>
public sealed record IndexInfo(string Name, string[] Columns, string IndexType)
{
    internal static IndexInfo FromInterop(Interop.IndexInfo interop) =>
        new(interop.Name, interop.Columns, interop.IndexType);
}

/// <summary>Options for <see cref="Connection.OpenTableWithOptionsAsync"/>.</summary>
public sealed record OpenTableOptions(uint? IndexCacheSize = null)
{
    internal Interop.OpenTableOptions ToInterop() => new(IndexCacheSize);
}

/// <summary>Options for <see cref="Connection.ConnectWithOptionsAsync"/>.</summary>
public sealed record ConnectOptions(
    /// <summary>API key for LanceDB Cloud/Enterprise connections.</summary>
    string? ApiKey = null,
    /// <summary>Region for LanceDB Cloud/Enterprise connections.</summary>
    string? Region = null,
    /// <summary>Overrides the LanceDB Cloud/Enterprise REST host. Ignored for other URIs.</summary>
    string? HostOverride = null,
    /// <summary>Overrides the LanceDB Cloud/Enterprise SQL service host. Ignored for other URIs.</summary>
    string? SqlHostOverride = null,
    /// <summary>Storage backend options (e.g. S3/GCS/Azure credentials), passed through to the
    /// underlying object store.</summary>
    Dictionary<string, string>? StorageOptions = null,
    /// <summary>Additional properties passed through to the equivalent namespace client.</summary>
    Dictionary<string, string>? NamespaceClientProperties = null,
    /// <summary>Enables manifest-backed directory namespace mode for local native connections.</summary>
    bool ManifestEnabled = false,
    /// <summary>
    /// How often to check for updates from other processes, in milliseconds. When absent, read
    /// consistency is not checked (the default, and fastest for reads). <c>0</c> checks on every
    /// read (strongest consistency); a positive value is an eventual-consistency compromise.
    /// </summary>
    ulong? ReadConsistencyIntervalMillis = null,
    /// <summary>HTTP client configuration for LanceDB Cloud/Enterprise connections.</summary>
    ClientConfig? ClientConfig = null,
    /// <summary>OAuth configuration for LanceDB Cloud/Enterprise connections. Cannot be combined
    /// with <see cref="ApiKey"/>.</summary>
    OAuthConfig? OAuthConfig = null,
    /// <summary>
    /// A custom <see cref="EmbeddingRegistry"/> to use for this connection, e.g. one already
    /// populated with functions registered via <see cref="EmbeddingRegistry.Register"/>. When
    /// absent, the connection gets a fresh, empty registry -- reachable afterwards via
    /// <see cref="Connection.EmbeddingRegistry"/>.
    /// </summary>
    EmbeddingRegistry? EmbeddingRegistry = null
)
{
    internal Interop.ConnectOptions ToInterop() =>
        new(
            ApiKey,
            Region,
            HostOverride,
            SqlHostOverride,
            StorageOptions ?? new(),
            NamespaceClientProperties ?? new(),
            ManifestEnabled,
            ReadConsistencyIntervalMillis,
            this.ClientConfig?.ToInterop(),
            this.OAuthConfig?.ToInterop(),
            this.EmbeddingRegistry?.ToInterop()
        );
}

/// <summary>Options for <see cref="Table.QueryWithOptionsAsync"/>.</summary>
public sealed record QueryOptions(string? Filter = null, string[]? SelectColumns = null, uint? Limit = null)
{
    internal Interop.QueryOptions ToInterop() => new(Filter, SelectColumns, Limit);
}

/// <summary>Options for <see cref="Table.VectorSearchWithOptionsAsync"/>.</summary>
public sealed record VectorQueryOptions(
    string? Filter = null,
    string[]? SelectColumns = null,
    uint? Limit = null,
    string? Column = null,
    uint? Nprobes = null,
    uint? RefineFactor = null,
    DistanceType? DistanceType = null
)
{
    internal Interop.VectorQueryOptions ToInterop() =>
        new(
            Filter,
            SelectColumns,
            Limit,
            Column,
            Nprobes,
            RefineFactor,
            this.DistanceType?.ToInterop()
        );
}
