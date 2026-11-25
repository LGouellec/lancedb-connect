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
    string? Region = "us-east-1",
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
public sealed record QueryOptions(
    string? Filter = null,
    string[]? SelectColumns = null,
    uint? Limit = null,
    /// <summary>
    /// MemWAL read routing. <c>null</c> reads through the LSM tiers when the table has an LSM
    /// write spec (so un-compacted upserts are visible); <c>true</c> requires a spec; <c>false</c>
    /// reads the base table only.
    /// </summary>
    bool? UseRte = null
)
{
    internal Interop.QueryOptions ToInterop() => new(Filter, SelectColumns, Limit, UseRte);
}

/// <summary>Options for <see cref="Table.VectorSearchWithOptionsAsync"/>.</summary>
public sealed record VectorQueryOptions(
    string? Filter = null,
    string[]? SelectColumns = null,
    uint? Limit = null,
    string? Column = null,
    uint? Nprobes = null,
    uint? RefineFactor = null,
    DistanceType? DistanceType = null,
    /// <summary>
    /// MemWAL read routing. <c>null</c> reads through the LSM tiers when the table has an LSM
    /// write spec (so un-compacted upserts are visible); <c>true</c> requires a spec; <c>false</c>
    /// reads the base table only.
    /// </summary>
    bool? UseRte = null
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
            this.DistanceType?.ToInterop(),
            UseRte
        );
}

/// <summary>Options for <see cref="Table.FullTextSearchWithOptionsAsync"/>.</summary>
public sealed record FullTextSearchOptions(
    /// <summary>Columns to search. When null, every column with an FTS index is searched.</summary>
    string[]? Columns = null,
    string? Filter = null,
    string[]? SelectColumns = null,
    uint? Limit = null,
    /// <summary>
    /// MemWAL read routing. <c>null</c> reads through the LSM tiers when the table has an LSM
    /// write spec (so un-compacted upserts are visible); <c>true</c> requires a spec; <c>false</c>
    /// reads the base table only.
    /// </summary>
    bool? UseRte = null
)
{
    internal Interop.FullTextSearchOptions ToInterop() => new(Columns, Filter, SelectColumns, Limit, UseRte);
}

/// <summary>How <see cref="Table.HybridSearchAsync"/> normalizes each sub-query's scores before reranking.</summary>
public enum NormalizeMethod
{
    /// <summary>Min-max normalize the raw distances/scores into <c>[0, 1]</c>.</summary>
    Score,
    /// <summary>Replace the distances/scores with their ranks, then normalize those into <c>[0, 1]</c>.</summary>
    Rank,
}

internal static class NormalizeMethodExtensions
{
    public static Interop.NormalizeMethod ToInterop(this NormalizeMethod value) =>
        value switch
        {
            NormalizeMethod.Score => Interop.NormalizeMethod.Score,
            NormalizeMethod.Rank => Interop.NormalizeMethod.Rank,
            _ => throw new LanceDbException($"Unsupported NormalizeMethod: {value}"),
        };
}

/// <summary>Options for <see cref="Table.HybridSearchAsync"/>.</summary>
public sealed record HybridQueryOptions(
    /// <summary>
    /// Reranker combining the vector and full-text results. Defaults to <see cref="Reranker.Rrf"/>
    /// with <c>k = 60</c> when null.
    /// </summary>
    Reranker? Reranker = null,
    /// <summary>Defaults to <see cref="NormalizeMethod.Score"/> when null.</summary>
    NormalizeMethod? Normalize = null,
    /// <summary>Columns the full-text sub-query searches. When null, every column with an FTS index is searched.</summary>
    string[]? FtsColumns = null,
    /// <summary>SQL filter applied to both sub-queries.</summary>
    string? Filter = null,
    /// <summary>Columns to project. A <see cref="Reranker.Cohere"/> reranker's text column must be included.</summary>
    string[]? SelectColumns = null,
    /// <summary>Maximum number of rows each sub-query fetches and the reranked result keeps (default 10).</summary>
    uint? Limit = null,
    /// <summary>The vector column to search. Required when a table has more than one vector column.</summary>
    string? Column = null,
    uint? Nprobes = null,
    uint? RefineFactor = null,
    DistanceType? DistanceType = null,
    /// <summary>
    /// MemWAL read routing. <c>null</c> reads through the LSM tiers when the table has an LSM
    /// write spec (so un-compacted upserts are visible); <c>true</c> requires a spec; <c>false</c>
    /// reads the base table only.
    /// </summary>
    bool? UseRte = null
)
{
    internal Interop.HybridQueryOptions ToInterop() =>
        new(
            this.Reranker?.ToInterop(),
            Normalize?.ToInterop(),
            FtsColumns,
            Filter,
            SelectColumns,
            Limit,
            Column,
            Nprobes,
            RefineFactor,
            this.DistanceType?.ToInterop(),
            UseRte
        );
}
