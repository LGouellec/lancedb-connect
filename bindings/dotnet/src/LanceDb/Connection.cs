using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// A connection to a LanceDB database.
///
/// Created with <see cref="ConnectAsync"/> or <see cref="ConnectWithOptionsAsync"/>.
/// </summary>
public sealed class Connection : IDisposable
{
    private readonly Interop.Connection _inner;

    private Connection(Interop.Connection inner)
    {
        _inner = inner;
    }

    /// <summary>
    /// Opens a connection to a LanceDB database at <paramref name="uri"/>.
    ///
    /// <paramref name="uri"/> may be a local directory path or a remote URI such as
    /// <c>s3://bucket/path</c>, <c>gs://bucket/path</c>, or a LanceDB Cloud/Enterprise database URI.
    /// </summary>
    public static async Task<Connection> ConnectAsync(string uri) =>
        new(await Guard.RunAsync(() => Interop.LancedbMethods.Connect(uri)));

    /// <summary>
    /// Opens a connection at <paramref name="uri"/> using custom options (API key, region, and
    /// storage backend options).
    /// </summary>
    public static async Task<Connection> ConnectWithOptionsAsync(string uri, ConnectOptions options) =>
        new(
            await Guard.RunAsync(
                () => Interop.LancedbMethods.ConnectWithOptions(uri, options.ToInterop())
            )
        );

    /// <summary>The URI this connection was opened with.</summary>
    public string Uri => _inner.Uri();

    /// <summary>Lists the names of every table in the database.</summary>
    public Task<string[]> TableNamesAsync() => Guard.RunAsync(() => _inner.TableNames());

    /// <summary>Opens an existing table.</summary>
    public async Task<Table> OpenTableAsync(string name) =>
        new(await Guard.RunAsync(() => _inner.OpenTable(name)));

    /// <summary>Opens an existing table using custom open options.</summary>
    public async Task<Table> OpenTableWithOptionsAsync(string name, OpenTableOptions options) =>
        new(await Guard.RunAsync(() => _inner.OpenTableWithOptions(name, options.ToInterop())));

    /// <summary>Creates a new, empty table with <paramref name="schema"/>.</summary>
    public async Task<Table> CreateEmptyTableAsync(string name, IReadOnlyList<SchemaField> schema) =>
        new(await Guard.RunAsync(() => _inner.CreateEmptyTable(name, ToInterop(schema))));

    /// <summary>
    /// Creates a new table with <paramref name="schema"/>, populated with <paramref name="rowsJson"/>.
    ///
    /// Each entry of <paramref name="rowsJson"/> is one row, encoded as a JSON object whose keys
    /// match <paramref name="schema"/>'s column names. Pass an empty list to create the table with
    /// no rows (equivalent to <see cref="CreateEmptyTableAsync"/>).
    /// </summary>
    public async Task<Table> CreateTableAsync(
        string name,
        IReadOnlyList<SchemaField> schema,
        IReadOnlyList<string> rowsJson
    ) =>
        new(
            await Guard.RunAsync(
                () => _inner.CreateTable(name, ToInterop(schema), rowsJson.ToArray())
            )
        );

    /// <summary>
    /// Creates a new table with <paramref name="schema"/>, populated with <paramref name="rowsJson"/>,
    /// computing one or more embedding columns from source columns as the data is written.
    ///
    /// Each entry of <paramref name="embeddings"/> names a source column in <paramref name="schema"/>
    /// and an embedding function previously registered with <see cref="EmbeddingRegistry"/> (by
    /// name); the computed vector is stored in the named destination column, which must
    /// <b>not</b> itself appear in <paramref name="schema"/> -- it is derived. Subsequent
    /// <see cref="Table.AddAsync"/> calls on the returned table recompute this column
    /// automatically from the same source column.
    /// </summary>
    public async Task<Table> CreateTableWithEmbeddingsAsync(
        string name,
        IReadOnlyList<SchemaField> schema,
        IReadOnlyList<string> rowsJson,
        IReadOnlyList<EmbeddingColumn> embeddings
    ) =>
        new(
            await Guard.RunAsync(
                () =>
                    _inner.CreateTableWithEmbeddings(
                        name,
                        ToInterop(schema),
                        rowsJson.ToArray(),
                        ToInterop(embeddings)
                    )
            )
        );

    /// <summary>
    /// Creates a new, empty table with <paramref name="schema"/>, with one or more embedding
    /// columns computed from source columns as data is later added. See
    /// <see cref="CreateTableWithEmbeddingsAsync"/> for how <paramref name="embeddings"/> is
    /// interpreted.
    /// </summary>
    public async Task<Table> CreateEmptyTableWithEmbeddingsAsync(
        string name,
        IReadOnlyList<SchemaField> schema,
        IReadOnlyList<EmbeddingColumn> embeddings
    ) =>
        new(
            await Guard.RunAsync(
                () => _inner.CreateEmptyTableWithEmbeddings(name, ToInterop(schema), ToInterop(embeddings))
            )
        );

    /// <summary>
    /// Returns this connection's embedding registry, shared with every table it opens or
    /// creates. Register an <see cref="EmbeddingFunction"/> with it before creating a table
    /// with <see cref="CreateTableWithEmbeddingsAsync"/> or
    /// <see cref="CreateEmptyTableWithEmbeddingsAsync"/>.
    /// </summary>
    public EmbeddingRegistry EmbeddingRegistry() => new(_inner.EmbeddingRegistry());

    /// <summary>
    /// Renames a table.
    ///
    /// <b>Note:</b> LanceDB OSS does not support this; it is a LanceDB Cloud/Enterprise-only
    /// feature and will throw a <see cref="LanceDbException"/> wrapping <c>NotSupported</c>.
    /// </summary>
    public Task RenameTableAsync(string oldName, string newName) =>
        Guard.RunAsync(() => _inner.RenameTable(oldName, newName));

    /// <summary>Drops a table.</summary>
    public Task DropTableAsync(string name) => Guard.RunAsync(() => _inner.DropTable(name));

    /// <summary>Drops every table in the database.</summary>
    public Task DropAllTablesAsync() => Guard.RunAsync(() => _inner.DropAllTables());

    private static Interop.SchemaField[] ToInterop(IReadOnlyList<SchemaField> schema)
    {
        var result = new Interop.SchemaField[schema.Count];
        for (var i = 0; i < schema.Count; i++)
        {
            result[i] = schema[i].ToInterop();
        }
        return result;
    }

    private static Interop.EmbeddingColumn[] ToInterop(IReadOnlyList<EmbeddingColumn> embeddings)
    {
        var result = new Interop.EmbeddingColumn[embeddings.Count];
        for (var i = 0; i < embeddings.Count; i++)
        {
            result[i] = embeddings[i].ToInterop();
        }
        return result;
    }

    /// <inheritdoc/>
    public void Dispose() => _inner.Dispose();
}
