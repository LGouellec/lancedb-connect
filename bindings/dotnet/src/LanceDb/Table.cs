using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// A handle to a LanceDB table.
///
/// Created with <see cref="Connection.OpenTableAsync"/>, <see cref="Connection.CreateTableAsync"/>,
/// or <see cref="Connection.CreateEmptyTableAsync"/>.
/// </summary>
public sealed class Table : IDisposable
{
    private readonly Interop.Table _inner;

    internal Table(Interop.Table inner)
    {
        _inner = inner;
    }

    /// <summary>The table's name.</summary>
    public string Name => _inner.Name();

    /// <summary>
    /// Returns this table's embedding registry, shared with the connection that opened or
    /// created it. Register an <see cref="EmbeddingFunction"/> with it (under the name an
    /// existing embedding column on this table was defined with) before calling
    /// <see cref="AddAsync"/> on a table that was created with
    /// <see cref="Connection.CreateTableWithEmbeddingsAsync"/> elsewhere -- e.g. from a
    /// different connection or process, whose registry starts out empty.
    /// </summary>
    public EmbeddingRegistry EmbeddingRegistry() => new(_inner.EmbeddingRegistry());

    /// <summary>The table's schema.</summary>
    public async Task<SchemaField[]> SchemaAsync()
    {
        var fields = await Guard.RunAsync(() => _inner.Schema());
        var result = new SchemaField[fields.Length];
        for (var i = 0; i < fields.Length; i++)
        {
            result[i] = SchemaField.FromInterop(fields[i]);
        }
        return result;
    }

    /// <summary>Counts every row in the table.</summary>
    public Task<ulong> CountRowsAsync() => Guard.RunAsync(() => _inner.CountRows());

    /// <summary>Counts rows matching a SQL filter.</summary>
    public Task<ulong> CountRowsWithFilterAsync(string filter) =>
        Guard.RunAsync(() => _inner.CountRowsWithFilter(filter));

    /// <summary>
    /// Appends rows to the table. Each entry of <paramref name="rowsJson"/> is one row, encoded
    /// as a JSON object whose keys match the table's column names.
    /// </summary>
    public async Task<AddResult> AddAsync(IReadOnlyList<string> rowsJson) =>
        AddResult.FromInterop(await Guard.RunAsync(() => _inner.Add(rowsJson.ToArray())));

    /// <summary>Adds rows to the table using custom options (e.g. overwrite instead of append).</summary>
    public async Task<AddResult> AddWithOptionsAsync(IReadOnlyList<string> rowsJson, AddOptions options) =>
        AddResult.FromInterop(
            await Guard.RunAsync(() => _inner.AddWithOptions(rowsJson.ToArray(), options.ToInterop()))
        );

    /// <summary>Deletes rows matching a SQL predicate.</summary>
    public async Task<DeleteResult> DeleteAsync(string predicate) =>
        DeleteResult.FromInterop(await Guard.RunAsync(() => _inner.Delete(predicate)));

    /// <summary>Updates every row, setting each listed column to its expression.</summary>
    public async Task<UpdateResult> UpdateAsync(IReadOnlyList<ColumnUpdate> columns) =>
        UpdateResult.FromInterop(await Guard.RunAsync(() => _inner.Update(ToInterop(columns))));

    /// <summary>Updates rows matching a filter, setting each listed column to its expression.</summary>
    public async Task<UpdateResult> UpdateWithOptionsAsync(
        IReadOnlyList<ColumnUpdate> columns,
        UpdateOptions options
    ) =>
        UpdateResult.FromInterop(
            await Guard.RunAsync(() => _inner.UpdateWithOptions(ToInterop(columns), options.ToInterop()))
        );

    /// <summary>Creates an index on <paramref name="columns"/>.</summary>
    public Task CreateIndexAsync(IReadOnlyList<string> columns, IndexSpec index) =>
        Guard.RunAsync(() => _inner.CreateIndex(columns.ToArray(), index.ToInterop()));

    /// <summary>Creates an index on <paramref name="columns"/> using custom options (name, replace, train).</summary>
    public Task CreateIndexWithOptionsAsync(
        IReadOnlyList<string> columns,
        IndexSpec index,
        CreateIndexOptions options
    ) =>
        Guard.RunAsync(
            () => _inner.CreateIndexWithOptions(columns.ToArray(), index.ToInterop(), options.ToInterop())
        );

    /// <summary>Drops an index by name.</summary>
    public Task DropIndexAsync(string name) => Guard.RunAsync(() => _inner.DropIndex(name));

    /// <summary>Lists every index currently configured on the table.</summary>
    public async Task<IndexInfo[]> ListIndicesAsync()
    {
        var indices = await Guard.RunAsync(() => _inner.ListIndices());
        var result = new IndexInfo[indices.Length];
        for (var i = 0; i < indices.Length; i++)
        {
            result[i] = IndexInfo.FromInterop(indices[i]);
        }
        return result;
    }

    /// <summary>Runs a plain (non-vector) query over the table, returning every matching row as JSON.</summary>
    public Task<string[]> QueryAsync() => Guard.RunAsync(() => _inner.Query());

    /// <summary>Runs a plain (non-vector) query with a filter, projection, and/or row limit.</summary>
    public Task<string[]> QueryWithOptionsAsync(QueryOptions options) =>
        Guard.RunAsync(() => _inner.QueryWithOptions(options.ToInterop()));

    /// <summary>
    /// Runs a nearest-neighbor vector search against <paramref name="vector"/>, using LanceDB's
    /// defaults (top 10 by L2 distance). Rows are returned as JSON.
    /// </summary>
    public Task<string[]> VectorSearchAsync(float[] vector) =>
        Guard.RunAsync(() => _inner.VectorSearch(vector));

    /// <summary>
    /// Runs a nearest-neighbor vector search against <paramref name="vector"/> with custom options
    /// (filter, projection, limit, probing, distance metric, ...).
    /// </summary>
    public Task<string[]> VectorSearchWithOptionsAsync(float[] vector, VectorQueryOptions options) =>
        Guard.RunAsync(() => _inner.VectorSearchWithOptions(vector, options.ToInterop()));

    /// <summary>
    /// Runs a BM25 full-text search for <paramref name="query"/> over every column with an FTS
    /// index (see <see cref="IndexSpec.Fts"/>), returning the top 10 matches as JSON. Each row
    /// carries a <c>_score</c> column.
    /// </summary>
    public Task<string[]> FullTextSearchAsync(string query) => Guard.RunAsync(() => _inner.FullTextSearch(query));

    /// <summary>
    /// Runs a BM25 full-text search for <paramref name="query"/> with custom options (searched
    /// columns, filter, projection, limit).
    /// </summary>
    public Task<string[]> FullTextSearchWithOptionsAsync(string query, FullTextSearchOptions options) =>
        Guard.RunAsync(() => _inner.FullTextSearchWithOptions(query, options.ToInterop()));

    /// <summary>
    /// Runs a hybrid search: a vector search against <paramref name="vector"/> and a full-text
    /// search for <paramref name="query"/>, whose results are combined by
    /// <see cref="HybridQueryOptions.Reranker"/> (Reciprocal Rank Fusion by default). Requires an
    /// FTS index (see <see cref="IndexSpec.Fts"/>).
    ///
    /// Rows are returned best-first as JSON, each carrying a <c>_relevance_score</c> column; the
    /// sub-queries' own <c>_distance</c>/<c>_score</c> columns are dropped.
    /// </summary>
    public Task<string[]> HybridSearchAsync(string query, float[] vector, HybridQueryOptions? options = null) =>
        Guard.RunAsync(() => _inner.HybridSearch(query, vector, (options ?? new HybridQueryOptions()).ToInterop()));

    /// <summary>
    /// Records <paramref name="columns"/> as the table's unenforced primary key (uniqueness is
    /// not checked). Required before <see cref="EnableRteAsync"/>: the MemWAL dedups
    /// upserts by this key.
    /// </summary>
    public Task SetUnenforcedPrimaryKeyAsync(params string[] columns) =>
        Guard.RunAsync(() => _inner.SetUnenforcedPrimaryKey(columns));

    /// <summary>
    /// Merges JSON rows into the table, matching on <see cref="MergeInsertOptions.On"/>. Unlike
    /// <see cref="AddAsync"/>, embedding columns are not computed, so rows must supply them.
    ///
    /// On a table with an RTE write spec an upsert (<see cref="MergeInsertOptions.Upsert"/>) is
    /// routed through the MemWAL; every row of one call must then route to the same shard.
    /// </summary>
    public async Task<MergeResult> MergeInsertAsync(IReadOnlyList<string> rowsJson, MergeInsertOptions options) =>
        MergeResult.FromInterop(
            await Guard.RunAsync(() => _inner.MergeInsert(rowsJson.ToArray(), options.ToInterop()))
        );

    /// <summary>
    /// Installs a RTE (MemWAL) write spec, routing future upserts through the MemWAL and queries
    /// through its LSM tiers. Requires an unenforced primary key; fails if a spec is already set.
    /// </summary>
    public Task EnableRteAsync(RteWriteSpec spec) =>
        Guard.RunAsync(() => _inner.EnableRte(spec.ToInterop()));

    /// <summary>Removes the MemWAL write spec. Fails if none is set.</summary>
    public Task DisableRteAsync() => Guard.RunAsync(() => _inner.DisableRte());

    /// <summary>Returns the installed MemWAL write spec, or <c>null</c> when there is none.</summary>
    public async Task<RteWriteSpec?> GetRteSpecAsync()
    {
        var spec = await Guard.RunAsync(() => _inner.GetRteSpec());
        return spec is null ? null : RteWriteSpec.FromInterop(spec);
    }

    /// <summary>
    /// Drains and closes the MemWAL shard writers this handle caches, flushing pending data.
    /// They reopen lazily on the next MemWAL write.
    /// </summary>
    public Task CloseRteWritersAsync() => Guard.RunAsync(() => _inner.CloseRteWriters());

    /// <summary>Seals every bucket's active memtable into L0. Remote (Cloud/Enterprise) tables only.</summary>
    public Task FlushRteAsync() => Guard.RunAsync(() => _inner.FlushRte());

    /// <summary>Runs one bounded L0-to-base compaction pass per bucket. Remote tables only.</summary>
    public Task CompactRteAsync() => Guard.RunAsync(() => _inner.CompactRte());

    /// <summary>
    /// Converges the MemWAL into the base table (flush, then compact until every generation that
    /// existed at the flush is gone). Best-effort under concurrent writes and unbounded in time
    /// unless <paramref name="timeout"/> is given. Remote tables only.
    /// </summary>
    public Task CheckpointRteAsync(TimeSpan? timeout = null) =>
        Guard.RunAsync(() => _inner.CheckpointRte(timeout is { } t ? (ulong)t.TotalMilliseconds : null));

    /// <summary>
    /// Reads live per-bucket MemWAL state, or <c>null</c> when the table has no write spec.
    /// Remote tables only.
    /// </summary>
    public async Task<RteStats?> GetRteStatsAsync(bool includeSstableRows = false)
    {
        var stats = await Guard.RunAsync(() => _inner.GetRteStats(includeSstableRows));
        return stats is null ? null : RteStats.FromInterop(stats);
    }

    /// <summary>The table's current version number.</summary>
    public Task<ulong> VersionAsync() => Guard.RunAsync(() => _inner.Version());

    /// <summary>Checks out a specific version of the table (read-only time travel).</summary>
    public Task CheckoutAsync(ulong version) => Guard.RunAsync(() => _inner.Checkout(version));

    /// <summary>Checks out the latest version of the table.</summary>
    public Task CheckoutLatestAsync() => Guard.RunAsync(() => _inner.CheckoutLatest());

    private static Interop.ColumnUpdate[] ToInterop(IReadOnlyList<ColumnUpdate> columns)
    {
        var result = new Interop.ColumnUpdate[columns.Count];
        for (var i = 0; i < columns.Count; i++)
        {
            result[i] = columns[i].ToInterop();
        }
        return result;
    }

    /// <inheritdoc/>
    public void Dispose() => _inner.Dispose();
}
