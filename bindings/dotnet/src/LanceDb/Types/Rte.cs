using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// How a RTE (MemWAL) write spec routes rows to shards. See <see cref="RteWriteSpec"/>.
/// </summary>
public abstract record RteSharding
{
    /// <summary>
    /// Hash-bucket sharding by a scalar column (Iceberg-compatible Murmur3, so a row's bucket is
    /// stable across processes). <paramref name="NumBuckets"/> must be in <c>[1, 1024]</c>.
    /// </summary>
    public sealed record Bucket(string Column, uint NumBuckets) : RteSharding;

    /// <summary>
    /// Shard by the raw value of <paramref name="Column"/>; each distinct value is its own shard.
    /// The column must be a deterministic function of the primary key (typically the key itself,
    /// or e.g. a tenant id), otherwise a stale version of a row can win.
    /// </summary>
    public sealed record Identity(string Column) : RteSharding;

    /// <summary>No sharding: every write goes to a single shard.</summary>
    public sealed record Unsharded : RteSharding;

    internal Interop.RteSharding ToInterop() =>
        this switch
        {
            Bucket b => new Interop.RteSharding.Bucket(b.Column, b.NumBuckets),
            Identity i => new Interop.RteSharding.Identity(i.Column),
            Unsharded => new Interop.RteSharding.Unsharded(),
            _ => throw new LanceDbException($"Unsupported RteSharding: {GetType()}"),
        };

    internal static RteSharding FromInterop(Interop.RteSharding interop) =>
        interop switch
        {
            Interop.RteSharding.Bucket b => new Bucket(b.Column, b.NumBuckets),
            Interop.RteSharding.Identity i => new Identity(i.Column),
            Interop.RteSharding.Unsharded => new Unsharded(),
            _ => throw new LanceDbException($"Unsupported RteSharding: {interop.GetType()}"),
        };
}

/// <summary>
/// A RTE (MemWAL) write spec, installed with <see cref="Table.EnableRteAsync"/>. Once
/// installed, upsert <see cref="Table.MergeInsertAsync"/> calls go through the MemWAL and queries
/// read through its LSM tiers, so fresh upserts are visible before compaction.
/// </summary>
public sealed record RteWriteSpec(
    /// <summary>How rows are routed to shards.</summary>
    RteSharding Sharding,
    /// <summary>
    /// Indexes the MemWAL keeps up to date in memory. <c>null</c> maintains every index the table
    /// has when the spec is installed (a snapshot); an empty array maintains nothing.
    /// <see cref="Table.GetRteSpecAsync"/> always reports the resolved list.
    /// </summary>
    string[]? MaintainedIndexes = null,
    /// <summary>
    /// Default <c>ShardWriter</c> configuration recorded in the MemWAL index. Keys are
    /// <c>ShardWriter</c> config field names (duration knobs use a <c>_ms</c> suffix).
    /// </summary>
    Dictionary<string, string>? WriterConfigDefaults = null
)
{
    internal Interop.RteWriteSpec ToInterop() =>
        new(Sharding.ToInterop(), MaintainedIndexes, WriterConfigDefaults ?? new());

    internal static RteWriteSpec FromInterop(Interop.RteWriteSpec interop) =>
        new(
            RteSharding.FromInterop(interop.Sharding),
            interop.MaintainedIndexes,
            interop.WriterConfigDefaults
        );
}

/// <summary>One flushed L0 generation of a bucket. <see cref="Rows"/> is only set when requested.</summary>
public sealed record RteSsTableStats(ulong Generation, ulong Bytes, ulong? Rows);

/// <summary>One in-memory memtable of a bucket, with the indexes it carries.</summary>
public sealed record RteMemtableStats(ulong Generation, ulong Rows, ulong Bytes, ulong Batches, string[] Indexes);

/// <summary>Live state of one LSM bucket (shard).</summary>
public sealed record RteTableShardStats(
    string ShardId,
    /// <summary><c>Active</c> or <c>Sealed</c>.</summary>
    string Status,
    ulong WriterEpoch,
    ulong ManifestVersion,
    ulong CurrentGeneration,
    ulong ReplayAfterWalEntryPosition,
    ulong WalEntryPositionLastSeen,
    /// <summary>Flushed L0 generations not yet compacted into the base table.</summary>
    RteSsTableStats[] Sstables,
    /// <summary>Whether some compaction pass currently owns this bucket.</summary>
    bool Compacting,
    /// <summary>Oldest first, active last. <c>null</c> for a <c>Sealed</c> bucket.</summary>
    RteMemtableStats[]? Memtables
);

/// <summary>Live per-bucket MemWAL state, as returned by <see cref="Table.GetRteStatsAsync"/>.</summary>
public sealed record RteStats(RteTableShardStats[] TableShards)
{
    internal static RteStats FromInterop(Interop.RteStats interop) =>
        new(
            interop
                .TableShards.Select(b => new RteTableShardStats(
                    b.ShardId,
                    b.Status,
                    b.WriterEpoch,
                    b.ManifestVersion,
                    b.CurrentGeneration,
                    b.ReplayAfterWalEntryPosition,
                    b.WalEntryPositionLastSeen,
                    b.Sstables.Select(g => new RteSsTableStats(g.Generation, g.Bytes, g.Rows)).ToArray(),
                    b.Compacting,
                    b.Memtables?.Select(m => new RteMemtableStats(m.Generation, m.Rows, m.Bytes, m.Batches, m.Indexes))
                        .ToArray()
                ))
                .ToArray()
        );
}

/// <summary>
/// Options for <see cref="Table.MergeInsertAsync"/>. The defaults describe an upsert (update
/// every matched row, insert every unmatched one) -- the only shape the MemWAL write path accepts.
/// Use <see cref="Upsert"/> for a concise upsert.
/// </summary>
public sealed record MergeInsertOptions(
    /// <summary>
    /// Join columns. On a table with an RTE write spec this must equal the table's unenforced
    /// primary key, or be empty to default to it.
    /// </summary>
    string[] On,
    /// <summary>Replace matched target rows with the source row.</summary>
    bool WhenMatchedUpdateAll = true,
    /// <summary>
    /// Only update matched rows satisfying this SQL condition (prefix columns with
    /// <c>target.</c> / <c>source.</c>). Not supported on the MemWAL write path.
    /// </summary>
    string? WhenMatchedUpdateAllFilter = null,
    /// <summary>Insert source rows with no matching target row.</summary>
    bool WhenNotMatchedInsertAll = true,
    /// <summary>Delete target rows with no matching source row. Not supported on the MemWAL write path.</summary>
    bool WhenNotMatchedBySourceDelete = false,
    /// <summary>Restricts <see cref="WhenNotMatchedBySourceDelete"/> to rows matching this SQL filter.</summary>
    string? WhenNotMatchedBySourceDeleteFilter = null,
    /// <summary>Use a scalar index on the join columns when one exists (LanceDB default: true).</summary>
    bool? UseIndex = null,
    /// <summary>
    /// MemWAL routing. <c>null</c> routes through the MemWAL when the table has an LSM write
    /// spec; <c>true</c> requires one; <c>false</c> forces the standard write path.
    /// </summary>
    bool? UseRte = null,
    /// <summary>
    /// On the MemWAL path every row of one call must route to the same shard. <c>true</c> (the
    /// default) checks every row; <c>false</c> only the first, for pre-sharded input.
    /// </summary>
    bool? ValidateSingleShard = null,
    /// <summary>Overall timeout for the operation, including retries, in milliseconds.</summary>
    ulong? TimeoutMillis = null
)
{
    /// <summary>
    /// An upsert on <paramref name="on"/>; pass no columns to default to the table's unenforced
    /// primary key on a MemWAL table.
    /// </summary>
    public static MergeInsertOptions Upsert(params string[] on) => new(on);

    internal Interop.MergeInsertOptions ToInterop() =>
        new(
            On,
            WhenMatchedUpdateAll,
            WhenMatchedUpdateAllFilter,
            WhenNotMatchedInsertAll,
            WhenNotMatchedBySourceDelete,
            WhenNotMatchedBySourceDeleteFilter,
            UseIndex,
            UseRte,
            ValidateSingleShard,
            TimeoutMillis
        );
}

/// <summary>
/// Metadata returned by <see cref="Table.MergeInsertAsync"/>. On the MemWAL write path the
/// insert/update breakdown is unknown until compaction: every field but <see cref="NumRows"/>
/// is <c>0</c>.
/// </summary>
public sealed record MergeResult(
    ulong Version,
    ulong NumInsertedRows,
    ulong NumUpdatedRows,
    ulong NumDeletedRows,
    uint NumAttempts,
    ulong NumRows
)
{
    internal static MergeResult FromInterop(Interop.MergeResult interop) =>
        new(
            interop.Version,
            interop.NumInsertedRows,
            interop.NumUpdatedRows,
            interop.NumDeletedRows,
            interop.NumAttempts,
            interop.NumRows
        );
}
