using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// Index configuration for <see cref="Table.CreateIndexAsync"/> and
/// <see cref="Table.CreateIndexWithOptionsAsync"/>.
///
/// This is a curated subset of the index types LanceDB supports (R-tree, N-gram, bloom
/// filter, label-list, IVF-RQ, and the raw IVF-HNSW variants are not yet exposed).
/// </summary>
public abstract record IndexSpec
{
    /// <summary>Let LanceDB choose an index type appropriate for the column.</summary>
    public sealed record Auto : IndexSpec;

    /// <summary>Sorted scalar index; best for highly-selective equality/range queries.</summary>
    public sealed record BTree : IndexSpec;

    /// <summary>Bitmap index for low-cardinality scalar columns.</summary>
    public sealed record Bitmap : IndexSpec;

    /// <summary>Full-text search index using BM25, with default tokenization.</summary>
    public sealed record Fts : IndexSpec;

    /// <summary>IVF index storing raw (unquantized) vectors. Highest recall, most memory.</summary>
    public sealed record IvfFlat(DistanceType DistanceType, uint? NumPartitions) : IndexSpec;

    /// <summary>IVF index with product quantization. The common default for large vector columns.</summary>
    public sealed record IvfPq(DistanceType DistanceType, uint? NumPartitions, uint? NumSubVectors)
        : IndexSpec;

    /// <summary>IVF index with scalar quantization.</summary>
    public sealed record IvfSq(DistanceType DistanceType, uint? NumPartitions) : IndexSpec;

    /// <summary>IVF-HNSW index with product quantization.</summary>
    public sealed record IvfHnswPq(DistanceType DistanceType, uint? NumPartitions, uint? NumSubVectors)
        : IndexSpec;

    internal Interop.Index ToInterop() =>
        this switch
        {
            Auto => new Interop.Index.Auto(),
            BTree => new Interop.Index.BTree(),
            Bitmap => new Interop.Index.Bitmap(),
            Fts => new Interop.Index.Fts(),
            IvfFlat f => new Interop.Index.IvfFlat(f.DistanceType.ToInterop(), f.NumPartitions),
            IvfPq f => new Interop.Index.IvfPq(f.DistanceType.ToInterop(), f.NumPartitions, f.NumSubVectors),
            IvfSq f => new Interop.Index.IvfSq(f.DistanceType.ToInterop(), f.NumPartitions),
            IvfHnswPq f => new Interop.Index.IvfHnswPq(
                f.DistanceType.ToInterop(),
                f.NumPartitions,
                f.NumSubVectors
            ),
            _ => throw new LanceDbException($"Unsupported Index: {GetType()}"),
        };
}
