using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// A user-supplied function that embeds text into a fixed-size vector.
///
/// Implement this (e.g. calling out to an embedding model or API) and register it with an
/// <see cref="EmbeddingRegistry"/> under a name, then reference that name from an
/// <see cref="EmbeddingColumn"/> passed to <see cref="Connection.CreateTableWithEmbeddingsAsync"/>
/// or <see cref="Connection.CreateEmptyTableWithEmbeddingsAsync"/>. Once a table has an embedding
/// column, every subsequent <see cref="Table.AddAsync"/> recomputes it automatically from the
/// source column -- that wiring lives entirely in <c>lancedb::Table::add</c>, not in this binding.
///
/// Only text (UTF-8) source columns are supported; LanceDB's own embedding function trait is
/// generic over any Arrow type, but text-to-vector is by far the common case and avoids needing
/// a general Arrow-array FFI bridge.
///
/// <see cref="ComputeSourceEmbeddings"/> and <see cref="ComputeQueryEmbeddings"/> run on a thread
/// Rust calls back into synchronously; throw <see cref="LanceDbException"/> (or let any other
/// exception propagate -- it is reported as an internal error on the Rust side either way) if
/// embedding fails.
/// </summary>
public interface EmbeddingFunction
{
    /// <summary>
    /// The fixed dimension of the vectors this function produces. Every vector returned by
    /// <see cref="ComputeSourceEmbeddings"/> and <see cref="ComputeQueryEmbeddings"/> must have
    /// this length.
    /// </summary>
    uint Dimension();

    /// <summary>
    /// Computes one embedding per input string, in the same order, for a batch of source data
    /// being written to a table.
    /// </summary>
    float[][] ComputeSourceEmbeddings(string[] inputs);

    /// <summary>
    /// Computes an embedding for a single query string.
    ///
    /// Not currently invoked by this binding -- `lancedb` 0.39.0 does not yet wire text queries
    /// into <see cref="Table.VectorSearchAsync"/> itself -- but exposed for API parity and so
    /// callers can embed a query manually, then pass the result to
    /// <see cref="Table.VectorSearchAsync"/>.
    /// </summary>
    float[] ComputeQueryEmbeddings(string query);
}

/// <summary>
/// Adapts a public <see cref="EmbeddingFunction"/> into the generated callback interface Rust
/// calls back into. Any exception <paramref name="inner"/>'s methods throw other than the
/// generated <see cref="Interop.Exception"/> hierarchy (which is <c>internal</c> and so
/// unreachable for real callers) is translated into <see cref="Interop.Exception.Internal"/> so
/// the Rust side always gets a well-formed error rather than a corrupted callback response.
/// </summary>
internal sealed class EmbeddingFunctionAdapter(EmbeddingFunction inner) : Interop.EmbeddingFunction
{
    public uint Dimension() => inner.Dimension();

    public float[][] ComputeSourceEmbeddings(string[] inputs) =>
        RunOrWrap(() => inner.ComputeSourceEmbeddings(inputs));

    public float[] ComputeQueryEmbeddings(string query) => RunOrWrap(() => inner.ComputeQueryEmbeddings(query));

    private static T RunOrWrap<T>(Func<T> action)
    {
        try
        {
            return action();
        }
        catch (Interop.Exception)
        {
            throw;
        }
        catch (System.Exception e)
        {
            throw new Interop.Exception.Internal(e.Message);
        }
    }
}
