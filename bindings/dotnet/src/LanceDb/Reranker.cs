using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// A reranker that combines vector and full-text results in <see cref="Table.HybridSearchAsync"/>.
///
/// LanceDB currently only supports reranking hybrid (vector + full-text) search results.
/// </summary>
public sealed class Reranker : IDisposable
{
    private readonly Interop.Reranker _inner;

    private Reranker(Interop.Reranker inner)
    {
        _inner = inner;
    }

    /// <summary>
    /// Reciprocal Rank Fusion: each row scores <c>sum(1 / (rank + k))</c> over the sub-queries it
    /// appears in. <paramref name="k"/> defaults to 60. This is what hybrid search uses when no
    /// reranker is set.
    /// </summary>
    public static Reranker Rrf(float? k = null) => new(Guard.Run(() => Interop.Reranker.Rrf(k)));

    /// <summary>
    /// Scores each row as <c>weight * (1 - vector_distance) + (1 - weight) * fts_score</c>, using
    /// the normalized sub-query scores; a row missing from one sub-query gets <c>0</c> for its
    /// term. <paramref name="weight"/> defaults to 0.7 and must be within <c>[0, 1]</c>.
    /// </summary>
    public static Reranker LinearCombination(float? weight = null) =>
        new(Guard.Run(() => Interop.Reranker.LinearCombination(weight)));

    /// <summary>
    /// Reranks with Cohere's Rerank API, sending <see cref="CohereRerankerConfig.Column"/>'s
    /// values as the documents. Calls the API directly -- there is no Rust implementation of it
    /// in the <c>lancedb</c> crate.
    /// </summary>
    public static Reranker Cohere(CohereRerankerConfig config) =>
        new(Guard.Run(() => Interop.Reranker.Cohere(config.ToInterop())));

    /// <summary>Wraps a user-supplied <see cref="CustomReranker"/>.</summary>
    public static Reranker Custom(CustomReranker reranker) =>
        new(Interop.Reranker.Custom(new CustomRerankerAdapter(reranker)));

    internal Interop.Reranker ToInterop() => _inner;

    /// <inheritdoc/>
    public void Dispose() => _inner.Dispose();
}

/// <summary>
/// A user-supplied reranker for hybrid search results, wrapped with <see cref="Reranker.Custom"/>.
///
/// It receives the de-duplicated union of the vector and full-text candidates and returns one
/// relevance score per candidate, in the same order; higher scores rank first. Useful for
/// cross-encoder models or reranking APIs the binding does not ship with.
///
/// <see cref="Rerank"/> runs on a thread Rust calls back into synchronously; throw
/// <see cref="LanceDbException"/> (or let any other exception propagate -- it is reported as an
/// internal error on the Rust side either way) if reranking fails.
/// </summary>
public interface CustomReranker
{
    /// <summary>
    /// Scores <paramref name="candidates"/> against the full-text <paramref name="query"/>. Must
    /// return exactly one score per candidate.
    /// </summary>
    float[] Rerank(string query, RerankCandidate[] candidates);
}

/// <summary>One candidate row passed to <see cref="CustomReranker.Rerank"/>.</summary>
public sealed record RerankCandidate(
    /// <summary>
    /// The row as a JSON object (the same encoding <see cref="Table.QueryAsync"/> returns),
    /// without LanceDB's internal <c>_rowid</c>/<c>_distance</c>/<c>_score</c> columns.
    /// </summary>
    string RowJson,
    /// <summary>
    /// The row's vector distance, normalized to <c>[0, 1]</c> across the vector results
    /// (<c>0</c> is the nearest), or null if the row only matched the full-text sub-query.
    /// </summary>
    float? VectorDistance,
    /// <summary>
    /// The row's BM25 score, normalized to <c>[0, 1]</c> across the full-text results (<c>1</c>
    /// is the best match), or null if the row only matched the vector sub-query.
    /// </summary>
    float? FtsScore
)
{
    internal static RerankCandidate FromInterop(Interop.RerankCandidate interop) =>
        new(interop.RowJson, interop.VectorDistance, interop.FtsScore);
}

/// <summary>
/// Configuration for <see cref="Reranker.Cohere"/>. Calls Cohere's Rerank API
/// (<see href="https://docs.cohere.com/reference/rerank"/>) directly.
/// </summary>
public sealed record CohereRerankerConfig(
    string ApiKey,
    /// <summary>The text column whose values are sent to Cohere as the documents to rerank.</summary>
    string Column,
    /// <summary>Defaults to <c>"rerank-v3.5"</c>.</summary>
    string? Model = null,
    /// <summary>Overrides the default <c>https://api.cohere.com</c> base URL.</summary>
    string? ApiBase = null
)
{
    internal Interop.CohereRerankerConfig ToInterop() => new(ApiKey, Column, Model, ApiBase);
}

/// <summary>
/// Adapts a public <see cref="CustomReranker"/> into the generated callback interface Rust calls
/// back into, translating any exception other than the generated <see cref="Interop.Exception"/>
/// hierarchy into <see cref="Interop.Exception.Internal"/> (see <see cref="EmbeddingFunctionAdapter"/>).
/// </summary>
internal sealed class CustomRerankerAdapter(CustomReranker inner) : Interop.CustomReranker
{
    public float[] Rerank(string query, Interop.RerankCandidate[] candidates)
    {
        try
        {
            return inner.Rerank(query, Array.ConvertAll(candidates, RerankCandidate.FromInterop));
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
