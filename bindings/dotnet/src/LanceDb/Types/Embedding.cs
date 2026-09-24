using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// An embedding column definition, for <see cref="Connection.CreateTableWithEmbeddingsAsync"/>
/// and <see cref="Connection.CreateEmptyTableWithEmbeddingsAsync"/>.
/// </summary>
public sealed record EmbeddingColumn(
    /// <summary>The name of the source (text) column in the input data.</summary>
    string SourceColumn,
    /// <summary>
    /// The name of the embedding column. When absent, defaults to
    /// <c>{SourceColumn}_embedding</c>.
    /// </summary>
    string? DestColumn,
    /// <summary>
    /// The name an <see cref="EmbeddingFunction"/> was registered under in the
    /// <see cref="EmbeddingRegistry"/>.
    /// </summary>
    string EmbeddingName
)
{
    internal Interop.EmbeddingColumn ToInterop() => new(SourceColumn, DestColumn, EmbeddingName);
}
