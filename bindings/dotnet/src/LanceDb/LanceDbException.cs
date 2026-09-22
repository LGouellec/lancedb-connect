using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// Exception thrown by the LanceDb public API for both misuse (invalid arguments, disposed
/// handles) and errors surfaced from the underlying LanceDB engine.
/// </summary>
public sealed class LanceDbException : Exception
{
    /// <summary>Creates a new exception with the given message.</summary>
    public LanceDbException(string message)
        : base(message) { }

    /// <summary>Creates a new exception with the given message, wrapping the original cause.</summary>
    public LanceDbException(string message, Exception innerException)
        : base(message, innerException) { }

    internal static LanceDbException Wrap(Interop.Exception error) => new(error.Message, error);
}
