using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// Centralizes translating a raw <see cref="Interop.Exception"/> (thrown by the generated
/// UniFFI scaffolding) into the public <see cref="LanceDbException"/> every call in this
/// assembly's public API surface should throw instead.
/// </summary>
internal static class Guard
{
    public static void Run(Action action)
    {
        try
        {
            action();
        }
        catch (Interop.Exception error)
        {
            throw LanceDbException.Wrap(error);
        }
    }

    public static T Run<T>(Func<T> action)
    {
        try
        {
            return action();
        }
        catch (Interop.Exception error)
        {
            throw LanceDbException.Wrap(error);
        }
    }

    public static async Task RunAsync(Func<Task> action)
    {
        try
        {
            await action();
        }
        catch (Interop.Exception error)
        {
            throw LanceDbException.Wrap(error);
        }
    }

    public static async Task<T> RunAsync<T>(Func<Task<T>> action)
    {
        try
        {
            return await action();
        }
        catch (Interop.Exception error)
        {
            throw LanceDbException.Wrap(error);
        }
    }
}
