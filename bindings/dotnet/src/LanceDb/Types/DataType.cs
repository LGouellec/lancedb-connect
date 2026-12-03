using Interop = LanceDb.Interop;

namespace LanceDb;

/// <summary>
/// Supported column data types for a <see cref="SchemaField"/>.
///
/// This is a curated subset of Arrow types covering the common cases (scalars plus
/// fixed-size float32 vectors); more variants can be added as binding coverage grows. Any
/// other Arrow type found in an existing table's schema is reported as <see cref="Other"/>.
/// </summary>
public abstract record DataType
{
    public sealed record Boolean : DataType;

    public sealed record Int32 : DataType;

    public sealed record Int64 : DataType;

    public sealed record Float32 : DataType;

    public sealed record Float64 : DataType;

    public sealed record Utf8 : DataType;

    /// <summary>A fixed-size list of <c>Float32</c>, LanceDB's vector column representation.</summary>
    public sealed record Vector(uint Dimension) : DataType;

    /// <summary>
    /// Any Arrow type not covered above (e.g. a struct, a variable-size list, a timestamp),
    /// described by its Arrow debug representation. Only ever returned by
    /// <see cref="Table.SchemaAsync"/>; it cannot be used to create a table or add a column.
    /// </summary>
    public sealed record Other(string ArrowType) : DataType;

    internal Interop.DataType ToInterop() =>
        this switch
        {
            Boolean => new Interop.DataType.Boolean(),
            Int32 => new Interop.DataType.Int32(),
            Int64 => new Interop.DataType.Int64(),
            Float32 => new Interop.DataType.Float32(),
            Float64 => new Interop.DataType.Float64(),
            Utf8 => new Interop.DataType.Utf8(),
            Vector v => new Interop.DataType.Vector(v.Dimension),
            Other o => new Interop.DataType.Other(o.ArrowType),
            _ => throw new LanceDbException($"Unsupported DataType: {GetType()}"),
        };

    internal static DataType FromInterop(Interop.DataType interop) =>
        interop switch
        {
            Interop.DataType.Boolean => new Boolean(),
            Interop.DataType.Int32 => new Int32(),
            Interop.DataType.Int64 => new Int64(),
            Interop.DataType.Float32 => new Float32(),
            Interop.DataType.Float64 => new Float64(),
            Interop.DataType.Utf8 => new Utf8(),
            Interop.DataType.Vector v => new Vector(v.Dimension),
            Interop.DataType.Other o => new Other(o.ArrowType),
            _ => throw new LanceDbException($"Unsupported DataType: {interop.GetType()}"),
        };
}

/// <summary>One column of a table <see cref="Table.SchemaAsync"/>.</summary>
public sealed record SchemaField(string Name, DataType DataType, bool Nullable)
{
    internal Interop.SchemaField ToInterop() => new(Name, this.DataType.ToInterop(), Nullable);

    internal static SchemaField FromInterop(Interop.SchemaField interop) =>
        new(interop.Name, DataType.FromInterop(interop.DataType), interop.Nullable);
}

/// <summary>Distance metric used by a vector index or vector search.</summary>
public enum DistanceType
{
    /// <summary>Euclidean distance.</summary>
    L2,
    Cosine,
    Dot,
    Hamming,
}

internal static class DistanceTypeExtensions
{
    public static Interop.DistanceType ToInterop(this DistanceType value) =>
        value switch
        {
            DistanceType.L2 => Interop.DistanceType.L2,
            DistanceType.Cosine => Interop.DistanceType.Cosine,
            DistanceType.Dot => Interop.DistanceType.Dot,
            DistanceType.Hamming => Interop.DistanceType.Hamming,
            _ => throw new LanceDbException($"Unsupported DistanceType: {value}"),
        };
}
