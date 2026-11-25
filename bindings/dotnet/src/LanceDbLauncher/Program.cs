using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace LanceDbLauncher;

using LanceDb;

public class Program
{
    public record Model(
        [property: JsonPropertyName("id")] int? Id = null,
        [property: JsonPropertyName("image")] string? Image = null,
        [property: JsonPropertyName("image_id")]
        string? ImageId = null,
        [property: JsonPropertyName("filename")]
        string? Filename = null,
        [property: JsonPropertyName("caption")]
        string? Caption = null,
        [property: JsonPropertyName("captions")]
        List<string>? Captions = null)
    {
        //[property: JsonPropertyName("image_emb")] Vector<float>? ImageEmb = null,
        //[property: JsonPropertyName("text_emb")] Vector<float>? TextEmb = null

        public override string ToString()
            => $"Id : {Id}, " +
               $"FileName : {Filename}, " +
               $"ImageId : {ImageId}, " +
               $"Caption : {Caption}";
        //$"Captions : {(Captions != null ? String.Join(",", Captions) : "empty")}";
    }

    private static IEnumerable<float> GenerateRandomVector(nint dim = 512)
    {
        RandomNumberGenerator rng = RandomNumberGenerator.Create();

        float _next()
        {
            // Allocate a 4-byte buffer for a 32-bit integer
            Span<byte> bytes = stackalloc byte[4];

            // Fill the buffer with cryptographically strong random bytes
            RandomNumberGenerator.Fill(bytes);

            // Convert the bytes to an unsigned 32-bit integer
            uint randomUInt = BinaryPrimitives.ReadUInt32LittleEndian(bytes);

            // Normalize the value to a float in the range [0.0, 1.0)
            // Dividing by (uint.MaxValue + 1.0) ensures 1.0 is exclusive
            return (float)(randomUInt / (uint.MaxValue + 1.0));
        }

        float _nextSingle(float min, float max)
        {
            if (min >= max)
                throw new ArgumentOutOfRangeException(nameof(min), "Min must be less than max.");

            return min + (_next() * (max - min));
        }

        for (int i = 0; i < dim; i++)
        {
            byte[] bytes = new byte[4];
            rng.GetBytes(bytes);
            yield return _nextSingle(-10.0F, +10.0F);
        }
    }

    public static async Task Main()
    {
        using var connection = await Connection.ConnectWithOptionsAsync(
            "db://default", 
            new ConnectOptions {
            ApiKey = "XXX",
            HostOverride = "http://localhost:10024"
        });
        using var table = await connection.OpenTableAsync("val");

        var count = await table.CountRowsAsync();
        Console.WriteLine($"{count} rows into table '{table.Name}'");

        var vector = GenerateRandomVector().ToArray();
        Console.WriteLine($"Nearest to [{String.Join(",", vector.Take(50))},...]");
        
        var nearest = await table.VectorSearchWithOptionsAsync(vector, new VectorQueryOptions
            { Column = "image_emb" });
        
        foreach (var row in nearest)
        {
            Model? model = JsonSerializer.Deserialize<Model>(row);
            Console.WriteLine($"  {model}");
        }
    }
}