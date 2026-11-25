# LanceDb .NET

A thin C#/.NET wrapper around the LanceDB Rust library (via `../uniffi`, this repo's UniFFI crate),
generated with [uniffi-bindgen-cs](https://github.com/NordSecurity/uniffi-bindgen-cs) and structured after
[SlateDb's C# binding](https://github.com/dotstream/slatedb-csharp-binding), which took the same approach
for SlateDB.

Unofficial, hand-drafted binding — not published by, or affiliated with, the LanceDB project.

## How this differs from the SlateDB reference

- **No vendor+patch step.** SlateDB's binding pulls `slatedb`'s `bindings/uniffi/src` from a tagged GitHub
  release into its own standalone Rust crate (`get-slatedb-c-bindings.sh` + `rust/slatedb-ffi/alt/*.rs`
  patches), because that project doesn't own the SlateDB repo. This repo already owns `../uniffi`, so
  `generate-binding.sh` just builds that crate directly — no fetching, no patching, one less moving part.
- **Purely async public API.** The reference's `SlateDb.Put(...)` etc. block synchronously on the
  underlying async Rust call. Every generated UniFFI method here already returns `Task`/`Task<T>` natively
  (that's a C#-specific advantage over Java's `CompletableFuture` boilerplate), so the hand-written wrapper
  in `src/LanceDb` stays `Task`-returning and `Async`-suffixed throughout — `ConnectAsync`, `QueryAsync`,
  etc. — rather than adding a blocking convenience layer on top.
- **No strong-name signing.** The reference signs its assembly (`AssemblyOriginatorKeyFile` + a `.snk`,
  `PublicSign`). This draft skips that; add it back before publishing a NuGet package if you want it.
- **Smaller wrapper surface.** LanceDB's Rust API (`Connection` + `Table`) is far smaller than SlateDB's
  (no admin/WAL/transactions/snapshots/metrics/callback-adapter surface), so `src/LanceDb` has a handful of
  files instead of ~40: `Connection.cs`, `Table.cs`, `LanceDbException.cs`, `Guard.cs` (exception
  translation), `Interop/NativeLibraryLoader.cs`, and `Types/*.cs` (public mirrors of the generated
  `internal` records/enums — `DataType`, `IndexSpec`, `SchemaField`, the `*Options`/`*Result` types).
  `IndexSpec` (not `Index`) to avoid colliding with `System.Index`, which `ImplicitUsings` pulls into scope.

## Why the generated bindings are `internal`, and there's a hand-written layer on top

`uniffi-bindgen-cs` generates every type — `Connection`, `Table`, every options/result record, the error
hierarchy — as `internal`. That's deliberate: the raw generated file (`src/LanceDb/Interop/UniffiLancedb.g.cs`,
committed here just like the reference commits `UniffiSlateDb.g.cs`) is an implementation detail compiled
into the same `LanceDb.csproj` assembly as the hand-written wrapper, which is the only thing consumers see.
This is exactly the reference project's own architecture, not something specific to this draft.

## Usage

```csharp
using LanceDb;

var schema = new[]
{
    new SchemaField("id", new DataType.Int64(), Nullable: false),
    new SchemaField("vector", new DataType.Vector(4), Nullable: false),
};

var rows = new[] { """{"id": 1, "vector": [0.1, 0.2, 0.3, 0.4]}""" };

using var connection = await Connection.ConnectAsync("./my-lancedb");
using var table = await connection.CreateTableAsync("items", schema, rows);

Console.WriteLine(await table.CountRowsAsync());

foreach (var row in await table.VectorSearchAsync(new[] { 0.1f, 0.2f, 0.3f, 0.4f }))
{
    Console.WriteLine(row);
}
```

See `src/LanceDbLauncher/Program.cs` for a complete runnable version (create a local database, insert a
few rows, query them back, run a vector search).

## Embeddings

`Connection.EmbeddingRegistry()` / `Table.EmbeddingRegistry()` return an `EmbeddingRegistry`
(`IDisposable`, shared with that connection/table). Implement `EmbeddingFunction` with your own
text-to-vector logic, register it, then create a table with an embedding column derived from a
text column -- every later `Table.AddAsync(...)` recomputes that column automatically from the
source column, no need to compute or pass the vector yourself on every write:

```csharp
using LanceDb;

sealed class MyEmbeddingFunction : EmbeddingFunction
{
    public uint Dimension() => 4;

    public float[][] ComputeSourceEmbeddings(string[] inputs) =>
        // Replace with a real embedding model or API call.
        inputs.Select(_ => new[] { 0.1f, 0.2f, 0.3f, 0.4f }).ToArray();

    public float[] ComputeQueryEmbeddings(string query) => new[] { 0.1f, 0.2f, 0.3f, 0.4f };
}

using var connection = await Connection.ConnectAsync("./my-lancedb");
using (var registry = connection.EmbeddingRegistry())
{
    registry.Register("my-embedding", new MyEmbeddingFunction());
}

var schema = new[]
{
    new SchemaField("id", new DataType.Int64(), Nullable: false),
    new SchemaField("title", new DataType.Utf8(), Nullable: false),
};
var embeddings = new[] { new EmbeddingColumn("title", "title_embedding", "my-embedding") };

using var table = await connection.CreateEmptyTableWithEmbeddingsAsync("items", schema, embeddings);
await table.AddAsync(new[] { """{"id": 1, "title": "first item"}""" });
```

A table opened from a different connection or process starts with an empty registry, so
`table.EmbeddingRegistry().Register("my-embedding", ...)` must run again there before that
table's `AddAsync` will succeed -- the registry lives only in this process's memory, not in the
database.

### Built-in providers

For OpenAI, AWS Bedrock, sentence-transformers, Cohere, Gemini, and IBM watsonx.ai, there's no
need to implement `EmbeddingFunction` yourself -- `EmbeddingRegistry` has a dedicated
`Register*` method for each. The first three are backed directly by `lancedb`'s own Rust
implementations; Cohere/Gemini/watsonx have none (only in `lancedb`'s Python SDK), so those call
each provider's REST API directly and require an explicit `Dimension` -- there's no small fixed
model list the way OpenAI/Bedrock have, and no API to discover a model's output size without
spending a real request:

```csharp
using (var registry = connection.EmbeddingRegistry())
{
    // OpenAI: sync, no network call until the first write.
    registry.RegisterOpenai(
        "openai",
        new OpenAiEmbeddingConfig(
            Environment.GetEnvironmentVariable("OPENAI_API_KEY")!,
            OpenAiEmbeddingModel.TextEmbedding3Small
        )
    );

    // Bedrock: async -- building the AWS client needs an async config load. Omit the
    // credential fields to fall back to the standard AWS provider chain.
    await registry.RegisterBedrockAsync(
        "bedrock",
        new BedrockEmbeddingConfig(BedrockEmbeddingModel.TitanEmbedding, Region: "us-east-1")
    );

    // sentence-transformers: sync, but blocks while it downloads (first use only, then
    // cached) and loads a local model. CPU-only.
    registry.RegisterSentenceTransformers("local", new SentenceTransformersConfig());

    // Cohere/Gemini/IBM watsonx: sync, call the provider's REST API directly (no Rust
    // implementation in `lancedb` itself). Dimension is required for all three.
    registry.RegisterCohere(
        "cohere",
        new CohereEmbeddingConfig(Environment.GetEnvironmentVariable("COHERE_API_KEY")!, "embed-english-v3.0", 1024)
    );
    registry.RegisterGemini(
        "gemini",
        new GeminiEmbeddingConfig(Environment.GetEnvironmentVariable("GEMINI_API_KEY")!, "text-embedding-004", 768)
    );
    registry.RegisterIbmWatsonx(
        "watsonx",
        new IbmWatsonxEmbeddingConfig(
            Environment.GetEnvironmentVariable("WATSONX_API_KEY")!,
            "ibm/slate-125m-english-rtrvr-v2",
            768,
            Environment.GetEnvironmentVariable("WATSONX_PROJECT_ID")!
        )
    );
}
```

## Full-text, hybrid search and reranking

Create an FTS index on a text column, then use `FullTextSearchAsync` for BM25 search alone, or
`HybridSearchAsync` to combine it with a vector search. A `Reranker` merges the two result sets
(Reciprocal Rank Fusion when none is given); every hybrid row carries a `_relevance_score`.

```csharp
await table.CreateIndexAsync(new[] { "text" }, new IndexSpec.Fts());

var bm25 = await table.FullTextSearchAsync("quick fox");

using var reranker = Reranker.LinearCombination(weight: 0.7f); // or Reranker.Rrf(k: 60)
var rows = await table.HybridSearchAsync(
    "quick fox",
    new[] { 0.1f, 0.2f, 0.3f, 0.4f },
    new HybridQueryOptions(Reranker: reranker, Limit: 5)
);
```

`Reranker.Cohere(new CohereRerankerConfig(apiKey, Column: "text"))` calls Cohere's Rerank API. For
anything else, such as a cross-encoder, implement `CustomReranker`. It receives the query and the merged
candidates (each a JSON row plus its normalized vector distance and full-text score) and returns one
score per candidate; higher scores rank first:

```csharp
sealed class MyReranker : CustomReranker
{
    public float[] Rerank(string query, RerankCandidate[] candidates) =>
        // Replace with a real model call.
        candidates.Select(c => (1 - (c.VectorDistance ?? 1)) + (c.FtsScore ?? 0)).ToArray();
}

using var custom = Reranker.Custom(new MyReranker());
```

LanceDB only supports reranking hybrid search, so `VectorSearchAsync`/`FullTextSearchAsync` take no
reranker.

## MemWAL (Real-Time Engine)

`MergeInsertAsync` upserts rows by key. Installing an RTE write spec routes those upserts through
LanceDB's MemWAL (write-ahead log + in-memory memtable), and queries then see the fresh rows before
they are compacted into the base table:

```csharp
using var table = await connection.OpenTableAsync("items");
await table.SetUnenforcedPrimaryKeyAsync("id");
await table.EnableRteAsync(new RteWriteSpec(new RteSharding.Bucket("id", 16)));

// No columns = the primary key. Every row of one call must route to the same shard.
var written = await table.MergeInsertAsync(new[] { """{"id": 7, "name": "fresh"}""" }, MergeInsertOptions.Upsert());

// Reads go through the LSM tiers by default; UseRte: false reads only the base table.
var rows = await table.QueryWithOptionsAsync(new QueryOptions(Filter: "id = 7"));

// LanceDB Cloud/Enterprise only: drive and observe convergence into the base table.
await table.CheckpointRteAsync(TimeSpan.FromMinutes(1));
var stats = await table.GetRteStatsAsync();
```

Only the plain upsert shape is accepted on the MemWAL path (pass `UseRte: false` to
`MergeInsertOptions` for filtered updates or by-source deletes). `FlushRteAsync`,
`CompactRteAsync`, `CheckpointRteAsync` and `GetRteStatsAsync` throw on local tables.

## Status: verified against a real build

This has been generated and exercised end-to-end in the environment this was drafted in:
`cargo build --release` for `lancedb-uniffi`, `uniffi-bindgen-cs` against the resulting
`liblancedb_uniffi.dylib`, then `dotnet build`/`dotnet test`/`dotnet run` for real. See
`src/LanceDbUnitTests` for the test list — the same coverage as the Java binding's tests, translated to
NUnit, including the one real (non-bug) finding both bindings share: **`Connection.RenameTableAsync` throws
`LanceDbException` on LanceDB OSS** — `rename_table` is a LanceDB Cloud/Enterprise-only feature; the
binding passes the call through faithfully. `LanceDbEmbeddingTest`/`LanceDbEmbeddingProvidersTest` cover
the embedding registry, including `RegisterOpenai`/`RegisterBedrockAsync`/`RegisterSentenceTransformers`/
`RegisterCohere`/`RegisterGemini`/`RegisterIbmWatsonx` — the sentence-transformers case was actually run
(opt-in via the `LANCEDB_TEST_SENTENCE_TRANSFORMERS=true` environment variable), downloading and running
a real HuggingFace model.

One thing to know if you build fresh: `src/LanceDb/runtimes/osx-arm64/native/liblancedb_uniffi.dylib` (the
committed native library, mirroring the reference's committed `.dylib`) is large — LanceDB's dependency
tree (Arrow, DataFusion, Lance) is much heavier than SlateDB's, so the built library was already ~90MB
before the embedding registry existed. Backporting the built-in OpenAI/Bedrock/sentence-transformers
providers (see **Embeddings** above) roughly doubled that: it's ~193MB stripped now, dominated by
`candle`/`tokenizers`/`hf-hub` (sentence-transformers) — OpenAI and Bedrock contribute comparatively
little. If you'd rather not carry that in git history, `.gitignore` it and always regenerate via
`./generate-binding.sh` instead of committing it.

## Building

Prerequisites:
- .NET SDK 10 (`dotnet`)
- Rust toolchain (`cargo`, `rustc`) and `protoc` (see `../uniffi/README.md`)
- `uniffi-bindgen-cs` v0.11.0+v0.31.0 and `csharpier` (both installed automatically by
  `generate-binding.sh` if missing) — the `uniffi-bindgen-cs` version must match `../uniffi/Cargo.toml`'s
  `uniffi` version (currently 0.31) or you'll get a contract-version mismatch at first native call, exactly
  as with the Java binding

Typical steps:

1. Build the Rust library and regenerate the C# bindings:
   ```bash
   ./generate-binding.sh
   ```
   Pass `true` as the first argument to cross-build every RID (requires `cargo-zigbuild`); the default
   builds only the host platform, same as the reference script.

2. Build the C# wrapper:
   ```bash
   dotnet build
   ```

3. Run the unit tests:
   ```bash
   dotnet test
   ```

4. Try the launcher:
   ```bash
   dotnet run --project src/LanceDbLauncher
   ```

## License

Licensed under the Apache License, Version 2.0, matching LanceDB itself.
