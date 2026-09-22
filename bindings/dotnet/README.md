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

## Status: verified against a real build

This has been generated and exercised end-to-end in the environment this was drafted in:
`cargo build --release` for `lancedb-uniffi`, `uniffi-bindgen-cs` against the resulting
`liblancedb_uniffi.dylib`, then `dotnet build`/`dotnet test`/`dotnet run` for real. See
`src/LanceDbUnitTests` for the test list — the same coverage as the Java binding's tests, translated to
NUnit, including the one real (non-bug) finding both bindings share: **`Connection.RenameTableAsync` throws
`LanceDbException` on LanceDB OSS** — `rename_table` is a LanceDB Cloud/Enterprise-only feature; the
binding passes the call through faithfully.

One thing to know if you build fresh: `src/LanceDb/runtimes/osx-arm64/native/liblancedb_uniffi.dylib` (the
committed native library, mirroring the reference's committed `.dylib`) is large — LanceDB's dependency
tree (Arrow, DataFusion, Lance) is much heavier than SlateDB's, so the built library is ~250MB versus
SlateDB's much smaller one. If you'd rather not carry that in git history, `.gitignore` it and always
regenerate via `./generate-binding.sh` instead of committing it.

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
