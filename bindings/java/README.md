# LanceDB Java Binding

`bindings/java` contains the Gradle project for the UniFFI-based Java binding for LanceDB, modeled after
[SlateDB's `bindings/java`](https://github.com/slatedb/slatedb/tree/main/bindings/java) (see `../../SPEC.md`):
same Gradle layout, same generate-at-build-time approach, same JNA-prefixed native packaging.

This is an **unofficial, hand-drafted binding** — see `../uniffi/README.md` for scope and status. It is not
published by, or affiliated with, the LanceDB project. Before ever running a `publish` task, replace the
placeholder URLs in `lancedb-uniffi/build.gradle`'s `mavenPublishing` block with this repo's own.

The intended published artifact is:

```text
com.lancedb:lancedb-uniffi
```

Generated Java sources live in:

```text
com.lancedb.uniffi
```

## Status: verified against a real build

Unlike the Rust crate this wraps, this Java layer has been generated and exercised end-to-end in the
environment this was drafted in: `cargo build --release` for `lancedb-uniffi`, `uniffi-bindgen-java` against
the resulting `liblancedb_uniffi.dylib`, then a real JUnit run (`connect`, `createTable`/`createEmptyTable`,
`add`, `query`/`queryWithOptions`, `vectorSearch`, `createIndex`/`listIndices`/`dropIndex`, `update`,
`delete`, `dropTable`/`dropAllTables`, `createTableWithEmbeddings`/`createEmptyTableWithEmbeddings` with a
Java-implemented `EmbeddingFunction`, and `registerOpenai`/`registerBedrock`/
`registerSentenceTransformers`/`registerCohere`/`registerGemini`/`registerIbmWatsonx` -- the
sentence-transformers case including a real HuggingFace model download and CPU inference,
opt-in via `-DlancedbTestSentenceTransformers=true`) — all passing. See
`lancedb-uniffi/src/test/java`.

One real limitation surfaced by that run, not a binding bug: **`Connection.renameTable` throws
`Error.NotSupported` on LanceDB OSS** — the underlying `rename_table` call is a LanceDB Cloud/Enterprise-only
feature. The binding passes the call through faithfully; `renameTableIsNotSupportedOnLanceDbOss()` documents
this.

This module is generated bindings plus a small amount of packaging glue:

- UniFFI-generated Java sources are written under `bindings/java/lancedb-uniffi/build/generated/sources/uniffi/java`
- `bindings/java/lancedb-uniffi/build.gradle` and this `README.md` are maintained by hand
- the published jar bundles the `lancedb_uniffi` native library as a JNA-prefixed resource, loaded via
  Java's `java.lang.foreign` (Panama) API — see **Build Prerequisites** below for why that sets the JDK floor

## Add Dependency

Gradle:

```gradle
dependencies {
    implementation("com.lancedb:lancedb-uniffi:<version>")
}
```

Maven:

```xml
<dependency>
  <groupId>com.lancedb</groupId>
  <artifactId>lancedb-uniffi</artifactId>
  <version>&lt;version&gt;</version>
</dependency>
```

## API Model

- `Lancedb.connect(uri)` / `Lancedb.connectWithOptions(uri, options)` open a `Connection`
- `Connection` creates (`createTable`/`createEmptyTable`, or their `*WithEmbeddings` variants), opens,
  renames, and drops `Table`s
- `Table` exposes CRUD (`add`/`addWithOptions`, `delete`, `update`/`updateWithOptions`), querying
  (`query`/`queryWithOptions`, `vectorSearch`/`vectorSearchWithOptions`), indexing
  (`createIndex`/`createIndexWithOptions`, `dropIndex`, `listIndices`), and versioning
  (`version`, `checkout`, `checkoutLatest`)
- `Connection.embeddingRegistry()` / `Table.embeddingRegistry()` return an `EmbeddingRegistry` (also
  `AutoCloseable`) shared with that connection/table; `register(name, function)` on it with a Java
  `EmbeddingFunction` implementation, then reference `name` from an `EmbeddingColumn` passed to
  `createTableWithEmbeddings`/`createEmptyTableWithEmbeddings` -- see **Embeddings Example** below
- `EmbeddingRegistry` also has six built-in provider methods needing no Java-side
  `EmbeddingFunction`: `registerOpenai(name, OpenAiEmbeddingConfig)`, the async
  `registerBedrock(name, BedrockEmbeddingConfig)`, `registerSentenceTransformers(name,
  SentenceTransformersConfig)` (downloads a model from HuggingFace on first use; CPU-only) --
  these three backed by real Rust implementations in `lancedb` -- and `registerCohere`/
  `registerGemini`/`registerIbmWatsonx` (`CohereEmbeddingConfig`/`GeminiEmbeddingConfig`/
  `IbmWatsonxEmbeddingConfig`, each requiring an explicit `dimension`), which call each
  provider's REST API directly since `lancedb` has no Rust implementation of them -- see
  **Built-In Provider Example** below
- every async method returns `CompletableFuture`
- rows cross the FFI boundary as JSON object strings, one per row (see `../uniffi/src/convert.rs`); there is
  no Arrow dependency required on the Java side
- `Connection` and `Table` implement `AutoCloseable` and should be closed (or used in a try-with-resources
  block, as in the examples below)
- typed enums with data (`DataType`, `Index`) generate as sealed interfaces with record variants, e.g.
  `new DataType.Vector(4)` or `new Index.IvfPq(DistanceType.L2, null, null)`
- failures surface as typed subclasses of `Error` (`Error.TableNotFound`, `Error.Invalid`,
  `Error.NotSupported`, ...), matching `../uniffi/src/error.rs`

## Basic Example

```java
import com.lancedb.uniffi.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public final class Main {
    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(30, TimeUnit.SECONDS);
    }

    public static void main(String[] args) throws Exception {
        List<SchemaField> schema = List.of(
            new SchemaField("id", new DataType.Int64(), false),
            new SchemaField("vector", new DataType.Vector(4), false));

        List<String> rows = List.of(
            "{\"id\": 1, \"vector\": [1.0, 1.0, 1.0, 1.0]}",
            "{\"id\": 2, \"vector\": [2.0, 2.0, 2.0, 2.0]}");

        try (Connection connection = await(Lancedb.connect("/tmp/my-lancedb"))) {
            try (Table table = await(connection.createTable("items", schema, rows))) {
                System.out.println("rows: " + await(table.countRows()));

                List<String> nearest = await(table.vectorSearch(new float[] {1.0f, 1.0f, 1.0f, 1.0f}));
                System.out.println(nearest);
            }
        }
    }
}
```

## Embeddings Example

Implement `EmbeddingFunction` with your own text-to-vector logic (call an embedding model or API),
register it, then create a table with an embedding column derived from a text column. Later
`table.add(...)` calls recompute that column automatically from the source column -- no need to
compute or pass the vector yourself on every write.

```java
import com.lancedb.uniffi.*;

import java.util.List;

final class MyEmbeddingFunction implements EmbeddingFunction {
    @Override
    public int dimension() {
        return 4;
    }

    @Override
    public List<float[]> computeSourceEmbeddings(List<String> inputs) throws Error {
        // Replace with a real embedding model or API call.
        return inputs.stream().map(text -> new float[] {0.1f, 0.2f, 0.3f, 0.4f}).toList();
    }

    @Override
    public float[] computeQueryEmbeddings(String query) throws Error {
        return new float[] {0.1f, 0.2f, 0.3f, 0.4f};
    }
}

// ...
try (Connection connection = await(Lancedb.connect("/tmp/my-lancedb"))) {
    try (EmbeddingRegistry registry = connection.embeddingRegistry()) {
        registry.register("my-embedding", new MyEmbeddingFunction());
    }

    List<SchemaField> schema = List.of(
        new SchemaField("id", new DataType.Int64(), false),
        new SchemaField("title", new DataType.Utf8(), false));
    List<EmbeddingColumn> embeddings =
        List.of(new EmbeddingColumn("title", "title_embedding", "my-embedding"));

    try (Table table = await(connection.createEmptyTableWithEmbeddings("items", schema, embeddings))) {
        await(table.add(List.of("{\"id\": 1, \"title\": \"first item\"}")));
        System.out.println(await(table.query()));
    }
}
```

A table opened from a different connection or process starts with an empty registry, so
`table.embeddingRegistry().register("my-embedding", ...)` must run again there before that table's
`add()` will succeed -- the registry lives only in this process's memory, not in the database.

## Built-In Provider Example

For OpenAI, AWS Bedrock, sentence-transformers, Cohere, Gemini, and IBM watsonx.ai, there's no
need to implement `EmbeddingFunction` yourself -- `EmbeddingRegistry` has a dedicated
`register*` method for each. The first three are backed directly by `lancedb`'s own Rust
implementations; the last three (Cohere/Gemini/watsonx) have no Rust implementation anywhere in
`lancedb` (only in its Python SDK), so those call each provider's REST API directly and require
an explicit `dimension` -- there's no small fixed model list the way OpenAI/Bedrock have, and no
API to discover a model's output size without spending a real request:

```java
try (Connection connection = await(Lancedb.connect("/tmp/my-lancedb"))) {
    try (EmbeddingRegistry registry = connection.embeddingRegistry()) {
        // OpenAI: sync, no network call until the first write.
        registry.registerOpenai(
            "openai",
            new OpenAiEmbeddingConfig(
                System.getenv("OPENAI_API_KEY"),
                OpenAiEmbeddingModel.TEXT_EMBEDDING3_SMALL,
                null,  // apiBase override
                null   // orgId
            ));

        // Bedrock: async -- building the AWS client needs an async config load. Omit the
        // credential fields to fall back to the standard AWS provider chain.
        await(registry.registerBedrock(
            "bedrock",
            new BedrockEmbeddingConfig(
                BedrockEmbeddingModel.TITAN_EMBEDDING,
                "us-east-1",
                null, null, null, null)));

        // sentence-transformers: sync, but blocks while it downloads (first use only, then
        // cached) and loads a local model. CPU-only.
        registry.registerSentenceTransformers(
            "local",
            new SentenceTransformersConfig(null, null, null, null, null, null, null));

        // Cohere/Gemini/IBM watsonx: sync, call the provider's REST API directly (no Rust
        // implementation in `lancedb` itself). `dimension` is required for all three.
        registry.registerCohere(
            "cohere",
            new CohereEmbeddingConfig(
                System.getenv("COHERE_API_KEY"), "embed-english-v3.0", 1024, null, null));
        registry.registerGemini(
            "gemini",
            new GeminiEmbeddingConfig(
                System.getenv("GEMINI_API_KEY"), "text-embedding-004", 768, null, null));
        registry.registerIbmWatsonx(
            "watsonx",
            new IbmWatsonxEmbeddingConfig(
                System.getenv("WATSONX_API_KEY"),
                "ibm/slate-125m-english-rtrvr-v2",
                768,
                System.getenv("WATSONX_PROJECT_ID"),
                null,
                null));
    }

    List<SchemaField> schema = List.of(
        new SchemaField("id", new DataType.Int64(), false),
        new SchemaField("title", new DataType.Utf8(), false));
    List<EmbeddingColumn> embeddings =
        List.of(new EmbeddingColumn("title", "title_embedding", "local"));

    try (Table table = await(connection.createEmptyTableWithEmbeddings("items", schema, embeddings))) {
        await(table.add(List.of("{\"id\": 1, \"title\": \"first item\"}")));
    }
}
```

## Full-Text, Hybrid Search And Reranking Example

Create an FTS index on a text column, then use `fullTextSearch` for BM25 search alone, or `hybridSearch`
to combine it with a vector search. A `Reranker` merges the two result sets (Reciprocal Rank Fusion when
none is given); every hybrid row carries a `_relevance_score`.

```java
await(table.createIndex(List.of("text"), new Index.Fts()));

List<String> bm25 = await(table.fullTextSearch("quick fox"));

// HybridQueryOptions(reranker, normalize, ftsColumns, filter, selectColumns, limit,
//                    column, nprobes, refineFactor, distanceType)
try (Reranker reranker = Reranker.linearCombination(0.7f)) { // or Reranker.rrf(60f)
    List<String> rows = await(table.hybridSearch(
        "quick fox",
        new float[] {0.1f, 0.2f, 0.3f, 0.4f},
        new HybridQueryOptions(reranker, null, null, null, null, 5, null, null, null, null, null)));
}
```

`Reranker.cohere(new CohereRerankerConfig(apiKey, "text", null, null))` calls Cohere's Rerank API. For
anything else, such as a cross-encoder, implement `CustomReranker`. It receives the query and the merged
candidates (each a JSON row plus its normalized vector distance and full-text score) and returns one
score per candidate; higher scores rank first:

```java
CustomReranker mine = (query, candidates) -> {
    float[] scores = new float[candidates.size()];
    for (int i = 0; i < scores.length; i++) {
        RerankCandidate c = candidates.get(i);
        // Replace with a real model call.
        scores[i] = (c.vectorDistance() == null ? 0f : 1f - c.vectorDistance())
            + (c.ftsScore() == null ? 0f : c.ftsScore());
    }
    return scores;
};
try (Reranker reranker = Reranker.custom(mine)) { /* ... */ }
```

LanceDB only supports reranking hybrid search, so `vectorSearch`/`fullTextSearch` take no reranker.

## MemWAL (Real-Time Engine) Example

`mergeInsert` upserts rows by key. Installing an RTE write spec routes those upserts through
LanceDB's MemWAL (write-ahead log + in-memory memtable), and queries then read the fresh rows
before they are compacted into the base table:

```java
try (Table table = connection.openTable("items").get()) {
    table.setUnenforcedPrimaryKey(List.of("id")).get();
    table.enableRte(new RteWriteSpec(
            new RteSharding.Bucket("id", 16), // or new RteSharding.Identity(col) / new RteSharding.Unsharded()
            null,                             // maintain every existing index
            Map.of())).get();

    // Empty `on` defaults to the primary key. Every row of one call must hit the same shard.
    MergeResult written = table.mergeInsert(
            List.of("{\"id\": 7, \"name\": \"fresh\"}"),
            Lancedb.mergeInsertUpsertOptions(List.of())).get();

    // Reads go through the LSM tiers by default; pass useRte=false to read only the base table.
    List<String> rows = table.queryWithOptions(new QueryOptions("id = 7", null, null, null)).get();

    // LanceDB Cloud/Enterprise only: drive and observe convergence into the base table.
    table.checkpointRte(60_000L).get();
    RteStats stats = table.getRteStats(false).get();
}
```

Only the plain upsert shape is accepted on the MemWAL path (use `useRte=false` on
`MergeInsertOptions` for filtered updates or by-source deletes). `flushRte`, `compactRte`,
`checkpointRte` and `getRteStats` throw `Error.NotSupported` on local tables.

## Try It: `example` module

`bindings/java/example` is a minimal runnable app (`application` plugin) that opens a local LanceDB
database under `example/lancedb-data`, creates a table, and inserts a few rows — see
`example/src/main/java/com/lancedb/example/Main.java`. Run it with:

```bash
./bindings/java/gradlew -p bindings/java :example:run
```

This has been run end-to-end in the environment this was drafted in (JDK 25 via SDKMAN); expect output like:

```text
Opening local LanceDB at .../bindings/java/example/lancedb-data
Inserted 3 rows into table 'items'
All rows:
  {"id":1,"title":"first item","vector":[0.1,0.2,0.3,0.4]}
  ...
Nearest to [0.1, 0.2, 0.3, 0.4]:
  {"id":1,"title":"first item","vector":[0.1,0.2,0.3,0.4],"_distance":0.0}
  ...
```

## Build Prerequisites

You only need these if you are regenerating bindings or building from source in this repository:

- **JDK 22 or newer.** The generator (`uniffi-bindgen-java` 0.4.1) emits code against
  `java.lang.foreign.SymbolLookup` (the Panama FFM API), which is only stable (non-preview) starting with
  JDK 22. [SDKMAN](https://sdkman.io) is the easiest way to install one alongside other JDKs:
  ```bash
  sdk install java 25.0.2-open
  ```
- Rust toolchain for this repository, plus `protoc` (see `../uniffi/README.md`)
- `uniffi-bindgen-java` 0.4.1, matched to the `uniffi` version in `../uniffi/Cargo.toml` (currently `0.31`;
  the two must agree on UniFFI's scaffolding contract version or you'll get
  `UniFFI contract version mismatch` at class-init time)

Install the generator with:

```bash
cargo install uniffi-bindgen-java --git https://github.com/IronCoreLabs/uniffi-bindgen-java.git --tag 0.4.1
```

## Regenerate

From the repository root:

```bash
./bindings/java/gradlew -p bindings/java :lancedb-uniffi:generateJavaBindings
```

The generated Java sources are written to `bindings/java/lancedb-uniffi/build/generated/sources/uniffi/java`
and are not committed to the repository.

The checked-in Gradle default version is `0.1.0-SNAPSHOT`. Release and publish flows can override it with
`-Plancedb.version=<version>`.

## Build And Test

From the repository root:

```bash
./bindings/java/gradlew -p bindings/java :lancedb-uniffi:check
```

`check` generates Java bindings on demand before compiling and testing.

Local builds stage the host `lancedb_uniffi` native library as a classpath resource. Tests also add the
host native output directory to `java.library.path`.

## Release Packaging

Release builds publish one `lancedb-uniffi` jar that contains native libraries for:

- `linux-x86-64`
- `linux-aarch64`
- `darwin-x86-64`
- `darwin-aarch64`
- `win32-x86-64`
- `win32-aarch64`

When prebuilt natives are supplied, `-Plancedb.native.prebuiltDir` must point at a directory laid out like:

```text
<dir>/linux-x86-64/liblancedb_uniffi.so
<dir>/linux-aarch64/liblancedb_uniffi.so
<dir>/darwin-x86-64/liblancedb_uniffi.dylib
<dir>/darwin-aarch64/liblancedb_uniffi.dylib
<dir>/win32-x86-64/lancedb_uniffi.dll
<dir>/win32-aarch64/lancedb_uniffi.dll
```

Pass `-Plancedb.native.rids=<comma-separated prefixes>` to restrict packaging to a subset of the six
platforms above — e.g. a CI matrix that only cross-builds for `linux-x86-64,darwin-aarch64,win32-x86-64`
should pass that same list here, otherwise `prepareNativeLibraries` fails looking for the platforms it
never built. This must include the RID of whatever machine runs the Gradle build itself (host-platform
detection still runs unconditionally).
