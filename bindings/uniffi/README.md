# lancedb-uniffi

[UniFFI](https://mozilla.github.io/uniffi-rs/) bindings for [LanceDB](https://lancedb.com), modeled after
[SlateDB's `bindings/uniffi` crate](https://github.com/slatedb/slatedb/tree/main/bindings/uniffi) (see
`../../SPEC.md`): same crate layout, same `Foo` / `Foo_with_options` method pairing for optional
configuration, and the same "options record" vs. "stateful builder" split (a plain-data record when every
option is a value; a `Mutex`-guarded object only when construction needs callback objects — this draft
doesn't need one).

LanceDB already ships official Rust, Python and TypeScript SDKs, so this crate's job is to reach the
languages UniFFI adds on top of those. See `uniffi.toml` for the currently configured targets (Go, JVM,
Swift, .NET).

## Status: draft, but built and exercised

This is a first pass covering the core CRUD + vector-search surface. `cargo build --release` succeeds here
against `lancedb 0.39.0`, and the Java binding under `../java` has been generated and run end-to-end against
the resulting library (see its README's test list). Two things to know if you're building fresh:

- `lance-encoding`/`lance-file`'s build scripts need `protoc` on `PATH` (`brew install protobuf` on macOS).
- `lancedb`'s `remote` feature must be enabled (see `Cargo.toml`) — `ConnectBuilder::api_key`/`region`, which
  `builder.rs` calls, are gated behind it, and without it `lancedb` 0.39.0 itself fails to compile (its own
  `job.rs` references `Error::Http`, which is *also* gated behind `remote` — an upstream inconsistency, not
  something this crate can route around).

```sh
cargo build --release
cargo test
```

## What's covered

- **Connecting**: `connect` / `connect_with_options`, exposing most of `lancedb::ConnectBuilder`: API
  key/region/host overrides and OAuth config for LanceDB Cloud/Enterprise, storage and namespace-client
  options, manifest mode, read consistency interval, HTTP client tuning (timeouts, retries, TLS, headers)
  via `ClientConfig`, and a custom `EmbeddingRegistry`. Not exposed: `session` (a live Rust object, not
  FFI-safe data), `database_options` (its own key/value pairs are already reachable via
  `storage_options`), and `aws_creds` (deprecated upstream in favor of `storage_options`).
- **Tables**: create (with or without initial rows, with or without embedding columns), open, rename,
  drop, drop-all, list names.
- **Rows**: `add` / `add_with_options` (append vs. overwrite), `delete`, `update` / `update_with_options`.
- **Querying**: plain filtered scans and vector search, both with a `_with_options` variant for filter,
  projection, limit, probing, refine factor, and distance metric. BM25 full-text search
  (`full_text_search` / `full_text_search_with_options`, over an FTS index) and hybrid search
  (`hybrid_search`: vector + full-text, merged by a reranker).
- **Reranking** (`src/reranker.rs`): an opaque `Reranker` passed via `HybridQueryOptions::reranker`,
  built with one of:
  - `Reranker::rrf(k)`: `lancedb`'s own Reciprocal Rank Fusion (`k` defaults to 60) -- also what
    `hybrid_search` uses when no reranker is given;
  - `Reranker::linear_combination(weight)`: `weight * (1 - vector_distance) + (1 - weight) * fts_score`
    over the normalized sub-query scores (`weight` defaults to 0.7), like the Python SDK's
    `LinearCombinationReranker`;
  - `Reranker::cohere(CohereRerankerConfig)`: Cohere's Rerank API (`/v2/rerank`, default model
    `rerank-v3.5`), called directly with `reqwest` like the Cohere embedding provider -- the `lancedb`
    crate has no Rust implementation of it;
  - `Reranker::custom(CustomReranker)`: a foreign-implemented `with_foreign` trait that receives the query
    and the merged candidates (`RerankCandidate`: JSON row plus normalized vector distance / FTS score)
    and returns one score per candidate -- the hook for cross-encoders or other reranking APIs. It is
    called on a blocking thread (`spawn_blocking`), so it may block.

  `HybridQueryOptions::normalize` picks `NormalizeMethod::Score` (default) or `Rank`. Hybrid results
  carry `_relevance_score` and drop `_rowid`/`_distance`/`_score` (after `lancedb` merges the two result
  sets those columns mix both sub-queries' values). `lancedb` 0.39.0 only reranks hybrid search, so
  plain vector or full-text searches can't take a reranker. Its min-max normalization maps tied
  sub-query scores to 0, so rows with equal BM25 scores contribute nothing to a score-based reranker.
- **Indexing**: `create_index` / `create_index_with_options` for BTree, Bitmap, FTS, and the IVF-Flat/PQ/SQ
  and IVF-HNSW-PQ vector index families; `drop_index`, `list_indices`.
- **Versioning**: `version`, `checkout`, `checkout_latest`.
- **Schema evolution**: `add_columns(fields)` adds nullable columns filled with nulls for existing
  rows; `drop_columns(columns)` removes columns and their data. Both return the commit version.
- **Merge-insert and MemWAL / real-time engine (RTE)** (`src/rte.rs`): `Table::merge_insert(rows_json,
  MergeInsertOptions)` covers matched-update (optionally filtered), not-matched-insert, and
  not-matched-by-source-delete; `merge_insert_upsert_options(on)` builds the plain upsert. On top of it,
  LanceDB's MemWAL LSM write path:
  - `set_unenforced_primary_key` (the MemWAL dedups upserts by it), then `enable_rte` with an
    `RteWriteSpec` -- `RteSharding::Bucket { column, num_buckets }` / `Identity { column }` /
    `Unsharded`, the indexes the memtable maintains, and `ShardWriter` config defaults.
    `get_rte_spec` / `disable_rte` read and remove it; `close_rte_writers` drains the
    cached shard writers.
  - Once a spec is set, upserts are LSM appends (only the upsert shape is accepted, and each call must
    target a single shard; `MergeResult::num_rows` is the only populated count), and queries read
    through the LSM tiers so un-compacted rows are visible. `use_rte` on `MergeInsertOptions` and on
    every query option record forces (`true`) or bypasses (`false`) that routing.
  - Remote (LanceDB Cloud/Enterprise RTE) tables only: `flush_rte`, `compact_rte`,
    `checkpoint_rte(timeout_millis)` (flush + compact to convergence) and `get_rte_stats` (per-bucket
    memtables, L0 generations, WAL positions). On a local table these return `Error::NotSupported`.
  - `merge_insert` does not compute embedding columns (unlike `add`), so rows must supply them.
- **Embeddings** (`src/embedding.rs`): an `EmbeddingRegistry` of named, foreign-implemented
  `EmbeddingFunction`s (a UniFFI `with_foreign` trait — the foreign side supplies the actual
  text-to-vector logic, e.g. calling an embedding model or API). Register one, then reference it by
  name from `Connection::create_table_with_embeddings` / `create_empty_table_with_embeddings`; every
  later `Table::add` on that table recomputes the embedding column from its source column
  automatically (that wiring is `lancedb::Table::add`'s own, not this binding's). Reach a
  connection's or table's registry with `Connection::embedding_registry` / `Table::embedding_registry`.
  Only UTF-8 (text) source columns are supported — `lancedb::embeddings::EmbeddingFunction` itself is
  generic over any Arrow type, but text-to-vector is the overwhelmingly common case and avoids needing
  a general Arrow-array FFI bridge. The registry lives only in this process's memory (not persisted
  with the database), and `compute_query_embeddings` is defined for API parity but not yet invoked
  anywhere — `lancedb` 0.39.0 itself doesn't wire text queries into `Table::vector_search`.
- **Built-in embedding providers** (`src/embedding_providers.rs`), backported from
  `lancedb::embeddings`: `EmbeddingRegistry::register_openai`, `register_bedrock`, and
  `register_sentence_transformers` build one of `lancedb`'s own `EmbeddingFunction`
  implementations from FFI-safe config and register it directly -- no foreign `EmbeddingFunction`
  or Java-side round-trip needed.
  - `register_openai`: sync, takes an API key, model choice (`OpenAiEmbeddingModel`), and
    optional base URL/org override. Enables the `lancedb` `openai` feature (`async-openai`;
    `reqwest` is already pulled in by `remote`).
  - `register_bedrock`: **async** (`aws_config`'s config loader is async) -- takes a model
    choice (`BedrockEmbeddingModel`), region, optional endpoint override, and optional static
    credentials (falling back to the standard AWS provider chain when absent). Builds an
    `aws_sdk_bedrockruntime::Client` internally, since `BedrockEmbeddingFunction::new` takes a
    live client that isn't FFI-safe. Enables the `lancedb` `bedrock` feature and adds direct
    `aws-config`/`aws-sdk-bedrockruntime` dependencies.
  - `register_sentence_transformers`: sync but **blocks the calling thread**, downloading a
    model from HuggingFace Hub on first use (cached afterwards by `hf-hub`) and loading it via
    `candle`. CPU inference only. Rejects a model whose output dtype isn't `Float32` (this
    binding's `DataType::Vector` is always a fixed-size list of `Float32`). Enables the
    `lancedb` `sentence-transformers` feature (`candle-core`/`candle-transformers`/`hf-hub`/
    `tokenizers`) -- by far the heaviest of the three: it meaningfully grows the compiled
    native library and increases cross-platform build risk for the six targets `../java`
    packages prebuilt natives for (see its README's **Release Packaging**).
- **Additional embedding providers** (`src/embedding_providers.rs`), calling each provider's
  REST API directly with `reqwest`: `EmbeddingRegistry::register_cohere`, `register_gemini`, and
  `register_ibm_watsonx`. Unlike the four above, none of these have a Rust implementation
  anywhere in the `lancedb` crate (LanceDB's Python SDK has many more embedding integrations --
  Cohere, Gemini, IBM watsonx, HuggingFace, Jina, VoyageAI, Instructor, Ollama, CLIP/OpenCLIP,
  ImageBind, Colpali, ... -- but all of that lives in Python code with no Rust equivalent to
  backport), so the functions backing these three are written from scratch here. All three are
  **sync** and make no network call at registration time -- only at the first `Table::add` (or a
  manual `compute_query_embeddings` call), same as `register_openai`.
  - `register_cohere` / `register_gemini` / `register_ibm_watsonx`: take an API key, a model
    name as a free-form string (none of the three have a small fixed model list the way
    OpenAI/Bedrock do), and a **required** `dimension` -- there's no API to discover a model's
    output dimension without spending a real (billed) request, so this binding never makes one
    itself; callers must supply the right value for their chosen model. `register_ibm_watsonx`
    also requires a `project_id`, and exchanges the given API key for a short-lived IBM Cloud
    IAM bearer token on every embedding call (no caching in this first pass -- one call happens
    per `Table::add` batch, not per row).
  - No new Cargo features: `reqwest` (already a transitive dependency via `lancedb`'s own
    `openai`/`remote` features) is declared directly in `Cargo.toml` so its version is pinned by
    this crate too.

## What's not covered yet

- Arrow data crosses the FFI boundary as one JSON object string per row (see `src/convert.rs`), not as
  Arrow IPC — simplest for a first draft across every target language, but it costs a JSON encode/decode
  and doesn't support every Arrow type (see `types::DataType` for the current subset: bool, int32/64,
  float32/64, utf8, and a fixed-size float32 vector). Binary/list/struct/timestamp columns aren't
  representable yet.
- Query results are collected into memory in one call rather than streamed; there's no `DbIterator`-style
  incremental cursor yet (unlike SlateDb's `scan`/`DbIterator`).
- Table cloning/branching, blob columns, and the scalar index long-tail (R-tree, N-gram,
  bloom filter, label-list) aren't exposed. Nor is a custom `HeaderProvider` on `ClientConfig` (also a
  callback interface) or a shared `session` — see the note on `ConnectOptions` above.

## Generating bindings

Build the cdylib, then run the matching `uniffi-bindgen-<language>` plugin in library mode (exact flags
vary slightly per plugin — this is what `uniffi-bindgen-java` 0.4.1 takes; see `../java/README.md` for the
Java path end-to-end):

```sh
cargo build --release
uniffi-bindgen-java generate \
  --config bindings/uniffi/uniffi.toml \
  --out-dir /tmp/lancedb-java-out \
  target/release/liblancedb_uniffi.dylib
```

The `uniffi-bindgen-<language>` tool's `uniffi_bindgen` version and this crate's `uniffi` dependency must
agree on UniFFI's scaffolding contract version, or the generated code fails at class-init time with
`UniFFI contract version mismatch`. `uniffi-bindgen-java` 0.4.1 needs `uniffi = "0.31"` (already set in
`Cargo.toml`); check the same for Go/Swift/.NET plugins before assuming they'll work against this crate
unmodified.
