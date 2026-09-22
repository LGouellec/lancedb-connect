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
  options, manifest mode, read consistency interval, and HTTP client tuning (timeouts, retries, TLS,
  headers) via `ClientConfig`. Not exposed: `embedding_registry` (needs Arrow-array callback interfaces —
  a materially bigger feature), `session` (a live Rust object, not FFI-safe data), `database_options` (its
  own key/value pairs are already reachable via `storage_options`), and `aws_creds` (deprecated upstream in
  favor of `storage_options`).
- **Tables**: create (with or without initial rows), open, rename, drop, drop-all, list names.
- **Rows**: `add` / `add_with_options` (append vs. overwrite), `delete`, `update` / `update_with_options`.
- **Querying**: plain filtered scans and vector search, both with a `_with_options` variant for filter,
  projection, limit, probing, refine factor, and distance metric.
- **Indexing**: `create_index` / `create_index_with_options` for BTree, Bitmap, FTS, and the IVF-Flat/PQ/SQ
  and IVF-HNSW-PQ vector index families; `drop_index`, `list_indices`.
- **Versioning**: `version`, `checkout`, `checkout_latest`.

## What's not covered yet

- Arrow data crosses the FFI boundary as one JSON object string per row (see `src/convert.rs`), not as
  Arrow IPC — simplest for a first draft across every target language, but it costs a JSON encode/decode
  and doesn't support every Arrow type (see `types::DataType` for the current subset: bool, int32/64,
  float32/64, utf8, and a fixed-size float32 vector). Binary/list/struct/timestamp columns aren't
  representable yet.
- Query results are collected into memory in one call rather than streamed; there's no `DbIterator`-style
  incremental cursor yet (unlike SlateDb's `scan`/`DbIterator`).
- Embeddings, merge-insert, table cloning/branching, blob columns, and the scalar index long-tail
  (R-tree, N-gram, bloom filter, label-list) aren't exposed. Nor is a custom `HeaderProvider` on
  `ClientConfig` (also a callback interface) or a shared `session` — see the note on `ConnectOptions`
  above.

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
