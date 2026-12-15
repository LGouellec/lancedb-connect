# kafka-connect-lancedb-sink

A [Kafka Connect](https://kafka.apache.org/documentation/#connect) sink connector that writes
records into [LanceDB](https://lancedb.com) tables, built on top of this repository's
`lancedb-uniffi` Java binding (`com.lancedb:lancedb-uniffi`, see `../bindings/java/README.md`).
This is a standalone Gradle project: `settings.gradle` here declares a
[composite build](https://docs.gradle.org/current/userguide/composite_builds.html) on
`../bindings/java` so that `com.lancedb:lancedb-uniffi` resolves to its `:lancedb-uniffi` project
(native library included) instead of a Maven repository, since that binding isn't published.

**Status: a first-pass bootstrap.** It covers the common case -- append records with an
embedding vector field (either precomputed, or computed by LanceDB itself via one of its
built-in embedding providers; see **LanceDB-computed embeddings** below) into a table per topic,
auto-creating that table's schema on first write -- end-to-end, verified against a real local
LanceDB database (see `src/test/java/com/lancedb/connect/LanceDbSinkTaskIntegrationTest.java`,
including a real HuggingFace model download for the `sentence-transformers` provider). It
inherits the underlying binding's scope and limits (see `../bindings/java/README.md` and
`../bindings/uniffi/README.md`): scalar columns plus one fixed-size float32 vector column, no
updates/deletes/merge-insert from this connector. Treat this as a starting point to build on, not
a finished production connector.

## How it works

- Each Kafka record's value becomes one LanceDB row. The destination table defaults to the
  record's topic name (see `lancedb.table.name.format`).
- Two mutually exclusive ways to get a vector column, selected by `lancedb.embedding.provider`:
  - **`none` (default):** a configured field (`lancedb.vector.field`, default `vector`) is
    expected to already hold the embedding as a list/array of numbers -- computed upstream, by a
    producer or an earlier pipeline stage.
  - **`openai` / `bedrock` / `sentence-transformers`:** LanceDB itself computes the vector column
    from a text field (`lancedb.embedding.source.field`, default `text`) using one of its own
    built-in embedding functions, registered once at task startup. See **LanceDB-computed
    embeddings** below.
- If the destination table doesn't exist yet, it is created automatically (unless
  `lancedb.table.auto.create=false`) with a schema inferred from the first record seen for that
  table -- see `RecordConverter.inferSchema`/`inferScalarSchema`. Supported inferred column types
  are boolean, int32/64, float32/64, string, and (in `none` mode) the vector column; anything else
  (nested structs, non-vector arrays, maps, bytes) fails with a clear error asking you to
  pre-create the table or flatten the field with a transform.
- Record values must be either a `Struct` (a structured Connect schema, e.g. from the Avro or
  Protobuf converters) or a `Map` (schemaless JSON, `JsonConverter` with `schemas.enable=false`).
- Two write paths, selected by `lancedb.rte.enabled`:
  - **`false` (default):** rows are appended with `Table.add()`.
  - **`true`:** rows are upserted with `Table.mergeInsert()` through LanceDB's real-time engine
    (RTE). See **Real-time engine (RTE) upserts** below.
- `put()` blocks on each LanceDB write and only returns once every batch has been committed, so
  Connect only advances offsets past durably-written records -- i.e. at-least-once delivery. On
  the default path, a task restart after a partial failure may re-append already-written rows; on
  the RTE path, redelivered records simply upsert the same key again. Set
  `lancedb.delivery.guarantee=exactly-once` to never append a record twice (see **Exactly-once
  delivery**).
- Tombstones (null record values) are logged and skipped, not deleted from LanceDB.
- With `lancedb.batch.timeout.ms` > 0, records are buffered across `put()` calls instead (see
  **Batching across `put()` calls**); delivery stays at-least-once.
- An existing table's columns can follow the records' schema (`lancedb.schema.evolution`): new
  fields become new columns, and with `add-drop` removed fields are dropped. See **Schema
  evolution** below.

## Configuration

| Property | Default | Description |
|---|---|---|
| `lancedb.uri` | *required* | LanceDB database URI: a local path, an object-store URI (`s3://`, `gs://`, `az://`), or a LanceDB Cloud/Enterprise URI (`db://...`). |
| `lancedb.api.key` | *(none)* | API key for LanceDB Cloud/Enterprise. |
| `lancedb.region` | *(none)* | Region for LanceDB Cloud/Enterprise. |
| `lancedb.host.override` | *(none)* | Endpoint of a self-hosted LanceDB Enterprise cluster (e.g. `https://lancedb.example.com`). Without it, a `db://` URI connects to LanceDB Cloud. |
| `lancedb.table.name.format` | `${topic}` | Destination table name; `${topic}` is replaced with the record's topic. |
| `lancedb.table.auto.create` | `true` | Auto-create a missing destination table, inferring its schema from the first record. |
| `lancedb.vector.field` | `vector` | Name of the record field holding the embedding vector. |
| `lancedb.vector.dimension` | *(inferred)* | Fixed vector dimension; only needed if a table is auto-created and the first record's vector could be null/empty. |
| `lancedb.allow.no.vector.field` | `false` | Accept records whose vector field is missing or null (e.g. the embedding is backfilled later by a feature-engineering job); they are written with a null vector. When `false`, such a record fails the task. If the first record of an auto-created table has no vector, the vector column is sized from `lancedb.vector.dimension`, or left out until a record carries one (with `lancedb.schema.evolution=add`) or the backfill job adds it. Ignored when `lancedb.embedding.provider` is set. |
| `lancedb.batch.size` | `1000` | Max rows per `Table.add()` (or, with RTE, `Table.mergeInsert()`) call; each `put()` batch is chunked into groups of at most this size, per destination table (and per shard with RTE). With `lancedb.batch.timeout.ms` > 0, also the number of buffered records that triggers a write. |
| `lancedb.delivery.guarantee` | `at-least-once` | `at-least-once` or `exactly-once`. With `exactly-once`, appended rows also store their Kafka topic, partition and offset, and records already in the table are skipped. See **Exactly-once delivery**. |
| `lancedb.batch.timeout.ms` | `0` | When > 0, records are buffered across `put()` calls and written once `lancedb.batch.size` records are buffered or the oldest one has waited this long, whichever comes first; a timer writes the buffer even if no further `put()` arrives. `0` disables buffering: every `put()` is written right away. See **Batching across `put()` calls**. |
| `lancedb.connect.timeout.ms` | `30000` | Timeout for opening the LanceDB connection; also bounds the async Bedrock provider registration (see below). |
| `lancedb.request.timeout.ms` | `60000` | Timeout for a single LanceDB operation (open/create table, insert). |
| `lancedb.schema.evolution` | `none` | `none`, `add`, or `add-drop`: whether existing tables gain columns for new record fields (and lose columns for removed ones). See **Schema evolution**. |
| `lancedb.rte.enabled` | `false` | Upsert through LanceDB's real-time engine with `merge_insert` instead of appending with `add`. See **Real-time engine (RTE) upserts**. |
| `lancedb.rte.primary.key` | *(none)* | Required when RTE is enabled. Single record field used as the table's unenforced primary key (upsert key). |
| `lancedb.rte.sharding` | `unsharded` | `unsharded`, `bucket`, or `identity`: how the RTE write spec installed on a table shards rows. |
| `lancedb.rte.sharding.column` | *(primary key)* | Column `bucket`/`identity` sharding routes on. |
| `lancedb.rte.sharding.num.buckets` | *(none)* | Required for `bucket` sharding; in `[1, 1024]`. |
| `lancedb.rte.flush.interval.ms` | `0` | How often each task flushes the RTE tables it has written to. `0` leaves flushing to LanceDB (the cluster on Cloud/Enterprise). See **Real-time engine (RTE) upserts**. |
| `lancedb.rte.maintained.indexes` | *(all)* | Comma-separated index names the RTE keeps up to date in memory. Unset maintains every index the table has; an empty value maintains none. |
| `lancedb.embedding.provider` | `none` | `none`, `openai`, `bedrock`, `sentence-transformers`, `cohere`, `gemini`, or `ibm-watsonx`. See **LanceDB-computed embeddings**. |
| `lancedb.embedding.name` | `default` | Name the embedding function is registered under. |
| `lancedb.embedding.source.field` | `text` | Text field to embed. Only used when `lancedb.embedding.provider` isn't `none`. |
| `lancedb.embedding.dest.field` | *(`{source}_embedding`)* | Name of the computed embedding column. |
| `lancedb.embedding.openai.api.key` | *(none)* | Required when the provider is `openai`. |
| `lancedb.embedding.openai.model` | `text-embedding-ada-002` | `text-embedding-ada-002`, `text-embedding-3-small`, or `text-embedding-3-large`. |
| `lancedb.embedding.openai.api.base` | *(none)* | Overrides the OpenAI base URL, e.g. for Azure OpenAI or a proxy. |
| `lancedb.embedding.openai.org.id` | *(none)* | OpenAI organization ID. |
| `lancedb.embedding.bedrock.model` | `titan-embed-text-v1` | `titan-embed-text-v1` or `cohere-embed-english-v3`. |
| `lancedb.embedding.bedrock.region` | *(AWS default chain)* | AWS region, e.g. `us-east-1`. |
| `lancedb.embedding.bedrock.endpoint.url` | *(none)* | Overrides the Bedrock runtime endpoint. |
| `lancedb.embedding.bedrock.access.key.id` | *(AWS default chain)* | Explicit static AWS access key ID. |
| `lancedb.embedding.bedrock.secret.access.key` | *(AWS default chain)* | Explicit static AWS secret access key; required together with the access key ID. |
| `lancedb.embedding.bedrock.session.token` | *(none)* | AWS session token, for temporary credentials; requires the access key ID/secret to also be set. |
| `lancedb.embedding.sentence-transformers.model` | `all-MiniLM-L6-v2` | HuggingFace `sentence-transformers/{model}` model name. |
| `lancedb.embedding.sentence-transformers.normalize` | `true` | L2-normalize output vectors. |
| `lancedb.embedding.sentence-transformers.dimension` | *(inferred)* | Skips a model inference call to detect the dimension, if already known. |
| `lancedb.embedding.sentence-transformers.revision` | *(none)* | HuggingFace repo revision (branch, tag, or commit). |
| `lancedb.embedding.sentence-transformers.config.path` | `config.json` | Path to the config file inside the HuggingFace repo. |
| `lancedb.embedding.sentence-transformers.tokenizer.path` | `tokenizer.json` | Path to the tokenizer file inside the HuggingFace repo. |
| `lancedb.embedding.sentence-transformers.model.path` | `model.safetensors` | Path to the model weights file inside the HuggingFace repo. |
| `lancedb.embedding.cohere.api.key` | *(none)* | Required when the provider is `cohere`. |
| `lancedb.embedding.cohere.model` | *(none)* | Required when the provider is `cohere`, e.g. `embed-english-v3.0`. |
| `lancedb.embedding.cohere.dimension` | *(none)* | Required when the provider is `cohere` -- Cohere has no fixed model list to infer it from. |
| `lancedb.embedding.cohere.input.type` | `search_document` | `search_document`, `search_query`, `classification`, or `clustering`. |
| `lancedb.embedding.cohere.api.base` | *(none)* | Overrides the default `https://api.cohere.com` base URL. |
| `lancedb.embedding.gemini.api.key` | *(none)* | Required when the provider is `gemini`. |
| `lancedb.embedding.gemini.model` | *(none)* | Required when the provider is `gemini`, e.g. `text-embedding-004`. |
| `lancedb.embedding.gemini.dimension` | *(none)* | Required when the provider is `gemini`. |
| `lancedb.embedding.gemini.task.type` | `RETRIEVAL_DOCUMENT` | See the Gemini API docs for the full list of task types. |
| `lancedb.embedding.gemini.api.base` | *(none)* | Overrides the default `https://generativelanguage.googleapis.com` base URL. |
| `lancedb.embedding.ibm-watsonx.api.key` | *(none)* | Required when the provider is `ibm-watsonx`. |
| `lancedb.embedding.ibm-watsonx.model.id` | *(none)* | Required when the provider is `ibm-watsonx`, e.g. `ibm/slate-125m-english-rtrvr-v2`. |
| `lancedb.embedding.ibm-watsonx.dimension` | *(none)* | Required when the provider is `ibm-watsonx`. |
| `lancedb.embedding.ibm-watsonx.project.id` | *(none)* | Required when the provider is `ibm-watsonx`. |
| `lancedb.embedding.ibm-watsonx.url` | *(none)* | Overrides the default `https://us-south.ml.cloud.ibm.com` watsonx.ai service URL. |
| `lancedb.embedding.ibm-watsonx.iam.url` | *(none)* | Overrides the default `https://iam.cloud.ibm.com/identity/token` IAM token endpoint. |

See `LanceDbSinkConnectorConfig` for the authoritative definitions.


## Batching across `put()` calls

Kafka Connect hands each `put()` whatever the consumer polled, which can be a handful of records
on a quiet topic. Many small writes are costly in LanceDB (one fragment, or one MemWAL append,
per call). Set `lancedb.batch.timeout.ms` to trade a bounded delay for larger writes:

- Records are buffered in the task. After each `put()`, the whole buffer is written if it holds
  at least `lancedb.batch.size` records or its oldest record has waited `lancedb.batch.timeout.ms`;
  otherwise nothing is written yet.
- A timer writes the buffer as soon as its oldest record reaches the timeout, without waiting for
  another `put()` (Connect only calls an idle task's `put()` about once per
  `offset.flush.interval.ms`).
- Offsets are only committed for records written to LanceDB (`preCommit`), so a restart or
  rebalance redelivers whatever was still buffered: delivery stays at-least-once. Buffered records
  of revoked partitions are dropped, for their new owner to read again.
- A timer write that fails with a retriable error is retried after another timeout; any other
  failure fails the task on its next `put()` or offset commit.
- `0` (default) disables buffering: every `put()` is written right away, chunked by
  `lancedb.batch.size`.

## Exactly-once delivery

Kafka Connect commits a sink's offsets to Kafka separately from the sink's own writes, so after a
crash or rebalance it redelivers whatever was written since the last commit. On the default
append path, that writes those rows a second time. With `lancedb.delivery.guarantee=exactly-once`,
the connector keeps track of what it wrote in LanceDB itself:

- Every appended row also gets three columns: `_kafka_topic`, `_kafka_partition` and
  `_kafka_offset`, the record's source coordinates (before any SMT renamed its topic). They are
  part of the row, so they are committed in the same LanceDB commit as the data, never apart from
  it. Auto-created tables get them; existing tables have them added (older rows hold nulls).
- When a partition's records first reach a table after the task starts or is assigned the
  partition, the task reads back the highest `_kafka_offset` of that partition in the table, and
  skips every record at or below it. It only searches from the first offset Connect delivers (the
  committed one), so usually only the rows written since the last offset commit are read: one
  filtered count, plus one small query when it finds any.
- Rows of one partition are always written to a table in offset order, and each `Table.add()` is
  atomic. The highest offset in the table is therefore exactly how far that partition got, even
  after a failure halfway through a `put()`.
- The watermark lives per destination table, so SMTs that route one partition's records to several
  tables are handled.
- Schema evolution (`add-drop`) never drops the three columns.

Things to know:

- **Replaying on purpose:** rewinding the consumer group no longer rewrites rows that are still in
  the table; they are skipped. To reload, delete those rows (e.g. by `_kafka_offset`) or write to a
  new table.
- **Two writers for one partition:** exactly-once assumes a partition is written by one task at a
  time, which Kafka Connect ensures, except for a "zombie" task on a worker that was cut off from
  the group but still reaches LanceDB. LanceDB has no conditional commit to fence it off.
- **Timeouts:** if a write times out (`lancedb.request.timeout.ms`) but LanceDB still commits it
  afterwards, the retry may not see it yet and append it again. Keep the request timeout well
  above your write latency.
- **RTE (`lancedb.rte.enabled=true`):** no columns are added. Upserts on the primary key are
  already idempotent: redelivered records are re-applied in order, so the final rows are the same.
  Readers may briefly see an older value while a replay catches up.

## LanceDB-computed embeddings

Instead of shipping a precomputed vector on every record, set `lancedb.embedding.provider` to
one of `lancedb-uniffi`'s `EmbeddingRegistry` provider functions (see
`../bindings/uniffi/README.md`) and point `lancedb.embedding.source.field` at a plain text
column. The task registers the function once in `start()`, auto-create builds the table with an
embedding column via `Connection.createEmptyTableWithEmbeddings`, and every `Table.add()` after
that recomputes the column from the source text automatically -- inside `lancedb-uniffi`, not
this connector. See `config/lancedb-sink-openai-embedding.properties` for a runnable
standalone-worker config.

`openai`, `bedrock`, and `sentence-transformers` are backed by real Rust implementations in the
`lancedb` crate. `cohere`, `gemini`, and `ibm-watsonx` have no Rust implementation anywhere in
`lancedb` (only in its Python SDK) -- `lancedb-uniffi` calls each of those provider's REST APIs
directly, and each requires an explicit `lancedb.embedding.<provider>.dimension`, since none of
the three has a small fixed model list the way OpenAI/Bedrock do, and none offers a way to
discover a model's output size without spending a real (billed) request.

```properties
value.converter.schemas.enable=false
lancedb.uri=/tmp/lancedb-connect-data
lancedb.embedding.provider=openai
lancedb.embedding.source.field=title
lancedb.embedding.openai.api.key=${file:/opt/kafka/secrets.properties:openai.api.key}
lancedb.embedding.openai.model=text-embedding-3-small
```

Notes:

- **Custom embedding functions aren't exposed here.** `EmbeddingRegistry.register(name,
  EmbeddingFunction)` (a Java callback interface) exists in the binding for exactly that, but this
  connector only wires up the six built-in providers -- if you need a custom one (or one of the
  many other providers LanceDB's Python SDK supports but has no Rust equivalent for --
  HuggingFace, Jina, VoyageAI, Instructor, Ollama, CLIP/OpenCLIP, ImageBind, Colpali, ...),
  implement `SinkTask` around the binding directly, or ask for it to be added here.
- **`sentence-transformers` blocks `start()`** the first time (downloading a model from
  HuggingFace; cached afterwards) and runs CPU-only inference on every write -- expect materially
  higher per-record latency than `openai`/`bedrock`, and budget task startup time accordingly.
- **Registration isn't persisted.** Every task restart re-registers the function in `start()`, so
  this works transparently across restarts; a *different* process opening the same table (e.g. a
  read path) needs to register the same provider under the same name before it can call
  `Table.add()` on that table itself.
- **`lancedb.vector.field`/`lancedb.vector.dimension` are ignored** whenever
  `lancedb.embedding.provider` isn't `none`.

## Schema evolution

By default (`lancedb.schema.evolution=none`) an existing table is never altered: record fields
with no matching column are silently ignored, and columns with no matching field are written as
null. To make the table follow the records instead:

```properties
lancedb.schema.evolution=add-drop
```

- **When:** on the first record for each table after a task starts, and again whenever a
  record's shape changes -- its Connect schema, or for schemaless JSON its set of field names.
  Records whose shape was already reconciled cost a single equality check.
- **`add`:** each top-level field with no matching column is added as a nullable column (existing
  rows read null). Types are inferred as for auto-create. A schemaless field that is null on the
  record is retried on a later record; a field of an unsupported type (nested struct, bytes,
  ...) is skipped with a warning.
- **`add-drop`:** additionally drops every column whose field is gone from the record's schema,
  together with its data. This only applies to records with a declared Connect schema (`Struct`,
  e.g. Avro/Protobuf/JSON Schema); a schemaless JSON record missing a key is never taken as a
  reason to drop a column. The vector column, the embedding source/destination columns and the
  RTE primary key and sharding columns are never dropped.
- **Type changes** of an existing field are logged, not applied: LanceDB can't change a column's
  type in place.
- When a batch mixes schema versions, all alterations are applied before the batch is written.
  On the RTE path, the open shard writer is flushed and closed before the table is altered.
- With several tasks, each one reconciles independently; alterations are idempotent in effect, but
  a task can fail once on a column another task just added or dropped and then succeed on retry.

## Real-time engine (RTE) upserts

With `lancedb.rte.enabled=true` the connector writes through LanceDB's MemWAL (LSM) write path:
rows are upserted on a primary key, are durable in a write-ahead log as soon as `put()` returns,
and are visible to queries before being compacted into the base table.

```properties
lancedb.rte.enabled=true
lancedb.rte.primary.key=id
# Optional: spread writes over shards.
lancedb.rte.sharding=bucket
lancedb.rte.sharding.num.buckets=16
# Optional: flush every 5 s instead of leaving it to LanceDB.
lancedb.rte.flush.interval.ms=5000
```

- The first time a task writes to a table without an RTE write spec, it sets
  `lancedb.rte.primary.key` as the table's unenforced primary key and installs a write spec built
  from the `lancedb.rte.sharding*` and `lancedb.rte.maintained.indexes` settings. A table that
  already has a spec keeps it (including its own primary key); the connector routes by the spec
  actually installed.
- Auto-created tables get a non-nullable primary key column.
- Each `merge_insert` call must target a single shard, so every `put()` batch is grouped per shard
  first (for `bucket` sharding, with the same Murmur3 hash Lance uses). A table handle keeps one
  shard writer open at a time and closes it (flushing it) when switching shards, so `bucket` and
  `identity` sharding cost one writer switch per shard touched by each `put()`. `unsharded` is
  the cheapest option for a single task.
- Not compatible with `lancedb.embedding.provider`: `merge_insert` doesn't compute embedding
  columns, so records must carry their own vector.
- Tombstones are still skipped: the RTE write path only supports upserts, not deletes.
- **Flushing** (`lancedb.rte.flush.interval.ms`): with the default `0` the connector never
  flushes and LanceDB decides when to: on LanceDB Cloud/Enterprise the cluster, otherwise the
  MemWAL writer's own thresholds. With a positive interval, each task flushes every RTE table it
  has written to since its last flush, at most once per interval, including while no records
  arrive:
  - On LanceDB Cloud/Enterprise (`db://` URIs) it calls `flush_rte`, which seals the table's
    memtables into L0.
  - Elsewhere `flush_rte` is not supported, so the task drains and closes its shard writer instead
    (`close_rte_writers`; it reopens on the next write). Until then, rows are durable in the
    write-ahead log but other processes don't see them.

  A failed flush is logged and retried on the next interval rather than failing the task: the
  rows are already durable in the write-ahead log, so nothing is lost.
- Compaction into the base table (`compact_rte`/`checkpoint_rte`) is not driven by the
  connector.

## Try it locally

Build the connector and assemble a `plugin.path`-ready directory (connector jar plus every
runtime dependency it needs -- see the `bundlePlugin` task in `build.gradle`). Run from this
directory:

```sh
./gradlew assemble
```

This writes `build/plugin/kafka-connect-lancedb-sink/`. Point a Connect worker's `plugin.path`
at its parent directory (`kafka-connect-lancedb-sink/build/plugin`), then start standalone
Connect against a running Kafka broker with the sample config in `config/lancedb-sink.properties`:

```sh
connect-standalone.sh /path/to/worker.properties \
    kafka-connect-lancedb-sink/config/lancedb-sink.properties
```

Or, against a distributed worker, `POST` a connector config built from the same properties to
`http://<worker>:8083/connectors`.

### With Docker

`docker/` has a docker-compose stack with a KRaft Kafka broker and a Connect worker that has this
connector installed. The worker image builds the native library for Linux and runs on JDK 25.
Run `docker/test.sh` for an end-to-end smoke test; see `docker/README.md` for details.

## Build and test

Run from this directory:

```sh
./gradlew check
```

`LanceDbSinkConnectorConfigTest` and `RecordConverterTest` are pure unit tests.
`LanceDbSinkTaskIntegrationTest` drives the real `lancedb-uniffi` native library against a
temporary local LanceDB database -- like `:lancedb-uniffi`'s own tests, this requires the crate
to build for the host platform (`cargo build -p lancedb-uniffi`; see `../bindings/uniffi/README.md`
for prerequisites), which the composite build on `../bindings/java` triggers automatically. Its
`sentence-transformers` embedding provider case is opt-in (downloads a real model from
HuggingFace): `./gradlew test -DlancedbTestSentenceTransformers=true`.

## Known limitations / next steps

- **One vector field per table.** Multi-vector tables aren't handled.
- **Upserts only with RTE, no deletes.** On the default path records only ever get appended; a
  topic that emits updates for the same logical entity accumulates duplicate rows unless
  `lancedb.rte.enabled=true`. Tombstones are skipped on both paths.
- **Auto-created and evolved columns are nullable** (except the RTE primary key). Schema inference
  doesn't carry over any not-null constraint from the source schema, and schema evolution
  doesn't change column types or rename columns (a rename shows up as a drop plus an add).
- **No dead-letter queue.** A record that fails to convert (unsupported type, mismatched schema
  against an already-created table, ...) fails the task; Connect's own
  `errors.tolerance`/DLQ SMT machinery is the way to handle that today, not something this
  connector implements itself.
- **No Single Message Transform bundled** for flattening nested records into the scalar-plus-vector
  shape auto-create needs -- pair this connector with `org.apache.kafka.connect.transforms.Flatten`
  or a custom SMT for deeply nested payloads.
