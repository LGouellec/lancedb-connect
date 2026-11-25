# Docker test stack

A local stack for trying the LanceDB sink connector end to end:

- **`kafka`**: a single-node KRaft broker (`apache/kafka:4.1.0`). Containers reach it at
  `kafka:9092`; host clients at `localhost:9094`.
- **`connect`**: a Kafka Connect distributed worker (Kafka 4.1.0 on JDK 25) with the connector
  installed, REST API at `http://localhost:8083`. LanceDB tables are written to `/data/lancedb`,
  bind-mounted to `./lancedb-data` so you can open them from the host.

The `connect` image is built from source by `Dockerfile`. It doesn't use a stock Connect image
for two reasons:

- `lancedb-uniffi` uses the Panama FFM API, so the worker needs JDK 22+. The `apache/kafka` and
  Confluent images ship JDK 17 or 21.
- The native library has to be compiled for Linux. A plugin bundle built on macOS only contains
  a `.dylib`.

The build compiles the `lancedb-uniffi` Rust crate in release mode and installs
`uniffi-bindgen-java`. It then runs this project's `./gradlew assemble` against that library.

## Quick start

From this directory:

```sh
./test.sh          # build, start, register the connector, produce 20 records, verify, stop
KEEP=1 ./test.sh   # same, but leave the stack running afterwards
```

`test.sh` uses `docker compose`, or `podman compose` when there is no `docker` CLI (set `COMPOSE`
to override). With Podman, give the machine enough memory for the Rust build first, e.g.
`podman machine stop && podman machine set --memory 12288 && podman machine start`. Use
`podman compose` in place of `docker compose` in the commands below.

`test.sh` passes once the connector's consumer group has committed every produced record.
The task only commits offsets after `Table.add()` has written the rows, so a zero lag means the
rows are in LanceDB. The script also checks that `lancedb-data/items.lance` was created. If the
`lancedb` Python package is installed on the host, it prints the row count and a sample vector
search too.

**The first build is slow**: roughly 15-30 minutes, mostly compiling LanceDB. Later builds
reuse BuildKit cache mounts for the Cargo registry, `target/` and Gradle. Give Docker at least
8 GB of memory. If the Rust build is killed for running out of memory, reduce parallelism:

```sh
docker compose build --build-arg CARGO_BUILD_JOBS=2
```

## Manual use

```sh
docker compose up -d --build --wait

# Create the topic, then register a connector (any file in connectors/).
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic items
curl -X PUT -H 'Content-Type: application/json' \
    --data @connectors/lancedb-sink.json \
    http://localhost:8083/connectors/lancedb-sink/config

# Produce a record.
echo '{"id": 1, "title": "hello", "vector": [0.1, 0.2, 0.3, 0.4]}' \
    | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server localhost:9092 --topic items

# Inspect.
curl -s http://localhost:8083/connectors/lancedb-sink/status
docker compose logs -f connect

docker compose down          # stop (tables in ./lancedb-data are kept)
```

## Connector configs

| File | Topic | Vector column |
|---|---|---|
| `connectors/lancedb-sink.json` | `items` | Precomputed `vector` field on each record. |
| `connectors/lancedb-sink-sentence-transformers.json` | `articles` | Computed by LanceDB from `title` with a local sentence-transformers model. No API key needed, but the task downloads the model from HuggingFace on startup. |
| `connectors/lancedb-sink-openai.json` | `articles-openai` | Computed by LanceDB from `title` with OpenAI. Export `OPENAI_API_KEY` before `docker compose up`; the config reads it through the worker's `env` config provider. |

| `connectors/lancedb-sink-rte.json` | `items-rte` | Precomputed `vector` field. Rows are upserted on `id` through the real-time engine (`merge_insert`) instead of appended, and new record fields become new columns (`lancedb.schema.evolution=add`). The task flushes every 5 s (`lancedb.rte.flush.interval.ms`), so the rows become visible from the host shortly after they're written. |

| `connectors/lancedb-sink-enterprise.json` | `items-enterprise` | Precomputed `vector` field, written to a LanceDB Enterprise cluster instead of the local directory. See **LanceDB Enterprise** below. |

For the embedding configs, produce records with a `title` text field and no `vector`, e.g.
`{"id": 1, "title": "a quick brown fox"}`.

For the RTE config, produce the same `id` twice to see an upsert rather than a second row, and add
a field to see the table gain a column:

```sh
printf '%s\n' \
    '{"id": 1, "title": "first",  "vector": [0.1, 0.2, 0.3, 0.4]}' \
    '{"id": 1, "title": "update", "vector": [0.1, 0.2, 0.3, 0.4], "price": 9.5}' \
    | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server localhost:9092 --topic items-rte
```

## LanceDB Enterprise

`connectors/lancedb-sink-enterprise.json` writes to a LanceDB Enterprise cluster rather than to
`./lancedb-data`. The connection settings come from the `connect` container's environment,
through the worker's `env` config provider, so the API key never appears in the connector
config or in `GET /connectors` output:

| Variable | Default | Description |
|---|---|---|
| `LANCEDB_URI` | `db://kafka-connect` | Database URI on the cluster. |
| `LANCEDB_API_KEY` | *(empty)* | API key for the cluster. |
| `LANCEDB_REGION` | `us-east-1` | Region. |
| `LANCEDB_HOST_OVERRIDE` | *(empty)* | The cluster's endpoint, e.g. `https://lancedb.example.com`. Leave it empty to target LanceDB Cloud instead. Use `http://host.docker.internal:<port>` for a cluster port-forwarded to your machine. |

Set them in your shell or in a `.env` file next to `docker-compose.yml`, then (re)create the
worker so it picks them up:

```sh
cat > .env <<'EOF'
LANCEDB_URI=db://kafka-connect
LANCEDB_API_KEY=sk_...
LANCEDB_REGION=us-east-1
LANCEDB_HOST_OVERRIDE=https://lancedb.example.com
EOF

docker compose up -d --build --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists --topic items-enterprise
curl -X PUT -H 'Content-Type: application/json' \
    --data @connectors/lancedb-sink-enterprise.json \
    http://localhost:8083/connectors/lancedb-sink-enterprise/config

echo '{"id": 1, "title": "hello", "vector": [0.1, 0.2, 0.3, 0.4]}' \
    | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server localhost:9092 --topic items-enterprise
curl -s http://localhost:8083/connectors/lancedb-sink-enterprise/status
```

To upsert through the real-time engine on the cluster, add the `lancedb.rte.*` settings from
`connectors/lancedb-sink-rte.json` to this config. On a cluster you can leave out
`lancedb.rte.flush.interval.ms` (or set it to `0`) to let the cluster decide when to flush.

## Files

- `Dockerfile`: multi-stage build (Rust + JDK builder, then a JDK 25 JRE runtime with the Kafka
  distribution). Its build context is the repository root, and the root `.dockerignore` keeps
  host build outputs out of that context.
- `connect-distributed.properties`: the worker config baked into the image.
- `docker-compose.yml`, `test.sh`, `connectors/*.json`: the stack, the smoke test, and the
  sample connector configs.
