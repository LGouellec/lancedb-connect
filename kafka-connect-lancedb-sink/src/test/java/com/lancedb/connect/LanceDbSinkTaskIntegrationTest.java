package com.lancedb.connect;

import com.lancedb.uniffi.Connection;
import com.lancedb.uniffi.Lancedb;
import com.lancedb.uniffi.QueryOptions;
import com.lancedb.uniffi.RteSharding;
import com.lancedb.uniffi.RteWriteSpec;
import com.lancedb.uniffi.Table;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises {@link LanceDbSinkTask} end-to-end against a real local LanceDB database: this is
 * the same native {@code lancedb-uniffi} library and generated Java bindings the connector ships
 * with, not a mock.
 */
class LanceDbSinkTaskIntegrationTest {

    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(30, TimeUnit.SECONDS);
    }

    private static SinkRecord record(String topic, long offset, Map<String, Object> value) {
        return new SinkRecord(topic, 0, null, null, null, value, offset);
    }

    @Test
    void autoCreatesTableAndAppendsAcrossMultiplePutCalls(@TempDir Path dbDir) throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.toString());
        props.put(LanceDbSinkConnectorConfig.VECTOR_FIELD_CONFIG, "vector");

        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            task.put(List.of(
                    record("items", 0, Map.of(
                            "id", 1,
                            "title", "first item",
                            "vector", List.of(0.1, 0.2, 0.3, 0.4))),
                    record("items", 1, Map.of(
                            "id", 2,
                            "title", "second item",
                            "vector", List.of(0.2, 0.1, 0.4, 0.3)))));

            task.put(List.of(record("items", 2, Map.of(
                    "id", 3,
                    "title", "third item",
                    "vector", List.of(0.9, 0.8, 0.7, 0.6)))));
        } finally {
            task.stop();
        }

        try (Connection connection = await(Lancedb.connect(dbDir.toString()))) {
            assertTrue(await(connection.tableNames()).contains("items"));
            try (Table table = await(connection.openTable("items"))) {
                assertEquals(3L, await(table.countRows()));

                // LanceDB's default vector search limit is 10; with only 3 rows, every row comes
                // back, ordered by distance -- the exact match should be first.
                List<String> nearest = await(table.vectorSearch(new float[] {0.1f, 0.2f, 0.3f, 0.4f}));
                assertEquals(3, nearest.size());
                assertTrue(nearest.get(0).contains("first item"));
            }
        }
    }

    @Test
    void rejectsRecordWithoutVectorByDefault(@TempDir Path dbDir) {
        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.toString());

        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            org.apache.kafka.connect.errors.DataException e = org.junit.jupiter.api.Assertions.assertThrows(
                    org.apache.kafka.connect.errors.DataException.class,
                    () -> task.put(List.of(record("items", 0, Map.of("id", 1, "title", "no vector yet")))));
            assertTrue(e.getMessage().contains(LanceDbSinkConnectorConfig.ALLOW_NO_VECTOR_FIELD_CONFIG));
        } finally {
            task.stop();
        }
    }

    @Test
    void writesNullVectorsWhenAllowedAndAddsTheColumnOnceVectorsArrive(@TempDir Path dbDir) throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.toString());
        props.put(LanceDbSinkConnectorConfig.ALLOW_NO_VECTOR_FIELD_CONFIG, "true");
        props.put(LanceDbSinkConnectorConfig.SCHEMA_EVOLUTION_CONFIG, "add");

        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            // No vector and no configured dimension: the table is created without a vector column.
            task.put(List.of(record("items", 0, Map.of("id", 1, "title", "no vector yet"))));
            try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                    Table table = await(connection.openTable("items"))) {
                assertEquals(
                        List.of("id", "title"),
                        await(table.schema()).stream().map(com.lancedb.uniffi.SchemaField::name).sorted().toList());
            }

            // A later record carries a vector: schema evolution adds the column.
            task.put(List.of(record("items", 1, Map.of("id", 2, "title", "with vector", "vector", List.of(0.1, 0.2)))));
            // And a record without one still goes through, with a null vector.
            task.put(List.of(record("items", 2, Map.of("id", 3, "title", "no vector again"))));
        } finally {
            task.stop();
        }

        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.openTable("items"))) {
            assertEquals(3L, await(table.countRows()));
            assertTrue(await(table.schema()).stream().anyMatch(f -> f.name().equals("vector")));
        }
    }

    @Test
    void createsVectorColumnFromConfiguredDimensionWhenFirstRecordHasNone(@TempDir Path dbDir) throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.toString());
        props.put(LanceDbSinkConnectorConfig.ALLOW_NO_VECTOR_FIELD_CONFIG, "true");
        props.put(LanceDbSinkConnectorConfig.VECTOR_DIMENSION_CONFIG, "2");

        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            task.put(List.of(
                    record("items", 0, Map.of("id", 1, "title", "no vector yet")),
                    record("items", 1, Map.of("id", 2, "title", "with vector", "vector", List.of(0.1, 0.2)))));
        } finally {
            task.stop();
        }

        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.openTable("items"))) {
            assertEquals(2L, await(table.countRows()));
            List<String> nearest = await(table.vectorSearch(new float[] {0.1f, 0.2f}));
            assertTrue(nearest.get(0).contains("with vector"));
        }
    }

    @Test
    void routesRecordsToTablesNamedAfterTheirTopic(@TempDir Path dbDir) throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.toString());

        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            task.put(List.of(
                    record("orders", 0, Map.of("id", 1, "vector", List.of(1.0, 0.0))),
                    record("customers", 0, Map.of("id", 1, "vector", List.of(0.0, 1.0)))));
        } finally {
            task.stop();
        }

        try (Connection connection = await(Lancedb.connect(dbDir.toString()))) {
            List<String> tableNames = await(connection.tableNames());
            assertTrue(tableNames.contains("orders"));
            assertTrue(tableNames.contains("customers"));
        }
    }

    @Test
    void startRegistersOpenAiEmbeddingProviderWithoutValidatingTheApiKey(@TempDir Path dbDir) throws Exception {
        // Constructing the OpenAI embedding function performs no network I/O -- only computing an
        // embedding would -- so registration with a fake key succeeds without a real account.
        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.toString());
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "openai");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_OPENAI_API_KEY_CONFIG, "fake-api-key");

        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        task.stop();
    }

    @Test
    void startRegistersCohereGeminiAndIbmWatsonxProvidersWithoutValidatingCredentials(@TempDir Path dbDir)
            throws Exception {
        // None of these three make a network call at registration time either -- only computing
        // an embedding would -- so fake credentials are enough to exercise the wiring.
        Map<String, String> cohereProps = new HashMap<>();
        cohereProps.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.resolve("cohere").toString());
        cohereProps.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "cohere");
        cohereProps.put(LanceDbSinkConnectorConfig.EMBEDDING_COHERE_API_KEY_CONFIG, "fake-api-key");
        cohereProps.put(LanceDbSinkConnectorConfig.EMBEDDING_COHERE_MODEL_CONFIG, "embed-english-v3.0");
        cohereProps.put(LanceDbSinkConnectorConfig.EMBEDDING_COHERE_DIMENSION_CONFIG, "1024");
        LanceDbSinkTask cohereTask = new LanceDbSinkTask();
        cohereTask.start(cohereProps);
        cohereTask.stop();

        Map<String, String> geminiProps = new HashMap<>();
        geminiProps.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.resolve("gemini").toString());
        geminiProps.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "gemini");
        geminiProps.put(LanceDbSinkConnectorConfig.EMBEDDING_GEMINI_API_KEY_CONFIG, "fake-api-key");
        geminiProps.put(LanceDbSinkConnectorConfig.EMBEDDING_GEMINI_MODEL_CONFIG, "text-embedding-004");
        geminiProps.put(LanceDbSinkConnectorConfig.EMBEDDING_GEMINI_DIMENSION_CONFIG, "768");
        LanceDbSinkTask geminiTask = new LanceDbSinkTask();
        geminiTask.start(geminiProps);
        geminiTask.stop();

        Map<String, String> watsonxProps = new HashMap<>();
        watsonxProps.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.resolve("watsonx").toString());
        watsonxProps.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "ibm-watsonx");
        watsonxProps.put(LanceDbSinkConnectorConfig.EMBEDDING_IBM_WATSONX_API_KEY_CONFIG, "fake-api-key");
        watsonxProps.put(
                LanceDbSinkConnectorConfig.EMBEDDING_IBM_WATSONX_MODEL_ID_CONFIG, "ibm/slate-125m-english-rtrvr-v2");
        watsonxProps.put(LanceDbSinkConnectorConfig.EMBEDDING_IBM_WATSONX_DIMENSION_CONFIG, "768");
        watsonxProps.put(LanceDbSinkConnectorConfig.EMBEDDING_IBM_WATSONX_PROJECT_ID_CONFIG, "fake-project-id");
        LanceDbSinkTask watsonxTask = new LanceDbSinkTask();
        watsonxTask.start(watsonxProps);
        watsonxTask.stop();
    }

    /**
     * Downloads and runs a real local sentence-transformers model from HuggingFace Hub -- opt-in
     * only, since it needs network access and can take a while on first run (cached afterwards by
     * {@code hf-hub}). Enable with {@code -DlancedbTestSentenceTransformers=true}. Unlike OpenAI or
     * Bedrock, this provider needs no credentials, so it is the only one this test drives all the
     * way through a real {@code put()} write.
     */
    @Test
    void autoCreatesTableWithSentenceTransformersEmbeddingAndWritesARow(@TempDir Path dbDir) throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(
                Boolean.getBoolean("lancedbTestSentenceTransformers"),
                "set -DlancedbTestSentenceTransformers=true to run (downloads a real model from HuggingFace)");

        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.toString());
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "sentence-transformers");

        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            task.put(List.of(record("items", 0, Map.of("id", 1, "text", "hello world"))));
        } finally {
            task.stop();
        }

        try (Connection connection = await(Lancedb.connect(dbDir.toString()))) {
            try (Table table = await(connection.openTable("items"))) {
                assertEquals(1L, await(table.countRows()));
                List<String> rows = await(table.query());
                assertEquals(1, rows.size());
                assertTrue(rows.get(0).contains("\"text_embedding\":["), rows.get(0));
            }
        }
    }

    private static Map<String, String> rteProps(Path dbDir) {
        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.toString());
        props.put(LanceDbSinkConnectorConfig.RTE_ENABLED_CONFIG, "true");
        props.put(LanceDbSinkConnectorConfig.RTE_PRIMARY_KEY_CONFIG, "id");
        return props;
    }

    /** Reads every row through the LSM tiers, so un-compacted RTE upserts are visible. */
    private static List<String> lsmRows(Table table) throws Exception {
        return await(table.queryWithOptions(new QueryOptions(null, null, null, null)));
    }

    /**
     * Starts an RTE task with the given flush interval and upserts two rows. They stay in the
     * task's open shard writer, so a separate reader (see {@link #countWithNewReader}) only sees
     * them once the task flushes.
     */
    private static LanceDbSinkTask startTaskAndUpsertTwoRows(Path dbDir, String flushIntervalMs) {
        Map<String, String> props = rteProps(dbDir);
        props.put(LanceDbSinkConnectorConfig.RTE_FLUSH_INTERVAL_MS_CONFIG, flushIntervalMs);
        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        task.put(List.of(
                record("items", 0, Map.of("id", 1, "vector", List.of(1.0, 0.0))),
                record("items", 1, Map.of("id", 2, "vector", List.of(0.0, 1.0)))));
        return task;
    }

    private static int countWithNewReader(Path dbDir) throws Exception {
        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.openTable("items"))) {
            return lsmRows(table).size();
        }
    }

    @Test
    void rteFlushIntervalFlushesOnItsOwnWithoutFurtherPuts(@TempDir Path dbDir) throws Exception {
        LanceDbSinkTask task = startTaskAndUpsertTwoRows(dbDir, "200");
        try {
            // No more put() calls: the task's own timer has to flush.
            int seen = 0;
            for (long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    seen < 2 && System.nanoTime() < deadline; ) {
                Thread.sleep(100);
                seen = countWithNewReader(dbDir);
            }
            assertEquals(2, seen);
        } finally {
            task.stop();
        }
    }

    @Test
    void rteFlushIntervalDoesNotFlushBeforeElapsed(@TempDir Path dbDir) throws Exception {
        LanceDbSinkTask task = startTaskAndUpsertTwoRows(dbDir, "60000");
        try {
            Thread.sleep(500);
            assertEquals(0, countWithNewReader(dbDir));
        } finally {
            task.stop();
        }
    }

    @Test
    void rteFlushIntervalZeroLeavesFlushingToLanceDb(@TempDir Path dbDir) throws Exception {
        LanceDbSinkTask task = startTaskAndUpsertTwoRows(dbDir, "0");
        try {
            Thread.sleep(500);
            assertEquals(0, countWithNewReader(dbDir));
        } finally {
            task.stop();
        }
        // stop() drains the shard writer either way.
        assertEquals(2, countWithNewReader(dbDir));
    }

    @Test
    void flushPendingRteMakesRowsVisibleAndIsIdempotent(@TempDir Path dbDir) throws Exception {
        LanceDbSinkTask task = startTaskAndUpsertTwoRows(dbDir, "60000");
        try {
            task.flushPendingRte();
            assertEquals(2, countWithNewReader(dbDir));
            task.flushPendingRte(); // nothing pending any more
            assertEquals(2, countWithNewReader(dbDir));
        } finally {
            task.stop();
        }
    }

    @Test
    void classicPathLeavesTablesWithoutRteSpec(@TempDir Path dbDir) throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.toString());

        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            task.put(List.of(
                    record("items", 0, Map.of("id", 1, "vector", List.of(1.0, 0.0))),
                    record("items", 1, Map.of("id", 1, "vector", List.of(0.0, 1.0)))));
        } finally {
            task.stop();
        }

        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.openTable("items"))) {
            assertNull(await(table.getRteSpec()));
            // add() appends: both rows with id 1 are kept.
            assertEquals(2L, await(table.countRows()));
        }
    }

    @Test
    void rteUpsertsByPrimaryKeyAcrossPutCalls(@TempDir Path dbDir) throws Exception {
        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(rteProps(dbDir));
        try {
            task.put(List.of(
                    record("items", 0, Map.of("id", 1, "title", "first", "vector", List.of(1.0, 0.0))),
                    record("items", 1, Map.of("id", 2, "title", "second", "vector", List.of(0.0, 1.0)))));
            // Redelivery/update of id 1, a new id 3, and two versions of id 2 in one call.
            task.put(List.of(
                    record("items", 2, Map.of("id", 1, "title", "first v2", "vector", List.of(1.0, 1.0))),
                    record("items", 3, Map.of("id", 2, "title", "second v2", "vector", List.of(0.5, 0.5))),
                    record("items", 4, Map.of("id", 2, "title", "second v3", "vector", List.of(0.5, 0.5))),
                    record("items", 5, Map.of("id", 3, "title", "third", "vector", List.of(0.0, 0.0)))));
        } finally {
            task.stop();
        }

        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.openTable("items"))) {
            RteWriteSpec spec = await(table.getRteSpec());
            assertNotNull(spec);
            assertInstanceOf(RteSharding.Unsharded.class, spec.sharding());

            List<String> rows = lsmRows(table);
            assertEquals(3, rows.size(), rows.toString());
            assertTrue(rows.stream().anyMatch(r -> r.contains("\"first v2\"")), rows.toString());
            assertTrue(rows.stream().anyMatch(r -> r.contains("\"second v3\"")), rows.toString());
            assertTrue(rows.stream().anyMatch(r -> r.contains("\"third\"")), rows.toString());
        }
    }

    @Test
    void rteBucketShardingSplitsEachPutPerBucket(@TempDir Path dbDir) throws Exception {
        Map<String, String> props = rteProps(dbDir);
        props.put(LanceDbSinkConnectorConfig.RTE_SHARDING_CONFIG, "bucket");
        props.put(LanceDbSinkConnectorConfig.RTE_SHARDING_NUM_BUCKETS_CONFIG, "4");

        List<SinkRecord> records = new ArrayList<>();
        for (int id = 0; id < 50; id++) {
            records.add(record("items", id, Map.of("id", id, "vector", List.of((double) id, 1.0))));
        }

        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            // The MemWAL rejects a merge_insert whose rows span buckets, so this only succeeds if
            // the connector groups rows exactly as Lance buckets them.
            task.put(records);
            task.put(records.subList(0, 10));
        } finally {
            task.stop();
        }

        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.openTable("items"))) {
            RteWriteSpec spec = await(table.getRteSpec());
            assertEquals(new RteSharding.Bucket("id", 4), spec.sharding());
            assertEquals(50, lsmRows(table).size());
        }
    }

    @Test
    void rteIdentityShardingSplitsEachPutPerValue(@TempDir Path dbDir) throws Exception {
        Map<String, String> props = rteProps(dbDir);
        // The tenant is a deterministic function of the key ("<tenant>:<n>"), as identity
        // sharding requires.
        props.put(LanceDbSinkConnectorConfig.RTE_SHARDING_CONFIG, "identity");
        props.put(LanceDbSinkConnectorConfig.RTE_SHARDING_COLUMN_CONFIG, "tenant");

        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            task.put(List.of(
                    record("items", 0, Map.of("tenant", "a", "id", "a:1", "vector", List.of(1.0, 0.0))),
                    record("items", 1, Map.of("tenant", "b", "id", "b:1", "vector", List.of(0.0, 1.0))),
                    record("items", 2, Map.of("tenant", "a", "id", "a:2", "vector", List.of(1.0, 1.0)))));
            task.put(List.of(
                    record("items", 3, Map.of("tenant", "b", "id", "b:1", "vector", List.of(0.5, 0.5)))));
        } finally {
            task.stop();
        }

        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.openTable("items"))) {
            assertEquals(new RteSharding.Identity("tenant"), await(table.getRteSpec()).sharding());
            assertEquals(3, lsmRows(table).size());
        }
    }

    @Test
    void rteRoutesByTheSpecAlreadyInstalledOnATable(@TempDir Path dbDir) throws Exception {
        // Pre-create the table with its own bucket spec; the connector is configured unsharded.
        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.createTable(
                        "items",
                        List.of(
                                new com.lancedb.uniffi.SchemaField("id", new com.lancedb.uniffi.DataType.Int64(), false),
                                new com.lancedb.uniffi.SchemaField("name", new com.lancedb.uniffi.DataType.Utf8(), true)),
                        List.of("{\"id\": 100, \"name\": \"seed\"}")))) {
            await(table.setUnenforcedPrimaryKey(List.of("id")));
            await(table.enableRte(new RteWriteSpec(new RteSharding.Bucket("id", 8), List.of(), Map.of())));
        }

        List<SinkRecord> records = new ArrayList<>();
        for (long id = 0; id < 30; id++) {
            records.add(record("items", id, Map.of("id", id, "name", "n" + id)));
        }
        Map<String, String> props = rteProps(dbDir);
        // The pre-created table has no vector column, so the records carry none.
        props.put(LanceDbSinkConnectorConfig.ALLOW_NO_VECTOR_FIELD_CONFIG, "true");
        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            task.put(records);
        } finally {
            task.stop();
        }

        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.openTable("items"))) {
            assertEquals(new RteSharding.Bucket("id", 8), await(table.getRteSpec()).sharding());
            assertEquals(31, lsmRows(table).size());
        }
    }
}
