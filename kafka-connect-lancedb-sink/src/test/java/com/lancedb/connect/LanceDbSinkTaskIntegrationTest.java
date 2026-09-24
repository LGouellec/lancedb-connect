package com.lancedb.connect;

import com.lancedb.uniffi.Connection;
import com.lancedb.uniffi.Lancedb;
import com.lancedb.uniffi.Table;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
}
