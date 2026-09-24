package com.lancedb.uniffi;

import static com.lancedb.uniffi.TestSupport.await;
import static com.lancedb.uniffi.TestSupport.openConnection;
import static com.lancedb.uniffi.TestSupport.uniqueName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Exercises the built-in embedding function providers backported from {@code lancedb::embeddings}
 * (OpenAI, Bedrock, sentence-transformers) -- registration and the resulting table schema shape,
 * without ever calling out to a real provider: constructing these functions performs no network
 * I/O, only computing embeddings does (which none of these tests trigger for OpenAI/Bedrock, since
 * that would require real credentials).
 */
final class LancedbEmbeddingProvidersTest {

    @Test
    void registerOpenaiAndCreateTableWithMatchingDimension() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                registry.registerOpenai(
                        "openai-large",
                        new OpenAiEmbeddingConfig(
                                "fake-api-key", OpenAiEmbeddingModel.TEXT_EMBEDDING3_LARGE, null, null));
                assertEquals(List.of("openai-large"), registry.functions());
            }

            List<SchemaField> schema = List.of(
                    new SchemaField("id", new DataType.Int64(), false),
                    new SchemaField("text", new DataType.Utf8(), false));
            List<EmbeddingColumn> embeddings =
                    List.of(new EmbeddingColumn("text", "text_embedding", "openai-large"));

            try (Table table = await(managed
                    .connection()
                    .createEmptyTableWithEmbeddings(uniqueName("items"), schema, embeddings))) {
                DataType.Vector embeddingType =
                        (DataType.Vector) await(table.schema()).stream()
                                .filter(f -> f.name().equals("text_embedding"))
                                .findFirst()
                                .orElseThrow()
                                .dataType();
                assertEquals(3072, embeddingType.dimension());
            }
        }
    }

    @Test
    void registerBedrockWithExplicitCredentialsAndCreateTableWithMatchingDimension() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                // Explicit region + static credentials so the AWS config loader needs no network
                // access (no IMDS/env/SSO probing) to resolve -- registration builds the client but
                // never calls Bedrock.
                BedrockEmbeddingConfig config = new BedrockEmbeddingConfig(
                        BedrockEmbeddingModel.COHERE_LARGE,
                        "us-east-1",
                        null,
                        "fake-access-key",
                        "fake-secret-key",
                        null);
                await(registry.registerBedrock("bedrock-cohere", config));
                assertEquals(List.of("bedrock-cohere"), registry.functions());
            }

            List<SchemaField> schema = List.of(
                    new SchemaField("id", new DataType.Int64(), false),
                    new SchemaField("text", new DataType.Utf8(), false));
            List<EmbeddingColumn> embeddings =
                    List.of(new EmbeddingColumn("text", "text_embedding", "bedrock-cohere"));

            try (Table table = await(managed
                    .connection()
                    .createEmptyTableWithEmbeddings(uniqueName("items"), schema, embeddings))) {
                DataType.Vector embeddingType =
                        (DataType.Vector) await(table.schema()).stream()
                                .filter(f -> f.name().equals("text_embedding"))
                                .findFirst()
                                .orElseThrow()
                                .dataType();
                assertEquals(1024, embeddingType.dimension());
            }
        }
    }

    @Test
    void registerBedrockRejectsSessionTokenWithoutStaticCredentials() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                BedrockEmbeddingConfig config = new BedrockEmbeddingConfig(
                        BedrockEmbeddingModel.TITAN_EMBEDDING, "us-east-1", null, null, null, "session-token-only");
                TestSupport.awaitFailure(Error.Invalid.class, registry.registerBedrock("bad", config));
            }
        }
    }

    @Test
    void registerCohereAndCreateTableWithMatchingDimension() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                registry.registerCohere(
                        "cohere-english",
                        new CohereEmbeddingConfig("fake-api-key", "embed-english-v3.0", 1024, null, null));
                assertEquals(List.of("cohere-english"), registry.functions());
            }

            List<SchemaField> schema = List.of(
                    new SchemaField("id", new DataType.Int64(), false),
                    new SchemaField("text", new DataType.Utf8(), false));
            List<EmbeddingColumn> embeddings =
                    List.of(new EmbeddingColumn("text", "text_embedding", "cohere-english"));

            try (Table table = await(managed
                    .connection()
                    .createEmptyTableWithEmbeddings(uniqueName("items"), schema, embeddings))) {
                DataType.Vector embeddingType =
                        (DataType.Vector) await(table.schema()).stream()
                                .filter(f -> f.name().equals("text_embedding"))
                                .findFirst()
                                .orElseThrow()
                                .dataType();
                assertEquals(1024, embeddingType.dimension());
            }
        }
    }

    @Test
    void registerCohereRejectsZeroDimension() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                org.junit.jupiter.api.Assertions.assertThrows(
                        Error.Invalid.class,
                        () -> registry.registerCohere("bad", new CohereEmbeddingConfig("k", "m", 0, null, null)));
            }
        }
    }

    @Test
    void registerGeminiAndCreateTableWithMatchingDimension() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                registry.registerGemini(
                        "gemini-text",
                        new GeminiEmbeddingConfig("fake-api-key", "text-embedding-004", 768, null, null));
                assertEquals(List.of("gemini-text"), registry.functions());
            }

            List<SchemaField> schema = List.of(
                    new SchemaField("id", new DataType.Int64(), false),
                    new SchemaField("text", new DataType.Utf8(), false));
            List<EmbeddingColumn> embeddings =
                    List.of(new EmbeddingColumn("text", "text_embedding", "gemini-text"));

            try (Table table = await(managed
                    .connection()
                    .createEmptyTableWithEmbeddings(uniqueName("items"), schema, embeddings))) {
                DataType.Vector embeddingType =
                        (DataType.Vector) await(table.schema()).stream()
                                .filter(f -> f.name().equals("text_embedding"))
                                .findFirst()
                                .orElseThrow()
                                .dataType();
                assertEquals(768, embeddingType.dimension());
            }
        }
    }

    @Test
    void registerIbmWatsonxAndCreateTableWithMatchingDimension() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                registry.registerIbmWatsonx(
                        "watsonx-slate",
                        new IbmWatsonxEmbeddingConfig(
                                "fake-api-key", "ibm/slate-125m-english-rtrvr-v2", 768, "fake-project-id", null, null));
                assertEquals(List.of("watsonx-slate"), registry.functions());
            }

            List<SchemaField> schema = List.of(
                    new SchemaField("id", new DataType.Int64(), false),
                    new SchemaField("text", new DataType.Utf8(), false));
            List<EmbeddingColumn> embeddings =
                    List.of(new EmbeddingColumn("text", "text_embedding", "watsonx-slate"));

            try (Table table = await(managed
                    .connection()
                    .createEmptyTableWithEmbeddings(uniqueName("items"), schema, embeddings))) {
                DataType.Vector embeddingType =
                        (DataType.Vector) await(table.schema()).stream()
                                .filter(f -> f.name().equals("text_embedding"))
                                .findFirst()
                                .orElseThrow()
                                .dataType();
                assertEquals(768, embeddingType.dimension());
            }
        }
    }

    /**
     * Downloads and runs a real local sentence-transformers model from HuggingFace Hub -- opt-in
     * only, since it needs network access and can take a while on first run (cached afterwards by
     * {@code hf-hub}). Enable with {@code -DlancedbTestSentenceTransformers=true}.
     */
    @Test
    void registerSentenceTransformersDownloadsAndRunsARealModel() throws Exception {
        assumeTrue(
                Boolean.getBoolean("lancedbTestSentenceTransformers"),
                "set -DlancedbTestSentenceTransformers=true to run (downloads a real model from HuggingFace)");

        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                registry.registerSentenceTransformers(
                        "minilm", new SentenceTransformersConfig(null, null, null, null, null, null, null));
                assertEquals(List.of("minilm"), registry.functions());
            }

            List<SchemaField> schema = List.of(
                    new SchemaField("id", new DataType.Int64(), false),
                    new SchemaField("text", new DataType.Utf8(), false));
            List<EmbeddingColumn> embeddings =
                    List.of(new EmbeddingColumn("text", "text_embedding", "minilm"));

            try (Table table = await(managed
                    .connection()
                    .createTableWithEmbeddings(
                            uniqueName("items"), schema, List.of("{\"id\": 1, \"text\": \"hello world\"}"), embeddings))) {
                assertEquals(1L, await(table.countRows()));

                List<String> rows = await(table.query());
                assertEquals(1, rows.size());
                assertTrue(rows.get(0).contains("\"text_embedding\":["), rows.get(0));
            }
        }
    }
}
