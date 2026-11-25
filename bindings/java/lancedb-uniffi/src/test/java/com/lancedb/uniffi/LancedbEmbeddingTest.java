package com.lancedb.uniffi;

import static com.lancedb.uniffi.TestSupport.await;
import static com.lancedb.uniffi.TestSupport.awaitFailure;
import static com.lancedb.uniffi.TestSupport.openConnection;
import static com.lancedb.uniffi.TestSupport.uniqueName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

final class LancedbEmbeddingTest {
    /** Deterministic fake embedding: [text.length(), first char code point (0 if empty)]. */
    private static final class FakeEmbeddingFunction implements EmbeddingFunction {
        @Override
        public int dimension() {
            return 2;
        }

        @Override
        public List<float[]> computeSourceEmbeddings(List<String> inputs) {
            return inputs.stream().map(FakeEmbeddingFunction::embed).toList();
        }

        @Override
        public float[] computeQueryEmbeddings(String query) {
            return embed(query);
        }

        private static float[] embed(String text) {
            return new float[] {(float) text.length(), text.isEmpty() ? 0f : (float) text.charAt(0)};
        }
    }

    @Test
    void createTableWithEmbeddingsComputesVectorColumn() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                registry.register("fake", new FakeEmbeddingFunction());
            }

            List<SchemaField> schema = List.of(
                    new SchemaField("id", new DataType.Int64(), false),
                    new SchemaField("text", new DataType.Utf8(), false));
            List<String> rows = List.of(
                    "{\"id\": 1, \"text\": \"hi\"}",
                    "{\"id\": 2, \"text\": \"world\"}");
            List<EmbeddingColumn> embeddings =
                    List.of(new EmbeddingColumn("text", "text_embedding", "fake"));

            try (Table table = await(managed
                    .connection()
                    .createTableWithEmbeddings(uniqueName("items"), schema, rows, embeddings))) {
                assertEquals(2L, await(table.countRows()));

                List<SchemaField> tableSchema = await(table.schema());
                SchemaField embeddingField = tableSchema.stream()
                        .filter(f -> f.name().equals("text_embedding"))
                        .findFirst()
                        .orElseThrow();
                assertTrue(embeddingField.dataType() instanceof DataType.Vector);
                assertEquals(2, ((DataType.Vector) embeddingField.dataType()).dimension());

                List<String> queried = await(table.queryWithOptions(new QueryOptions("id = 1", null, null, null)));
                assertEquals(1, queried.size());
                assertTrue(queried.get(0).contains("\"text_embedding\":[2.0,104.0]"), queried.get(0));
            }
        }
    }

    @Test
    void addAfterCreateRecomputesEmbeddingFromTheSameRegistry() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                registry.register("fake", new FakeEmbeddingFunction());
            }

            List<SchemaField> schema = List.of(
                    new SchemaField("id", new DataType.Int64(), false),
                    new SchemaField("text", new DataType.Utf8(), false));
            List<EmbeddingColumn> embeddings =
                    List.of(new EmbeddingColumn("text", "text_embedding", "fake"));

            try (Table table = await(managed
                    .connection()
                    .createEmptyTableWithEmbeddings(uniqueName("items"), schema, embeddings))) {
                await(table.add(List.of("{\"id\": 1, \"text\": \"abc\"}")));
                assertEquals(1L, await(table.countRows()));

                List<String> queried = await(table.query());
                assertEquals(1, queried.size());
                assertTrue(queried.get(0).contains("\"text_embedding\":[3.0,97.0]"), queried.get(0));
            }
        }
    }

    @Test
    void createTableWithUnknownEmbeddingNameFails() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            List<SchemaField> schema = List.of(
                    new SchemaField("id", new DataType.Int64(), false),
                    new SchemaField("text", new DataType.Utf8(), false));
            List<EmbeddingColumn> embeddings =
                    List.of(new EmbeddingColumn("text", "text_embedding", "nonexistent"));

            awaitFailure(
                    Error.Invalid.class,
                    managed.connection()
                            .createTableWithEmbeddings(
                                    uniqueName("items"), schema, List.of("{\"id\": 1, \"text\": \"hi\"}"), embeddings));
        }
    }

    @Test
    void registryIsSharedBetweenConnectionAndTableHandles() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (EmbeddingRegistry registry = managed.connection().embeddingRegistry()) {
                registry.register("fake", new FakeEmbeddingFunction());
            }

            List<SchemaField> schema = List.of(
                    new SchemaField("id", new DataType.Int64(), false),
                    new SchemaField("text", new DataType.Utf8(), false));
            List<EmbeddingColumn> embeddings =
                    List.of(new EmbeddingColumn("text", "text_embedding", "fake"));

            try (Table table = await(managed
                    .connection()
                    .createEmptyTableWithEmbeddings(uniqueName("items"), schema, embeddings))) {
                try (EmbeddingRegistry fromTable = table.embeddingRegistry()) {
                    assertEquals(List.of("fake"), fromTable.functions());
                }
            }
        }
    }
}
