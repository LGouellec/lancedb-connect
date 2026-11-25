package com.lancedb.uniffi;

import static com.lancedb.uniffi.TestSupport.await;
import static com.lancedb.uniffi.TestSupport.awaitFailure;
import static com.lancedb.uniffi.TestSupport.openConnection;
import static com.lancedb.uniffi.TestSupport.uniqueName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

final class LancedbRerankerTest {
    // "fox" matches rows 1 and 3 in full-text search (row 3 more strongly, since it repeats the
    // term); the query vector is closest to row 2.
    private static final List<String> SEED_ROWS = List.of(
            "{\"id\": 1, \"text\": \"the quick brown fox\", \"vector\": [1.0, 1.0, 1.0, 1.0]}",
            "{\"id\": 2, \"text\": \"a lazy dog sleeps\", \"vector\": [2.0, 2.0, 2.0, 2.0]}",
            "{\"id\": 3, \"text\": \"a fox and another fox chase the dog\", \"vector\": [3.0, 3.0, 3.0, 3.0]}");

    private static final float[] QUERY_VECTOR = {2.0f, 2.0f, 2.0f, 2.0f};

    private static final Pattern ID = Pattern.compile("\"id\":(\\d+)");

    private static Table createTextTable(Connection connection) throws Exception {
        List<SchemaField> schema = List.of(
                new SchemaField("id", new DataType.Int64(), false),
                new SchemaField("text", new DataType.Utf8(), false),
                new SchemaField("vector", new DataType.Vector(4), false));
        Table table = await(connection.createTable(uniqueName("docs"), schema, SEED_ROWS));
        await(table.createIndex(List.of("text"), new Index.Fts()));
        return table;
    }

    private static long id(String row) {
        Matcher matcher = ID.matcher(row);
        assertTrue(matcher.find(), row);
        return Long.parseLong(matcher.group(1));
    }

    private static List<Long> ids(List<String> rows) {
        return rows.stream().map(LancedbRerankerTest::id).toList();
    }

    private static HybridQueryOptions withReranker(Reranker reranker) {
        return new HybridQueryOptions(reranker, null, null, null, null, null, null, null, null, null, null);
    }

    @Test
    void fullTextSearchReturnsOnlyMatchingRows() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection();
                Table table = createTextTable(managed.connection())) {
            List<String> rows = await(table.fullTextSearch("fox"));

            assertEquals(List.of(1L, 3L), ids(rows).stream().sorted().toList());
            assertTrue(rows.get(0).contains("\"_score\""), rows.get(0));
        }
    }

    @Test
    void hybridSearchDefaultsToRrfAndReturnsRelevanceScore() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection();
                Table table = createTextTable(managed.connection())) {
            List<String> rows = await(table.hybridSearch("fox", QUERY_VECTOR, withReranker(null)));

            assertEquals(List.of(1L, 2L, 3L), ids(rows).stream().sorted().toList());
            for (String row : rows) {
                assertTrue(row.contains("\"_relevance_score\""), row);
                assertFalse(row.contains("\"_rowid\""), row);
                assertFalse(row.contains("\"_distance\""), row);
                assertFalse(row.contains("\"_score\""), row);
            }
        }
    }

    @Test
    void linearCombinationWeightSelectsWhichSubQueryWins() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection();
                Table table = createTextTable(managed.connection());
                Reranker vectorOnly = Reranker.linearCombination(1.0f);
                Reranker ftsOnly = Reranker.linearCombination(0.0f)) {
            List<String> byVector = await(table.hybridSearch("fox", QUERY_VECTOR, withReranker(vectorOnly)));
            assertEquals(2L, id(byVector.get(0)));

            List<String> byText = await(table.hybridSearch("fox", QUERY_VECTOR, withReranker(ftsOnly)));
            assertEquals(3L, id(byText.get(0)));
        }
    }

    /** Ranks candidates by ascending id, recording what it was given. */
    private static final class PreferLowestId implements CustomReranker {
        final List<RerankCandidate> seen = new ArrayList<>();

        @Override
        public float[] rerank(String query, List<RerankCandidate> candidates) {
            assertEquals("fox", query);
            seen.addAll(candidates);
            float[] scores = new float[candidates.size()];
            for (int i = 0; i < scores.length; i++) {
                scores[i] = -id(candidates.get(i).rowJson());
            }
            return scores;
        }
    }

    @Test
    void customRerankerScoresEveryCandidate() throws Exception {
        PreferLowestId custom = new PreferLowestId();
        try (TestSupport.ManagedConnection managed = openConnection();
                Table table = createTextTable(managed.connection());
                Reranker reranker = Reranker.custom(custom)) {
            List<String> rows = await(table.hybridSearch("fox", QUERY_VECTOR, withReranker(reranker)));

            assertEquals(List.of(1L, 2L, 3L), ids(rows));
            assertEquals(3, custom.seen.size());
            for (RerankCandidate candidate : custom.seen) {
                assertNotNull(candidate.vectorDistance());
                assertFalse(candidate.rowJson().contains("_rowid"), candidate.rowJson());
            }
            assertEquals(2, custom.seen.stream().filter(c -> c.ftsScore() != null).count());
        }
    }

    @Test
    void customRerankerFailureSurfacesAsError() throws Exception {
        CustomReranker failing = (query, candidates) -> {
            throw new Error.Internal("model unavailable");
        };
        try (TestSupport.ManagedConnection managed = openConnection();
                Table table = createTextTable(managed.connection());
                Reranker reranker = Reranker.custom(failing)) {
            Error.Internal error = awaitFailure(
                    Error.Internal.class, table.hybridSearch("fox", QUERY_VECTOR, withReranker(reranker)));
            assertTrue(error.getMessage().contains("model unavailable"), error.getMessage());
        }
    }

    @Test
    void invalidRerankerParametersAreRejected() {
        assertThrows(Error.Invalid.class, () -> Reranker.rrf(0.0f));
        assertThrows(Error.Invalid.class, () -> Reranker.linearCombination(1.5f));
        assertThrows(
                Error.Invalid.class, () -> Reranker.cohere(new CohereRerankerConfig("key", " ", null, null)));
    }
}
