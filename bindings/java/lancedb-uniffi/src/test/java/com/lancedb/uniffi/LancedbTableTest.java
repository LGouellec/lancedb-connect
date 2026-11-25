package com.lancedb.uniffi;

import static com.lancedb.uniffi.TestSupport.awaitFailure;

import static com.lancedb.uniffi.TestSupport.await;
import static com.lancedb.uniffi.TestSupport.idAndVectorSchema;
import static com.lancedb.uniffi.TestSupport.openConnection;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

final class LancedbTableTest {
    private static final List<String> SEED_ROWS = List.of(
            "{\"id\": 1, \"vector\": [1.0, 1.0, 1.0, 1.0]}",
            "{\"id\": 2, \"vector\": [2.0, 2.0, 2.0, 2.0]}",
            "{\"id\": 3, \"vector\": [3.0, 3.0, 3.0, 3.0]}");

    @Test
    void createTableWithInitialRowsAndCountThem() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (Table table = await(managed
                    .connection()
                    .createTable(TestSupport.uniqueName("items"), idAndVectorSchema(4), SEED_ROWS))) {
                assertEquals(3L, await(table.countRows()));
            }
        }
    }

    @Test
    void addQueryAndDeleteRows() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (Table table = await(managed
                    .connection()
                    .createTable(TestSupport.uniqueName("items"), idAndVectorSchema(4), SEED_ROWS))) {
                AddResult added = await(table.add(List.of("{\"id\": 4, \"vector\": [4.0, 4.0, 4.0, 4.0]}")));
                assertTrue(added.version() > 0);
                assertEquals(4L, await(table.countRows()));

                List<String> allRows = await(table.query());
                assertEquals(4, allRows.size());

                List<String> filtered =
                        await(table.queryWithOptions(new QueryOptions("id > 2", null, null, null)));
                assertEquals(2, filtered.size());

                DeleteResult deleted = await(table.delete("id = 4"));
                assertEquals(1L, deleted.numDeletedRows());
                assertEquals(3L, await(table.countRows()));
            }
        }
    }

    @Test
    void vectorSearchReturnsNearestNeighborFirst() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (Table table = await(managed
                    .connection()
                    .createTable(TestSupport.uniqueName("items"), idAndVectorSchema(4), SEED_ROWS))) {
                List<String> nearest = await(table.vectorSearch(new float[] {1.0f, 1.0f, 1.0f, 1.0f}));
                assertFalse(nearest.isEmpty());
                assertTrue(nearest.get(0).contains("\"id\":1"), "expected the exact match to rank first: " + nearest);
            }
        }
    }

    @Test
    void createAndListAndDropIndex() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (Table table = await(managed
                    .connection()
                    .createTable(TestSupport.uniqueName("items"), idAndVectorSchema(4), SEED_ROWS))) {
                await(table.createIndex(List.of("id"), new Index.BTree()));

                List<IndexInfo> indices = await(table.listIndices());
                assertEquals(1, indices.size());

                await(table.dropIndex(indices.get(0).name()));
                assertTrue(await(table.listIndices()).isEmpty());
            }
        }
    }

    @Test
    void updateSetsColumnValues() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            try (Table table = await(managed
                    .connection()
                    .createTable(TestSupport.uniqueName("items"), idAndVectorSchema(4), SEED_ROWS))) {
                UpdateResult updated = await(
                        table.updateWithOptions(
                                List.of(new ColumnUpdate("id", "100")), new UpdateOptions("id = 1")));
                assertEquals(1L, updated.rowsUpdated());

                List<String> rows = await(table.queryWithOptions(new QueryOptions("id = 100", null, null, null)));
                assertEquals(1, rows.size());
            }
        }
    }

    @Test
    void addColumnsFillsNullsAndDropColumnsRemovesThem() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection();
                Table table = await(managed.connection().createTable(
                        TestSupport.uniqueName("evolve"),
                        List.of(
                                new SchemaField("id", new DataType.Int64(), false),
                                new SchemaField("name", new DataType.Utf8(), true)),
                        List.of("{\"id\": 1, \"name\": \"a\"}")))) {
            await(table.addColumns(List.of(new SchemaField("score", new DataType.Float64(), true))));
            await(table.add(List.of("{\"id\": 2, \"name\": \"b\", \"score\": 0.5}")));
            assertEquals(
                    List.of("id", "name", "score"),
                    await(table.schema()).stream().map(SchemaField::name).toList());

            await(table.dropColumns(List.of("name")));
            assertEquals(
                    List.of("id", "score"),
                    await(table.schema()).stream().map(SchemaField::name).toList());
            assertEquals(2L, await(table.countRows()));

            awaitFailure(Error.class,
                    table.addColumns(List.of(new SchemaField("strict", new DataType.Int32(), false))));
        }
    }
}
