package com.lancedb.uniffi;

import static com.lancedb.uniffi.TestSupport.await;
import static com.lancedb.uniffi.TestSupport.awaitFailure;
import static com.lancedb.uniffi.TestSupport.openConnection;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class LancedbRteTest {
    private static List<SchemaField> idAndNameSchema() {
        return List.of(
                new SchemaField("id", new DataType.Int64(), false),
                new SchemaField("name", new DataType.Utf8(), true));
    }

    private static Table createTable(Connection connection) throws Exception {
        return await(connection.createTable(
                TestSupport.uniqueName("items"), idAndNameSchema(), List.of("{\"id\": 1, \"name\": \"a\"}")));
    }

    @Test
    void mergeInsertUpsertReportsInsertAndUpdateCounts() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection();
                Table table = createTable(managed.connection())) {
            MergeResult result = await(table.mergeInsert(
                    List.of("{\"id\": 1, \"name\": \"a2\"}", "{\"id\": 2, \"name\": \"b\"}"),
                    Lancedb.mergeInsertUpsertOptions(List.of("id"))));
            assertEquals(1L, result.numInsertedRows());
            assertEquals(1L, result.numUpdatedRows());
            assertEquals(2L, await(table.countRows()));
        }
    }

    @Test
    void rteUpsertIsVisibleThroughLsmReadsBeforeCompaction() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection();
                Table table = createTable(managed.connection())) {
            assertNull(await(table.getRteSpec()));
            await(table.setUnenforcedPrimaryKey(List.of("id")));
            await(table.enableRte(new RteWriteSpec(new RteSharding.Unsharded(), List.of(), Map.of())));

            RteWriteSpec spec = await(table.getRteSpec());
            assertNotNull(spec);
            assertInstanceOf(RteSharding.Unsharded.class, spec.sharding());

            MergeResult result = await(table.mergeInsert(
                    List.of("{\"id\": 1, \"name\": \"a2\"}", "{\"id\": 2, \"name\": \"b\"}"),
                    Lancedb.mergeInsertUpsertOptions(List.of())));
            assertEquals(2L, result.numRows());

            List<String> fresh = await(table.queryWithOptions(new QueryOptions(null, null, null, null)));
            assertEquals(2, fresh.size());
            assertTrue(fresh.stream().anyMatch(row -> row.contains("a2")), fresh.toString());

            List<String> baseOnly = await(table.queryWithOptions(new QueryOptions(null, null, null, false)));
            assertEquals(1, baseOnly.size());

            MergeInsertOptions insertOnly = Lancedb.mergeInsertUpsertOptions(List.of());
            insertOnly = new MergeInsertOptions(
                    insertOnly.on(), false, null, true, false, null, null, null, null, null);
            awaitFailure(Error.class,
                    table.mergeInsert(List.of("{\"id\": 3, \"name\": \"c\"}"), insertOnly));

            // disableRte refuses while the RTE holds rows not yet merged into the base table
            // (merging them, compactRte, is remote-only), so the spec stays installed.
            await(table.closeRteWriters());
            awaitFailure(Error.class, table.disableRte());
            assertNotNull(await(table.getRteSpec()));
        }
    }
}
