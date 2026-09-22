package com.lancedb.uniffi;

import static com.lancedb.uniffi.TestSupport.await;
import static com.lancedb.uniffi.TestSupport.idAndVectorSchema;
import static com.lancedb.uniffi.TestSupport.openConnection;
import static com.lancedb.uniffi.TestSupport.uniqueName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

final class LancedbConnectionTest {
    @Test
    void createOpenAndDropTable() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            Connection connection = managed.connection();
            assertFalse(connection.uri().isEmpty());

            String name = uniqueName("table");
            try (Table created = await(connection.createEmptyTable(name, idAndVectorSchema(4)))) {
                assertEquals(name, created.name());
            }

            assertIterableEquals(List.of(name), await(connection.tableNames()));

            try (Table opened = await(connection.openTable(name))) {
                assertEquals(0L, await(opened.countRows()));
            }

            await(connection.dropTable(name));
            assertTrue(await(connection.tableNames()).isEmpty());
        }
    }

    @Test
    void renameTableIsNotSupportedOnLanceDbOss() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            Connection connection = managed.connection();
            String name = uniqueName("table");
            await(connection.createEmptyTable(name, idAndVectorSchema(4))).close();

            // LanceDB OSS rejects renames at runtime (it's a LanceDB Cloud/Enterprise
            // feature); the binding still passes the call through faithfully.
            TestSupport.awaitFailure(
                    Error.NotSupported.class, connection.renameTable(name, uniqueName("table-renamed")));
        }
    }

    @Test
    void openingMissingTableFails() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            TestSupport.awaitFailure(
                    Error.TableNotFound.class,
                    managed.connection().openTable(uniqueName("missing")));
        }
    }

    @Test
    void dropAllTablesClearsTheDatabase() throws Exception {
        try (TestSupport.ManagedConnection managed = openConnection()) {
            Connection connection = managed.connection();
            for (int i = 0; i < 3; i++) {
                await(connection.createEmptyTable(uniqueName("table"), idAndVectorSchema(4))).close();
            }
            assertEquals(3, await(connection.tableNames()).size());

            await(connection.dropAllTables());
            assertTrue(await(connection.tableNames()).isEmpty());
        }
    }
}
