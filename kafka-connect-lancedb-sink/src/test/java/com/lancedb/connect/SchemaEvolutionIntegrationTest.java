package com.lancedb.connect;

import com.lancedb.uniffi.Connection;
import com.lancedb.uniffi.Lancedb;
import com.lancedb.uniffi.QueryOptions;
import com.lancedb.uniffi.SchemaField;
import com.lancedb.uniffi.Table;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises {@link LanceDbSinkConnectorConfig#SCHEMA_EVOLUTION_CONFIG} against a real local
 * LanceDB database.
 */
class SchemaEvolutionIntegrationTest {

    private static final Schema V1 = SchemaBuilder.struct().name("item")
            .field("id", Schema.INT64_SCHEMA)
            .field("name", Schema.OPTIONAL_STRING_SCHEMA)
            .field("vector", SchemaBuilder.array(Schema.FLOAT64_SCHEMA).build())
            .build();

    /** V1 without "name", plus "category". */
    private static final Schema V2 = SchemaBuilder.struct().name("item")
            .field("id", Schema.INT64_SCHEMA)
            .field("vector", SchemaBuilder.array(Schema.FLOAT64_SCHEMA).build())
            .field("category", Schema.OPTIONAL_STRING_SCHEMA)
            .build();

    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(30, TimeUnit.SECONDS);
    }

    private static SinkRecord v1(long offset, long id, String name) {
        Struct value = new Struct(V1).put("id", id).put("name", name).put("vector", List.of(1.0, 0.0));
        return new SinkRecord("items", 0, null, null, V1, value, offset);
    }

    private static SinkRecord v2(long offset, long id, String category) {
        Struct value = new Struct(V2).put("id", id).put("vector", List.of(0.0, 1.0)).put("category", category);
        return new SinkRecord("items", 0, null, null, V2, value, offset);
    }

    private static SinkRecord schemaless(long offset, Map<String, Object> value) {
        return new SinkRecord("items", 0, null, null, null, value, offset);
    }

    private static Map<String, String> props(Path dbDir, String evolution) {
        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, dbDir.toString());
        props.put(LanceDbSinkConnectorConfig.SCHEMA_EVOLUTION_CONFIG, evolution);
        return props;
    }

    private static void runTask(Map<String, String> props, List<SinkRecord> records) {
        LanceDbSinkTask task = new LanceDbSinkTask();
        task.start(props);
        try {
            task.put(records);
        } finally {
            task.stop();
        }
    }

    private static List<String> columns(Path dbDir) throws Exception {
        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.openTable("items"))) {
            return await(table.schema()).stream().map(SchemaField::name).toList();
        }
    }

    private static List<String> rows(Path dbDir) throws Exception {
        try (Connection connection = await(Lancedb.connect(dbDir.toString()));
                Table table = await(connection.openTable("items"))) {
            return await(table.queryWithOptions(new QueryOptions(null, null, null, null)));
        }
    }

    @Test
    void noneLeavesTheTableAlone(@TempDir Path dbDir) throws Exception {
        runTask(props(dbDir, "none"), List.of(v1(0, 1, "a")));
        runTask(props(dbDir, "none"), List.of(v2(1, 2, "c")));

        assertEquals(List.of("id", "name", "vector"), columns(dbDir));
    }

    @Test
    void addChecksTheTableWhenATaskStarts(@TempDir Path dbDir) throws Exception {
        runTask(props(dbDir, "add"), List.of(v1(0, 1, "a")));
        // A restarted task sees the new schema on its first record.
        runTask(props(dbDir, "add"), List.of(v2(1, 2, "c")));

        // "name" is kept in add mode.
        assertEquals(List.of("id", "name", "vector", "category"), columns(dbDir));
        List<String> rows = rows(dbDir);
        assertEquals(2, rows.size());
        assertTrue(rows.stream().anyMatch(r -> r.contains("\"category\":\"c\"")), rows.toString());
    }

    @Test
    void addDropFollowsASchemaChangeWithinOnePut(@TempDir Path dbDir) throws Exception {
        runTask(props(dbDir, "add-drop"), List.of(v1(0, 1, "a"), v1(1, 2, "b"), v2(2, 3, "c"), v2(3, 4, "d")));

        assertEquals(List.of("id", "vector", "category"), columns(dbDir));
        List<String> rows = rows(dbDir);
        assertEquals(4, rows.size());
        assertTrue(rows.stream().anyMatch(r -> r.contains("\"category\":\"d\"")), rows.toString());
    }

    @Test
    void addDropKeepsTheExactlyOnceColumns(@TempDir Path dbDir) throws Exception {
        Map<String, String> props = props(dbDir, "add-drop");
        props.put(LanceDbSinkConnectorConfig.DELIVERY_GUARANTEE_CONFIG, "exactly-once");
        runTask(props, List.of(v1(0, 1, "a"), v1(1, 2, "b"), v2(2, 3, "c")));
        // Redelivered after a restart: nothing is appended twice.
        runTask(props, List.of(v1(0, 1, "a"), v1(1, 2, "b"), v2(2, 3, "c"), v2(3, 4, "d")));

        assertEquals(
                List.of("id", "vector", LanceDbSinkTask.KAFKA_TOPIC_COLUMN, LanceDbSinkTask.KAFKA_PARTITION_COLUMN,
                        LanceDbSinkTask.KAFKA_OFFSET_COLUMN, "category"),
                columns(dbDir));
        assertEquals(4, rows(dbDir).size());
    }

    @Test
    void addDropNeverDropsForSchemalessRecords(@TempDir Path dbDir) throws Exception {
        runTask(props(dbDir, "add-drop"), List.of(
                schemaless(0, Map.of("id", 1, "name", "a", "vector", List.of(1.0, 0.0))),
                schemaless(1, Map.of("id", 2, "score", 0.5, "vector", List.of(0.0, 1.0)))));

        assertEquals(Set.of("id", "name", "vector", "score"), Set.copyOf(columns(dbDir)));
    }

    @Test
    void addRetriesAFieldWhoseFirstValueIsNull(@TempDir Path dbDir) throws Exception {
        Map<String, Object> nullScore = new HashMap<>(Map.of("id", 2, "vector", List.of(0.0, 1.0)));
        nullScore.put("score", null);
        runTask(props(dbDir, "add"), List.of(
                schemaless(0, Map.of("id", 1, "vector", List.of(1.0, 0.0))),
                schemaless(1, nullScore),
                schemaless(2, Map.of("id", 3, "score", 0.5, "vector", List.of(0.0, 1.0)))));

        assertEquals(Set.of("id", "vector", "score"), Set.copyOf(columns(dbDir)));
    }

    @Test
    void addDropWorksOnTheRteWritePathAndKeepsThePrimaryKey(@TempDir Path dbDir) throws Exception {
        Map<String, String> props = props(dbDir, "add-drop");
        props.put(LanceDbSinkConnectorConfig.RTE_ENABLED_CONFIG, "true");
        props.put(LanceDbSinkConnectorConfig.RTE_PRIMARY_KEY_CONFIG, "id");

        runTask(props, List.of(v1(0, 1, "a"), v1(1, 2, "b")));
        runTask(props, List.of(v2(2, 2, "c"), v2(3, 3, "d")));

        assertEquals(List.of("id", "vector", "category"), columns(dbDir));
        List<String> rows = rows(dbDir);
        assertEquals(3, rows.size(), rows.toString());
        assertTrue(rows.stream().anyMatch(r -> r.contains("\"id\":2") && r.contains("\"category\":\"c\"")), rows.toString());
    }
}
