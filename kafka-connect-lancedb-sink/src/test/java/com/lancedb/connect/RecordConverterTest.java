package com.lancedb.connect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RecordConverterTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static SinkRecord structRecord(Struct value) {
        return new SinkRecord("items", 0, null, null, value.schema(), value, 0L);
    }

    private static SinkRecord mapRecord(Map<String, Object> value) {
        return new SinkRecord("items", 0, null, null, null, value, 0L);
    }

    @Test
    void convertsStructToJsonRow() throws Exception {
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT64_SCHEMA)
                .field("title", Schema.STRING_SCHEMA)
                .field("vector", SchemaBuilder.array(Schema.FLOAT32_SCHEMA).build())
                .build();
        Struct struct = new Struct(schema)
                .put("id", 1L)
                .put("title", "first item")
                .put("vector", List.of(0.1f, 0.2f, 0.3f, 0.4f));

        String json = RecordConverter.toJsonRow(structRecord(struct));
        JsonNode node = MAPPER.readTree(json);

        assertEquals(1L, node.get("id").asLong());
        assertEquals("first item", node.get("title").asText());
        assertEquals(4, node.get("vector").size());
        assertEquals(0.1, node.get("vector").get(0).asDouble(), 1e-6);
    }

    @Test
    void convertsSchemalessMapToJsonRow() throws Exception {
        SinkRecord record = mapRecord(Map.of(
                "id", 2,
                "title", "second item",
                "vector", List.of(0.2, 0.1, 0.4, 0.3)));

        JsonNode node = MAPPER.readTree(RecordConverter.toJsonRow(record));

        assertEquals(2, node.get("id").asInt());
        assertEquals("second item", node.get("title").asText());
        assertEquals(4, node.get("vector").size());
    }

    @Test
    void rejectsTombstoneRecords() {
        SinkRecord tombstone = new SinkRecord("items", 0, null, "key", null, null, 0L);
        assertThrows(DataException.class, () -> RecordConverter.toJsonRow(tombstone));
    }

    @Test
    void extractsVectorFromStruct() {
        Schema schema = SchemaBuilder.struct()
                .field("embedding", SchemaBuilder.array(Schema.FLOAT32_SCHEMA).build())
                .build();
        Struct struct = new Struct(schema).put("embedding", List.of(1.0f, 2.0f, 3.0f));

        List<Float> vector = RecordConverter.extractVector(structRecord(struct), "embedding");

        assertEquals(List.of(1.0f, 2.0f, 3.0f), vector);
    }

    @Test
    void infersSchemaFromSchemalessMapIncludingVectorDimension() {
        SinkRecord record = mapRecord(Map.of(
                "id", 3,
                "title", "third item",
                "vector", List.of(0.9, 0.8, 0.7, 0.6)));

        List<RecordConverter.InferredField> fields =
                RecordConverter.inferSchema(record, "vector", null);

        assertEquals(3, fields.size());
        RecordConverter.InferredField vectorField = fields.stream()
                .filter(f -> f.name.equals("vector"))
                .findFirst()
                .orElseThrow();
        assertEquals(RecordConverter.InferredField.Kind.VECTOR, vectorField.kind);
        assertEquals(4, vectorField.vectorDimension);
    }

    @Test
    void inferenceFailsWithoutDimensionWhenVectorMissing() {
        SinkRecord record = mapRecord(Map.of("id", 4));

        assertThrows(DataException.class, () -> RecordConverter.inferSchema(record, "vector", null));
    }

    @Test
    void inferenceOmitsVectorColumnWhenMissingAndAllowed() {
        SinkRecord record = mapRecord(Map.of("id", 4));

        List<RecordConverter.InferredField> fields = RecordConverter.inferSchema(record, "vector", null, true);

        assertEquals(List.of("id"), fields.stream().map(f -> f.name).toList());
    }

    @Test
    void inferenceOmitsNullStructVectorWhenAllowed() {
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("vector", SchemaBuilder.array(Schema.FLOAT32_SCHEMA).optional().build())
                .build();
        SinkRecord record = structRecord(new Struct(schema).put("id", 1));

        assertThrows(DataException.class, () -> RecordConverter.inferSchema(record, "vector", null, false));
        List<RecordConverter.InferredField> fields = RecordConverter.inferSchema(record, "vector", null, true);
        assertEquals(List.of("id"), fields.stream().map(f -> f.name).toList());
    }

    @Test
    void inferenceKeepsConfiguredVectorColumnWhenMissingAndAllowed() {
        SinkRecord record = mapRecord(Map.of("id", 4));

        List<RecordConverter.InferredField> fields = RecordConverter.inferSchema(record, "vector", 8, true);

        assertEquals(List.of("id", "vector"), fields.stream().map(f -> f.name).toList());
        assertEquals(8, fields.get(1).vectorDimension);
    }

    @Test
    void hasVectorIsFalseForMissingNullOrEmptyVector() {
        java.util.Map<String, Object> withNull = new java.util.HashMap<>();
        withNull.put("vector", null);
        assertEquals(false, RecordConverter.hasVector(mapRecord(Map.of("id", 1)), "vector"));
        assertEquals(false, RecordConverter.hasVector(mapRecord(withNull), "vector"));
        assertEquals(false, RecordConverter.hasVector(mapRecord(Map.of("vector", List.of())), "vector"));
        assertEquals(true, RecordConverter.hasVector(mapRecord(Map.of("vector", List.of(1.0))), "vector"));
    }

    @Test
    void inferenceUsesConfiguredDimensionWhenVectorMissing() {
        SinkRecord record = mapRecord(Map.of("id", 5));

        List<RecordConverter.InferredField> fields =
                RecordConverter.inferSchema(record, "vector", 8);

        assertEquals(2, fields.size());
        RecordConverter.InferredField vectorField = fields.stream()
                .filter(f -> f.name.equals("vector"))
                .findFirst()
                .orElseThrow();
        assertEquals(RecordConverter.InferredField.Kind.VECTOR, vectorField.kind);
        assertEquals(8, vectorField.vectorDimension);
    }

    @Test
    void rejectsUnsupportedSchemalessValueType() {
        SinkRecord record = mapRecord(Map.of("id", 6, "nested", Map.of("a", 1)));

        assertThrows(DataException.class, () -> RecordConverter.inferSchema(record, "vector", 4));
    }
}
