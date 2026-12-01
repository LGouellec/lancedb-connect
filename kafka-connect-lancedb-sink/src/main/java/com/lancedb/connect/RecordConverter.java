package com.lancedb.connect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/**
 * Converts Kafka Connect {@link SinkRecord} values into the JSON row strings the
 * {@code lancedb-uniffi} Java binding expects, and infers a column schema from the first record
 * seen for a table that needs to be auto-created.
 *
 * <p>A record's value must be either a {@link Struct} (structured Connect schema, e.g. from the
 * Avro or Protobuf converters) or a {@link Map} (schemaless JSON, from the JSON converter with
 * {@code schemas.enable=false}). Supported column value types are booleans, numbers, strings,
 * bytes (encoded as base64 strings), and nested structs/maps/arrays -- the last mainly to
 * represent the vector field as an array of numbers. This mirrors the scalar-plus-vector column
 * subset the underlying {@code lancedb-uniffi} binding itself supports; see its
 * {@code DataType} type.
 */
final class RecordConverter {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private RecordConverter() {}

    static String toJsonRow(SinkRecord record) {
        return toJsonObject(record).toString();
    }

    /** Like {@link #toJsonRow} but returns the row as a JSON object node rather than a string. */
    static JsonNode toJsonObject(SinkRecord record) {
        Object value = record.value();
        if (value == null) {
            throw new DataException(
                    "Tombstone record (null value) at "
                            + describe(record)
                            + " cannot be written as a LanceDB row; filter tombstones out upstream, "
                            + "e.g. with a Filter/Predicate SMT.");
        }
        JsonNode node;
        if (value instanceof Struct) {
            node = structToJson((Struct) value);
        } else if (value instanceof Map) {
            node = mapToJson((Map<?, ?>) value);
        } else {
            throw new DataException(
                    "Unsupported record value type "
                            + value.getClass().getName()
                            + " at "
                            + describe(record)
                            + "; expected a Struct (structured schema) or a Map (schemaless JSON).");
        }
        if (!node.isObject()) {
            throw new DataException(
                    "Record value at " + describe(record) + " is not a JSON object; LanceDB rows must "
                            + "be objects with named columns.");
        }
        return node;
    }

    /** Extracts the vector field as a {@code List<Float>}, or {@code null} if absent/null. */
    static List<Float> extractVector(SinkRecord record, String vectorField) {
        Object value = record.value();
        Object rawVector;
        if (value instanceof Struct) {
            Struct struct = (Struct) value;
            if (struct.schema().field(vectorField) == null) {
                return null;
            }
            rawVector = struct.get(vectorField);
        } else if (value instanceof Map) {
            rawVector = ((Map<?, ?>) value).get(vectorField);
        } else {
            return null;
        }
        if (rawVector == null) {
            return null;
        }
        if (!(rawVector instanceof List)) {
            throw new DataException(
                    "Vector field '"
                            + vectorField
                            + "' at "
                            + describe(record)
                            + " is a "
                            + rawVector.getClass().getName()
                            + ", not a list/array of numbers.");
        }
        List<?> rawList = (List<?>) rawVector;
        List<Float> vector = new java.util.ArrayList<>(rawList.size());
        for (Object element : rawList) {
            if (!(element instanceof Number)) {
                throw new DataException(
                        "Vector field '"
                                + vectorField
                                + "' at "
                                + describe(record)
                                + " contains a non-numeric element: "
                                + element);
            }
            vector.add(((Number) element).floatValue());
        }
        return vector;
    }

    /** Whether the record carries a non-empty vector in {@code vectorField}. */
    static boolean hasVector(SinkRecord record, String vectorField) {
        List<Float> vector = extractVector(record, vectorField);
        return vector != null && !vector.isEmpty();
    }

    /**
     * One inferred column, used to build a {@code SchemaField} list when a table must be
     * auto-created.
     */
    static final class InferredField {
        final String name;
        final Kind kind;
        final int vectorDimension;

        enum Kind {
            BOOLEAN,
            INT32,
            INT64,
            FLOAT32,
            FLOAT64,
            UTF8,
            VECTOR
        }

        private InferredField(String name, Kind kind, int vectorDimension) {
            this.name = name;
            this.kind = kind;
            this.vectorDimension = vectorDimension;
        }

        static InferredField scalar(String name, Kind kind) {
            return new InferredField(name, kind, 0);
        }

        static InferredField vector(String name, int dimension) {
            return new InferredField(name, Kind.VECTOR, dimension);
        }
    }

    /**
     * Infers a column list from {@code record}, treating {@code vectorField} as the vector
     * column. {@code configuredDimension} overrides dimension inference for the vector column;
     * pass {@code null} to infer it from the record's actual vector length.
     *
     * @throws DataException if the vector field is missing/empty and no dimension was configured,
     *     or if a column's type isn't one of the scalar types the binding supports.
     */
    static List<InferredField> inferSchema(
            SinkRecord record, String vectorField, Integer configuredDimension) {
        return inferSchema(record, vectorField, configuredDimension, false);
    }

    /**
     * Like {@link #inferSchema(SinkRecord, String, Integer)}, but when {@code allowMissingVector}
     * is true a record whose vector field is missing, null, or empty, with no dimension
     * configured, yields a schema without a vector column instead of failing: the column can be
     * added later, once a record carries a vector or a backfill job computes it.
     */
    static List<InferredField> inferSchema(
            SinkRecord record, String vectorField, Integer configuredDimension, boolean allowMissingVector) {
        // With a configured dimension the vector column can always be sized, so nothing to skip.
        boolean omitVector = allowMissingVector && configuredDimension == null && !hasVector(record, vectorField);
        Object value = record.value();
        if (value instanceof Struct) {
            return inferFromStruct((Struct) value, vectorField, configuredDimension, omitVector, record);
        } else if (value instanceof Map) {
            return inferFromMap((Map<?, ?>) value, vectorField, configuredDimension, omitVector, record);
        }
        throw new DataException(
                "Unsupported record value type "
                        + (value == null ? "null" : value.getClass().getName())
                        + " at "
                        + describe(record)
                        + "; cannot infer a table schema from it.");
    }

    /**
     * Infers a purely scalar column list from {@code record}, with no vector-field handling --
     * used when a LanceDB-side embedding provider computes the vector column itself (see
     * {@link LanceDbSinkConnectorConfig.EmbeddingProvider}), so every field on the incoming
     * record -- including the text field that gets embedded -- is just a plain physical column.
     */
    static List<InferredField> inferScalarSchema(SinkRecord record) {
        Object value = record.value();
        List<InferredField> fields = new java.util.ArrayList<>();
        if (value instanceof Struct struct) {
            for (Field field : struct.schema().fields()) {
                fields.add(InferredField.scalar(field.name(), scalarKindOf(field.schema().type(), field.name(), record)));
            }
        } else if (value instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                String name = String.valueOf(entry.getKey());
                fields.add(InferredField.scalar(name, scalarKindOf(entry.getValue(), name, record)));
            }
        } else {
            throw new DataException(
                    "Unsupported record value type "
                            + (value == null ? "null" : value.getClass().getName())
                            + " at "
                            + describe(record)
                            + "; cannot infer a table schema from it.");
        }
        return fields;
    }

    /**
     * An object that is equal for two records iff they have the same shape: the Connect
     * {@link Schema} for a {@link Struct}, or the sorted field names for a schemaless {@link Map}.
     */
    static Object shapeOf(SinkRecord record) {
        Object value = record.value();
        if (value instanceof Struct struct) {
            return struct.schema();
        }
        return List.copyOf(new java.util.TreeSet<>(fieldNames(record)));
    }

    /** Whether the record's value carries a declared Connect schema (a {@link Struct}). */
    static boolean hasDeclaredSchema(SinkRecord record) {
        return record.value() instanceof Struct;
    }

    /** Top-level field names of the record's value, in declaration/iteration order. */
    static List<String> fieldNames(SinkRecord record) {
        Object value = record.value();
        List<String> names = new java.util.ArrayList<>();
        if (value instanceof Struct struct) {
            for (Field field : struct.schema().fields()) {
                names.add(field.name());
            }
        } else if (value instanceof Map<?, ?> map) {
            for (Object key : map.keySet()) {
                names.add(String.valueOf(key));
            }
        }
        return names;
    }

    /**
     * Infers the column type of one top-level field, for schema evolution. {@code vectorField}
     * (pass {@code null} when LanceDB computes the vector itself) is inferred as a vector column.
     *
     * @return the inferred field, or {@code null} when the type cannot be told from this record
     *     yet (a schemaless field whose value is null, or a vector of unknown dimension)
     * @throws DataException if the field's type can never be stored as a LanceDB column
     */
    static InferredField inferField(
            SinkRecord record, String name, String vectorField, Integer configuredDimension) {
        Object value = record.value();
        if (name.equals(vectorField)) {
            List<Float> vector = extractVector(record, vectorField);
            if (configuredDimension != null) {
                return InferredField.vector(name, configuredDimension);
            }
            return vector == null || vector.isEmpty() ? null : InferredField.vector(name, vector.size());
        }
        if (value instanceof Struct struct) {
            Field field = struct.schema().field(name);
            return field == null ? null : InferredField.scalar(name, scalarKindOf(field.schema().type(), name, record));
        }
        if (value instanceof Map<?, ?> map) {
            Object raw = map.get(name);
            return raw == null ? null : InferredField.scalar(name, scalarKindOf(raw, name, record));
        }
        return null;
    }

    private static List<InferredField> inferFromStruct(
            Struct struct, String vectorField, Integer configuredDimension, boolean omitVector, SinkRecord record) {
        List<InferredField> fields = new java.util.ArrayList<>();
        for (Field field : struct.schema().fields()) {
            String name = field.name();
            if (name.equals(vectorField)) {
                if (omitVector) {
                    continue;
                }
                int dimension = resolveVectorDimension(record, vectorField, configuredDimension);
                fields.add(InferredField.vector(name, dimension));
                continue;
            }
            fields.add(InferredField.scalar(name, scalarKindOf(field.schema().type(), name, record)));
        }
        return fields;
    }

    private static InferredField.Kind scalarKindOf(Schema.Type type, String fieldName, SinkRecord record) {
        switch (type) {
            case INT8:
            case INT16:
            case INT32:
                return InferredField.Kind.INT32;
            case INT64:
                return InferredField.Kind.INT64;
            case FLOAT32:
                return InferredField.Kind.FLOAT32;
            case FLOAT64:
                return InferredField.Kind.FLOAT64;
            case BOOLEAN:
                return InferredField.Kind.BOOLEAN;
            case STRING:
                return InferredField.Kind.UTF8;
            default:
                throw new DataException(
                        "Column '"
                                + fieldName
                                + "' at "
                                + describe(record)
                                + " has unsupported Connect schema type "
                                + type
                                + "; auto-create only supports boolean/int/float/string scalars plus the "
                                + "vector field. Pre-create the table, or flatten this field with a "
                                + "transform, to work around this.");
        }
    }

    private static List<InferredField> inferFromMap(
            Map<?, ?> map, String vectorField, Integer configuredDimension, boolean omitVector, SinkRecord record) {
        List<InferredField> fields = new java.util.ArrayList<>();
        boolean sawVectorField = false;
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            String name = String.valueOf(entry.getKey());
            if (name.equals(vectorField)) {
                sawVectorField = true;
                if (omitVector) {
                    continue;
                }
                int dimension = resolveVectorDimension(record, vectorField, configuredDimension);
                fields.add(InferredField.vector(name, dimension));
                continue;
            }
            Object rawValue = entry.getValue();
            fields.add(InferredField.scalar(name, scalarKindOf(rawValue, name, record)));
        }
        if (!sawVectorField && !omitVector) {
            // resolveVectorDimension throws unless a dimension was configured explicitly; without
            // it, there is no way to size the vector column for a field that isn't even present
            // on the record used to infer the schema.
            int dimension = resolveVectorDimension(record, vectorField, configuredDimension);
            fields.add(InferredField.vector(vectorField, dimension));
        }
        return fields;
    }

    private static InferredField.Kind scalarKindOf(Object rawValue, String fieldName, SinkRecord record) {
        if (rawValue instanceof Boolean) {
            return InferredField.Kind.BOOLEAN;
        } else if (rawValue instanceof Integer || rawValue instanceof Short || rawValue instanceof Byte) {
            return InferredField.Kind.INT32;
        } else if (rawValue instanceof Long) {
            return InferredField.Kind.INT64;
        } else if (rawValue instanceof Float) {
            return InferredField.Kind.FLOAT32;
        } else if (rawValue instanceof Double) {
            return InferredField.Kind.FLOAT64;
        } else if (rawValue instanceof String) {
            return InferredField.Kind.UTF8;
        } else if (rawValue == null) {
            throw new DataException(
                    "Column '"
                            + fieldName
                            + "' at "
                            + describe(record)
                            + " is null on the first record seen for this table; auto-create cannot infer "
                            + "its type from a null value. Pre-create the table, or ensure the first "
                            + "record for a new table has a non-null value for this column.");
        }
        throw new DataException(
                "Column '"
                        + fieldName
                        + "' at "
                        + describe(record)
                        + " has unsupported value type "
                        + rawValue.getClass().getName()
                        + "; auto-create only supports boolean/int/float/string scalars plus the vector "
                        + "field. Pre-create the table, or flatten this field with a transform, to work "
                        + "around this.");
    }

    private static int resolveVectorDimension(
            SinkRecord record, String vectorField, Integer configuredDimension) {
        if (configuredDimension != null) {
            return configuredDimension;
        }
        List<Float> vector = extractVector(record, vectorField);
        if (vector == null || vector.isEmpty()) {
            throw new DataException(
                    "Cannot infer the dimension of vector field '"
                            + vectorField
                            + "' at "
                            + describe(record)
                            + " because it is missing, null, or empty on the first record seen for this "
                            + "table. Set '"
                            + LanceDbSinkConnectorConfig.VECTOR_DIMENSION_CONFIG
                            + "' explicitly.");
        }
        return vector.size();
    }

    private static JsonNode structToJson(Struct struct) {
        ObjectNode node = MAPPER.createObjectNode();
        for (Field field : struct.schema().fields()) {
            node.set(field.name(), valueToJson(struct.get(field), field.schema()));
        }
        return node;
    }

    private static JsonNode valueToJson(Object value, Schema schema) {
        if (value == null) {
            return MAPPER.getNodeFactory().nullNode();
        }
        switch (schema.type()) {
            case BOOLEAN:
                return MAPPER.getNodeFactory().booleanNode((Boolean) value);
            case INT8:
            case INT16:
            case INT32:
                return MAPPER.getNodeFactory().numberNode(((Number) value).intValue());
            case INT64:
                return MAPPER.getNodeFactory().numberNode(((Number) value).longValue());
            case FLOAT32:
                return MAPPER.getNodeFactory().numberNode(((Number) value).floatValue());
            case FLOAT64:
                return MAPPER.getNodeFactory().numberNode(((Number) value).doubleValue());
            case STRING:
                return MAPPER.getNodeFactory().textNode((String) value);
            case BYTES:
                byte[] bytes = value instanceof ByteBuffer ? toBytes((ByteBuffer) value) : (byte[]) value;
                return MAPPER.getNodeFactory().textNode(Base64.getEncoder().encodeToString(bytes));
            case ARRAY:
                ArrayNode arrayNode = MAPPER.createArrayNode();
                for (Object element : (List<?>) value) {
                    arrayNode.add(valueToJson(element, schema.valueSchema()));
                }
                return arrayNode;
            case MAP:
                ObjectNode mapNode = MAPPER.createObjectNode();
                for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                    mapNode.set(String.valueOf(entry.getKey()), valueToJson(entry.getValue(), schema.valueSchema()));
                }
                return mapNode;
            case STRUCT:
                return structToJson((Struct) value);
            default:
                throw new DataException("Unsupported Connect schema type " + schema.type());
        }
    }

    private static byte[] toBytes(ByteBuffer buffer) {
        ByteBuffer duplicate = buffer.duplicate();
        byte[] bytes = new byte[duplicate.remaining()];
        duplicate.get(bytes);
        return bytes;
    }

    private static JsonNode mapToJson(Map<?, ?> map) {
        ObjectNode node = MAPPER.createObjectNode();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            node.set(String.valueOf(entry.getKey()), plainValueToJson(entry.getValue()));
        }
        return node;
    }

    private static JsonNode plainValueToJson(Object value) {
        if (value == null) {
            return MAPPER.getNodeFactory().nullNode();
        } else if (value instanceof Boolean) {
            return MAPPER.getNodeFactory().booleanNode((Boolean) value);
        } else if (value instanceof Integer) {
            return MAPPER.getNodeFactory().numberNode((Integer) value);
        } else if (value instanceof Long) {
            return MAPPER.getNodeFactory().numberNode((Long) value);
        } else if (value instanceof Float) {
            return MAPPER.getNodeFactory().numberNode((Float) value);
        } else if (value instanceof Double) {
            return MAPPER.getNodeFactory().numberNode((Double) value);
        } else if (value instanceof String) {
            return MAPPER.getNodeFactory().textNode((String) value);
        } else if (value instanceof List) {
            ArrayNode arrayNode = MAPPER.createArrayNode();
            for (Object element : (List<?>) value) {
                arrayNode.add(plainValueToJson(element));
            }
            return arrayNode;
        } else if (value instanceof Map) {
            return mapToJson((Map<?, ?>) value);
        }
        throw new DataException("Unsupported schemaless value type " + value.getClass().getName());
    }

    private static String describe(SinkRecord record) {
        return "topic=" + record.topic() + " partition=" + record.kafkaPartition() + " offset=" + record.kafkaOffset();
    }
}
