package com.lancedb.connect;

import com.lancedb.uniffi.DataType;
import com.lancedb.uniffi.SchemaField;
import com.lancedb.uniffi.Table;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Keeps a destination table's columns in line with the shape of the records written to it (see
 * {@link LanceDbSinkConnectorConfig#SCHEMA_EVOLUTION_CONFIG}).
 *
 * <p>The table is compared against a record the first time that table is written to after the
 * task starts, and again whenever a record's shape (its Connect schema, or for schemaless JSON
 * its set of field names) differs from the last one reconciled for that table -- so the common
 * case of an unchanged schema costs one equality check per record.
 *
 * <ul>
 *   <li>A record field with no matching column is added as a nullable column (existing rows get
 *       null). A field whose type cannot be told yet (a schemaless field that is null on this
 *       record) is retried on a later record; one whose type LanceDB cannot store is skipped
 *       with a warning, as before schema evolution existed.
 *   <li>In {@code add-drop} mode, a column with no matching field is dropped -- only when the
 *       record carries a declared Connect schema, and never for {@code protectedColumns} nor for
 *       a computed column (one LanceDB fills itself, e.g. from a feature-engineering Function).
 *   <li>A field whose type differs from its existing column is only logged: LanceDB cannot
 *       change a column's type in place without rewriting it.
 * </ul>
 */
final class TableSchemaEvolver {
    private static final Logger log = LoggerFactory.getLogger(TableSchemaEvolver.class);

    /** Runs a LanceDB call to completion (blocking), translating failures. */
    interface Await {
        <T> T await(java.util.concurrent.CompletableFuture<T> future, String what);
    }

    private final LanceDbSinkConnectorConfig config;
    private final Await await;
    /** Record shape last reconciled per table. */
    private final Map<String, Object> reconciledShapeByTable = new HashMap<>();
    /** Known columns per table (name to type), refreshed after every alteration. */
    private final Map<String, Map<String, DataType>> columnsByTable = new HashMap<>();
    /** Computed columns per table, refreshed together with {@link #columnsByTable}. */
    private final Map<String, Set<String>> computedColumnsByTable = new HashMap<>();

    TableSchemaEvolver(LanceDbSinkConnectorConfig config, Await await) {
        this.config = config;
        this.await = await;
    }

    boolean isEnabled() {
        return config.getSchemaEvolution() != LanceDbSinkConnectorConfig.SchemaEvolution.NONE;
    }

    /** Whether {@code record} has a different shape than the last one reconciled for the table. */
    boolean needsCheck(String tableName, SinkRecord record) {
        return isEnabled() && !RecordConverter.shapeOf(record).equals(reconciledShapeByTable.get(tableName));
    }

    /** What {@link #plan} decided for one record. */
    record Plan(List<SchemaField> toAdd, List<String> toDrop, boolean complete) {
        boolean altersTable() {
            return !toAdd.isEmpty() || !toDrop.isEmpty();
        }
    }

    /**
     * Computes the columns to add/drop so that the table matches {@code record}. Does not touch the
     * table, other than reading its schema the first time.
     */
    Plan plan(String tableName, Table table, SinkRecord record, Set<String> protectedColumns) {
        Map<String, DataType> columns = columns(tableName, table);
        Set<String> computed = computedColumnsByTable.getOrDefault(tableName, Set.of());
        List<String> fields = RecordConverter.fieldNames(record);
        String vectorField = config.getEmbeddingProvider() == LanceDbSinkConnectorConfig.EmbeddingProvider.NONE
                ? config.getVectorField()
                : null;

        List<SchemaField> toAdd = new ArrayList<>();
        boolean complete = true;
        for (String name : fields) {
            if (computed.contains(name)) {
                // LanceDB fills it itself and the write leaves it out, whatever the record holds.
                continue;
            }
            RecordConverter.InferredField inferred;
            try {
                inferred = RecordConverter.inferField(record, name, vectorField, config.getVectorDimension());
            } catch (DataException e) {
                if (!columns.containsKey(name)) {
                    log.warn("Not adding a column for field '{}' to LanceDB table '{}': {}", name, tableName, e.getMessage());
                }
                continue;
            }
            DataType existing = columns.get(name);
            if (existing == null) {
                if (inferred == null) {
                    complete = false; // e.g. null on this record: retry on a later one
                    continue;
                }
                toAdd.add(new SchemaField(name, LanceDbSinkTask.toDataType(inferred), true));
            } else if (inferred != null && !existing.equals(LanceDbSinkTask.toDataType(inferred))) {
                log.warn(
                        "Field '{}' is now {} in the records but column '{}' of LanceDB table '{}' is {}; "
                                + "LanceDB cannot change a column's type in place, so it is left as is",
                        name,
                        LanceDbSinkTask.toDataType(inferred),
                        name,
                        tableName,
                        existing);
            }
        }

        List<String> toDrop = new ArrayList<>();
        if (config.getSchemaEvolution() == LanceDbSinkConnectorConfig.SchemaEvolution.ADD_DROP
                && RecordConverter.hasDeclaredSchema(record)) {
            Set<String> fieldSet = Set.copyOf(fields);
            for (String column : columns.keySet()) {
                if (!fieldSet.contains(column) && !protectedColumns.contains(column) && !computed.contains(column)) {
                    toDrop.add(column);
                }
            }
        }
        return new Plan(toAdd, toDrop, complete);
    }

    /** Applies {@code plan} to the table and records {@code record}'s shape as reconciled. */
    void apply(String tableName, Table table, SinkRecord record, Plan plan) {
        if (!plan.toAdd().isEmpty()) {
            log.info("Adding columns {} to LanceDB table '{}' to match the record schema", plan.toAdd(), tableName);
            await.await(table.addColumns(plan.toAdd()), "add columns to LanceDB table '" + tableName + "'");
        }
        if (!plan.toDrop().isEmpty()) {
            log.info(
                    "Dropping columns {} from LanceDB table '{}': no longer in the record schema",
                    plan.toDrop(),
                    tableName);
            await.await(table.dropColumns(plan.toDrop()), "drop columns from LanceDB table '" + tableName + "'");
        }
        if (plan.altersTable()) {
            columnsByTable.remove(tableName);
            computedColumnsByTable.remove(tableName);
        }
        if (plan.complete()) {
            reconciledShapeByTable.put(tableName, RecordConverter.shapeOf(record));
        }
    }

    void forget(String tableName) {
        reconciledShapeByTable.remove(tableName);
        columnsByTable.remove(tableName);
        computedColumnsByTable.remove(tableName);
    }

    void clear() {
        reconciledShapeByTable.clear();
        columnsByTable.clear();
        computedColumnsByTable.clear();
    }

    private Map<String, DataType> columns(String tableName, Table table) {
        Map<String, DataType> columns = columnsByTable.get(tableName);
        if (columns == null) {
            columns = new LinkedHashMap<>();
            for (SchemaField field : await.await(table.schema(), "read the schema of LanceDB table '" + tableName + "'")) {
                columns.put(field.name(), field.dataType());
            }
            columnsByTable.put(tableName, columns);
            computedColumnsByTable.put(
                    tableName,
                    Set.copyOf(await.await(
                            table.computedColumns(),
                            "read the computed columns of LanceDB table '" + tableName + "'")));
        }
        return columns;
    }
}
