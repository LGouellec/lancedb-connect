package com.lancedb.connect;

import com.lancedb.uniffi.BedrockEmbeddingConfig;
import com.lancedb.uniffi.CohereEmbeddingConfig;
import com.lancedb.uniffi.Connection;
import com.lancedb.uniffi.ConnectOptions;
import com.lancedb.uniffi.DataType;
import com.lancedb.uniffi.EmbeddingColumn;
import com.lancedb.uniffi.EmbeddingRegistry;
import com.lancedb.uniffi.Error;
import com.lancedb.uniffi.GeminiEmbeddingConfig;
import com.lancedb.uniffi.IbmWatsonxEmbeddingConfig;
import com.lancedb.uniffi.Lancedb;
import com.lancedb.uniffi.OpenAiEmbeddingConfig;
import com.lancedb.uniffi.SchemaField;
import com.lancedb.uniffi.SentenceTransformersConfig;
import com.lancedb.uniffi.Table;

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Writes {@link SinkRecord}s into LanceDB tables via the {@code lancedb-uniffi} Java binding.
 *
 * <p>Records are grouped by destination table (see
 * {@link LanceDbSinkConnectorConfig#TABLE_NAME_FORMAT_CONFIG}) and appended with
 * {@code Table.add}. A table that does not exist yet is auto-created (see
 * {@link LanceDbSinkConnectorConfig#TABLE_AUTO_CREATE_CONFIG}), with its schema inferred from the
 * first record seen for it -- see {@link RecordConverter#inferSchema}. This gives at-least-once
 * delivery: {@link #put} blocks on each LanceDB write and only returns once every batch in the
 * call has been committed, so Connect only advances offsets past records that were durably
 * written; a task restart after a partial failure may re-append already-written rows.
 */
public class LanceDbSinkTask extends SinkTask {
    private static final Logger log = LoggerFactory.getLogger(LanceDbSinkTask.class);

    private LanceDbSinkConnectorConfig config;
    private Connection connection;
    private final Map<String, Table> tablesByName = new HashMap<>();

    @Override
    public String version() {
        return VersionUtil.getVersion();
    }

    @Override
    public void start(Map<String, String> props) {
        config = new LanceDbSinkConnectorConfig(props);
        try {
            connection = await(openConnection(), config.getConnectTimeoutMs());
        } catch (Exception e) {
            throw new ConnectException("Failed to connect to LanceDB at '" + config.getUri() + "'", unwrap(e));
        }
        log.info("Connected to LanceDB at '{}'", config.getUri());
        registerEmbeddingProviderIfConfigured();
    }

    /**
     * Registers the configured built-in LanceDB embedding provider (if any) under
     * {@link LanceDbSinkConnectorConfig#getEmbeddingName()}, so that auto-created tables can
     * reference it by name (see {@link #openOrCreateTable}) and so that {@code Table.add} keeps
     * being able to recompute it after a task restart, since the registry lives only in this
     * task's memory.
     */
    private void registerEmbeddingProviderIfConfigured() {
        LanceDbSinkConnectorConfig.EmbeddingProvider provider = config.getEmbeddingProvider();
        if (provider == LanceDbSinkConnectorConfig.EmbeddingProvider.NONE) {
            return;
        }
        try (EmbeddingRegistry registry = connection.embeddingRegistry()) {
            switch (provider) {
                case OPENAI:
                    registry.registerOpenai(
                            config.getEmbeddingName(),
                            new OpenAiEmbeddingConfig(
                                    config.getEmbeddingOpenAiApiKey(),
                                    config.getEmbeddingOpenAiModel(),
                                    config.getEmbeddingOpenAiApiBase(),
                                    config.getEmbeddingOpenAiOrgId()));
                    break;
                case BEDROCK:
                    await(
                            registry.registerBedrock(
                                    config.getEmbeddingName(),
                                    new BedrockEmbeddingConfig(
                                            config.getEmbeddingBedrockModel(),
                                            config.getEmbeddingBedrockRegion(),
                                            config.getEmbeddingBedrockEndpointUrl(),
                                            config.getEmbeddingBedrockAccessKeyId(),
                                            config.getEmbeddingBedrockSecretAccessKey(),
                                            config.getEmbeddingBedrockSessionToken())),
                            config.getConnectTimeoutMs());
                    break;
                case SENTENCE_TRANSFORMERS:
                    registry.registerSentenceTransformers(
                            config.getEmbeddingName(),
                            new SentenceTransformersConfig(
                                    config.getEmbeddingSentenceTransformersModel(),
                                    config.isEmbeddingSentenceTransformersNormalizeEnabled(),
                                    config.getEmbeddingSentenceTransformersDimension(),
                                    config.getEmbeddingSentenceTransformersRevision(),
                                    config.getEmbeddingSentenceTransformersConfigPath(),
                                    config.getEmbeddingSentenceTransformersTokenizerPath(),
                                    config.getEmbeddingSentenceTransformersModelPath()));
                    break;
                case COHERE:
                    registry.registerCohere(
                            config.getEmbeddingName(),
                            new CohereEmbeddingConfig(
                                    config.getEmbeddingCohereApiKey(),
                                    config.getEmbeddingCohereModel(),
                                    config.getEmbeddingCohereDimension(),
                                    config.getEmbeddingCohereInputType(),
                                    config.getEmbeddingCohereApiBase()));
                    break;
                case GEMINI:
                    registry.registerGemini(
                            config.getEmbeddingName(),
                            new GeminiEmbeddingConfig(
                                    config.getEmbeddingGeminiApiKey(),
                                    config.getEmbeddingGeminiModel(),
                                    config.getEmbeddingGeminiDimension(),
                                    config.getEmbeddingGeminiTaskType(),
                                    config.getEmbeddingGeminiApiBase()));
                    break;
                case IBM_WATSONX:
                    registry.registerIbmWatsonx(
                            config.getEmbeddingName(),
                            new IbmWatsonxEmbeddingConfig(
                                    config.getEmbeddingIbmWatsonxApiKey(),
                                    config.getEmbeddingIbmWatsonxModelId(),
                                    config.getEmbeddingIbmWatsonxDimension(),
                                    config.getEmbeddingIbmWatsonxProjectId(),
                                    config.getEmbeddingIbmWatsonxUrl(),
                                    config.getEmbeddingIbmWatsonxIamUrl()));
                    break;
                default:
                    throw new IllegalStateException("Unhandled embedding provider: " + provider);
            }
        } catch (Exception e) {
            throw new ConnectException(
                    "Failed to register LanceDB embedding provider '" + provider + "' as '"
                            + config.getEmbeddingName() + "'",
                    unwrap(e));
        }
        log.info("Registered LanceDB embedding provider '{}' as '{}'", provider, config.getEmbeddingName());
    }

    private CompletableFuture<Connection> openConnection() {
        String apiKey = config.getApiKey();
        String region = config.getRegion();
        if (apiKey == null && region == null) {
            return Lancedb.connect(config.getUri());
        }
        ConnectOptions options = new ConnectOptions(
                apiKey,
                region,
                null, // hostOverride
                null, // sqlHostOverride
                Map.of(), // storageOptions
                Map.of(), // namespaceClientProperties
                false, // manifestEnabled
                null, // readConsistencyIntervalMillis
                null, // clientConfig
                null, // oauthConfig
                null // embeddingRegistry
        );
        return Lancedb.connectWithOptions(config.getUri(), options);
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        if (records.isEmpty()) {
            return;
        }

        Map<String, List<SinkRecord>> recordsByTable = new LinkedHashMap<>();
        for (SinkRecord record : records) {
            if (record.value() == null) {
                log.warn("Skipping tombstone record ({})", describe(record));
                continue;
            }
            String tableName = config.tableNameForTopic(record.topic());
            recordsByTable.computeIfAbsent(tableName, name -> new ArrayList<>()).add(record);
        }

        for (Map.Entry<String, List<SinkRecord>> entry : recordsByTable.entrySet()) {
            writeToTable(entry.getKey(), entry.getValue());
        }
    }

    private void writeToTable(String tableName, List<SinkRecord> records) {
        Table table = tableFor(tableName, records.get(0));

        List<String> rows = new ArrayList<>(records.size());
        for (SinkRecord record : records) {
            rows.add(RecordConverter.toJsonRow(record));
        }

        int batchSize = config.getBatchSize();
        for (int start = 0; start < rows.size(); start += batchSize) {
            List<String> batch = rows.subList(start, Math.min(start + batchSize, rows.size()));
            try {
                await(table.add(batch), config.getRequestTimeoutMs());
            } catch (Exception e) {
                Throwable cause = unwrap(e);
                String message = "Failed to write " + batch.size() + " row(s) to LanceDB table '"
                        + tableName + "'";
                if (isRetriable(cause)) {
                    throw new RetriableException(message, cause);
                }
                throw new ConnectException(message, cause);
            }
        }
    }

    private Table tableFor(String tableName, SinkRecord sampleRecord) {
        Table existing = tablesByName.get(tableName);
        if (existing != null) {
            return existing;
        }
        Table table = openOrCreateTable(tableName, sampleRecord);
        tablesByName.put(tableName, table);
        return table;
    }

    private Table openOrCreateTable(String tableName, SinkRecord sampleRecord) {
        try {
            return await(connection.openTable(tableName), config.getRequestTimeoutMs());
        } catch (Exception e) {
            Throwable cause = unwrap(e);
            if (!(cause instanceof Error.TableNotFound)) {
                throw new ConnectException("Failed to open LanceDB table '" + tableName + "'", cause);
            }
        }

        if (!config.isTableAutoCreateEnabled()) {
            throw new ConnectException(
                    "LanceDB table '" + tableName + "' does not exist and "
                            + LanceDbSinkConnectorConfig.TABLE_AUTO_CREATE_CONFIG + " is false.");
        }

        LanceDbSinkConnectorConfig.EmbeddingProvider provider = config.getEmbeddingProvider();
        try {
            if (provider == LanceDbSinkConnectorConfig.EmbeddingProvider.NONE) {
                List<SchemaField> schema = toSchemaFields(
                        RecordConverter.inferSchema(
                                sampleRecord, config.getVectorField(), config.getVectorDimension()));
                log.info("Auto-creating LanceDB table '{}' with schema {}", tableName, schema);
                return await(connection.createEmptyTable(tableName, schema), config.getRequestTimeoutMs());
            }

            List<SchemaField> schema = toSchemaFields(RecordConverter.inferScalarSchema(sampleRecord));
            EmbeddingColumn embeddingColumn = new EmbeddingColumn(
                    config.getEmbeddingSourceField(), config.getEmbeddingDestField(), config.getEmbeddingName());
            log.info(
                    "Auto-creating LanceDB table '{}' with schema {} and embedding column '{}' -> '{}' ({})",
                    tableName,
                    schema,
                    embeddingColumn.sourceColumn(),
                    embeddingColumn.destColumn(),
                    embeddingColumn.embeddingName());
            return await(
                    connection.createEmptyTableWithEmbeddings(tableName, schema, List.of(embeddingColumn)),
                    config.getRequestTimeoutMs());
        } catch (Exception e) {
            throw new ConnectException("Failed to auto-create LanceDB table '" + tableName + "'", unwrap(e));
        }
    }

    private static List<SchemaField> toSchemaFields(List<RecordConverter.InferredField> inferred) {
        List<SchemaField> fields = new ArrayList<>(inferred.size());
        for (RecordConverter.InferredField field : inferred) {
            DataType dataType;
            switch (field.kind) {
                case BOOLEAN:
                    dataType = new DataType.Boolean();
                    break;
                case INT32:
                    dataType = new DataType.Int32();
                    break;
                case INT64:
                    dataType = new DataType.Int64();
                    break;
                case FLOAT32:
                    dataType = new DataType.Float32();
                    break;
                case FLOAT64:
                    dataType = new DataType.Float64();
                    break;
                case UTF8:
                    dataType = new DataType.Utf8();
                    break;
                case VECTOR:
                    dataType = new DataType.Vector(field.vectorDimension);
                    break;
                default:
                    throw new IllegalStateException("Unhandled inferred field kind: " + field.kind);
            }
            fields.add(new SchemaField(field.name, dataType, true));
        }
        return fields;
    }

    @Override
    public void stop() {
        for (Table table : tablesByName.values()) {
            closeQuietly(table);
        }
        tablesByName.clear();
        if (connection != null) {
            closeQuietly(connection);
            connection = null;
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Exception e) {
            log.warn("Failed to close LanceDB handle", e);
        }
    }

    private static <T> T await(CompletableFuture<T> future, long timeoutMillis) throws Exception {
        return future.get(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    private static Throwable unwrap(Throwable t) {
        Throwable cause = t;
        while ((cause instanceof ExecutionException || cause instanceof CompletionException)
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    /**
     * Treats a timeout or LanceDB's own {@code Internal} error category (which covers
     * transient/underlying-store failures the binding could not otherwise classify) as
     * retriable; every other {@code Error} variant (bad input, missing table/index, unsupported
     * operation, ...) is treated as terminal.
     */
    private static boolean isRetriable(Throwable cause) {
        return cause instanceof TimeoutException || cause instanceof Error.Internal;
    }

    private static String describe(SinkRecord record) {
        return "topic=" + record.topic() + " partition=" + record.kafkaPartition() + " offset=" + record.kafkaOffset();
    }
}
