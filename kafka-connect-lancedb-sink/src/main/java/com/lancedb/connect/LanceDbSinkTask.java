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
import com.lancedb.uniffi.MergeInsertOptions;
import com.lancedb.uniffi.OpenAiEmbeddingConfig;
import com.lancedb.uniffi.QueryOptions;
import com.lancedb.uniffi.RteSharding;
import com.lancedb.uniffi.RteWriteSpec;
import com.lancedb.uniffi.SchemaField;
import com.lancedb.uniffi.SentenceTransformersConfig;
import com.lancedb.uniffi.Table;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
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
 *
 * <p>When {@link LanceDbSinkConnectorConfig#RTE_ENABLED_CONFIG} is true, records are instead
 * upserted with {@code Table.mergeInsert} through LanceDB's real-time engine (RTE, the MemWAL LSM
 * write path). Each table is first given the configured unenforced primary key and RTE write spec
 * if it has none yet; rows are then grouped per shard of the table's installed spec (see
 * {@link RteShardRouter}), since one {@code mergeInsert} call must target a single shard, and a
 * table handle can only keep one shard writer open at a time -- it is closed (flushing it) before
 * switching shards. Upserts keyed on the primary key make redelivered records idempotent.
 *
 * <p>When {@link LanceDbSinkConnectorConfig#BATCH_TIMEOUT_MS_CONFIG} is positive, records are
 * buffered across {@link #put} calls and written once {@link LanceDbSinkConnectorConfig#BATCH_SIZE_CONFIG}
 * records are buffered or the oldest one has waited the timeout, whichever comes first; a timer
 * writes the buffer when no {@code put} arrives in time. {@link #preCommit} then only hands Connect
 * the offsets of written records, so buffering keeps delivery at-least-once.
 *
 * <p>With {@link LanceDbSinkConnectorConfig#DELIVERY_GUARANTEE_CONFIG} set to {@code exactly-once},
 * the append path also stores each row's source topic, partition and offset in the row itself, so
 * they are committed atomically with it (a LanceDB {@code add} is one commit). The first time a
 * partition's records reach a table after an assignment, the task reads back the highest offset
 * already in that table for the partition, then skips every record at or below it. Rows of one
 * partition are always written to a table in offset order, so that highest offset is exactly the
 * point up to which the partition was written. The RTE path needs none of this: its upserts on
 * the primary key are idempotent.
 */
public class LanceDbSinkTask extends SinkTask {
    private static final Logger log = LoggerFactory.getLogger(LanceDbSinkTask.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Exactly-once columns: where each appended row came from in Kafka. */
    static final String KAFKA_TOPIC_COLUMN = "_kafka_topic";
    static final String KAFKA_PARTITION_COLUMN = "_kafka_partition";
    static final String KAFKA_OFFSET_COLUMN = "_kafka_offset";
    /**
     * Up to this many rows past the read-back starting offset, the highest offset is found with one
     * query; beyond it (e.g. a consumer group reset to an old offset), with counts, by bisection.
     */
    long watermarkScanLimit = 10_000L;

    private LanceDbSinkConnectorConfig config;
    private TableSchemaEvolver schemaEvolver;
    private Connection connection;
    private final Map<String, Table> tablesByName = new HashMap<>();
    /** Per-table shard routing, only populated when the RTE write path is enabled. */
    private final Map<String, RteShardRouter> rteRoutersByName = new HashMap<>();
    /**
     * Shard key each table handle's cached MemWAL writer is open on. A handle writes to one shard
     * at a time, so its writer must be closed before it can write to another.
     */
    private final Map<String, Object> rteOpenShardByName = new HashMap<>();
    /**
     * RTE tables written to since their last connector-driven flush (see
     * {@link LanceDbSinkConnectorConfig#RTE_FLUSH_INTERVAL_MS_CONFIG}), in first-write order.
     */
    private final Set<String> rteTablesToFlush = new LinkedHashSet<>();
    /**
     * Runs the periodic RTE flush, when {@link LanceDbSinkConnectorConfig#getRteFlushIntervalMs()}
     * is positive. A timer rather than a check in {@link #put}: Kafka Connect only calls an idle
     * task's {@code put} once per {@code offset.flush.interval.ms} (60 s by default), which would
     * stretch the interval whenever no records arrive.
     */
    private ScheduledExecutorService rteFlushScheduler;
    /**
     * Records received by {@link #put} but not yet written, in arrival order. Only used when
     * {@link LanceDbSinkConnectorConfig#getBatchTimeoutMs()} is positive.
     */
    private final List<SinkRecord> buffer = new ArrayList<>();
    /** {@link System#nanoTime()} when the oldest record of {@link #buffer} was buffered. */
    private long bufferStartNanos;
    /** Next offset to commit per partition: one past the last record written (or skipped). */
    private final Map<TopicPartition, OffsetAndMetadata> writtenOffsets = new HashMap<>();
    /** Writes the buffer once its oldest record reaches the batch timeout, without a put(). */
    private ScheduledThreadPoolExecutor batchTimeoutScheduler;
    /** The pending timeout write of {@link #batchTimeoutScheduler}, if any. */
    private ScheduledFuture<?> batchTimeoutFlush;
    /**
     * A non-retriable failure of a timer-driven write, rethrown by the next {@link #put} or
     * {@link #preCommit} since the timer thread cannot fail the task itself.
     */
    private RuntimeException batchTimeoutFailure;
    /**
     * Exactly-once only: per table, per source partition, what is known to be written there. Loaded
     * from the table on the partition's first record, then kept up to date by every write; dropped
     * when the partition is revoked or a write to the table fails, to be read back again.
     */
    private final Map<String, Map<TopicPartition, Watermark>> watermarksByTable = new HashMap<>();

    /**
     * Rows of one source partition in one table: those at or above {@code floor} are known; the
     * highest of their offsets is {@code lastWritten} ({@code floor - 1} if there are none).
     */
    private static final class Watermark {
        final long floor;
        long lastWritten;

        Watermark(long floor, long lastWritten) {
            this.floor = floor;
            this.lastWritten = lastWritten;
        }
    }
    /**
     * Guards the table handles and the maps above: {@link #put} and {@link #stop} run on the
     * worker's task thread, the periodic RTE flush on {@link #rteFlushScheduler}'s thread and the
     * batch timeout write on {@link #batchTimeoutScheduler}'s.
     */
    private final Object lock = new Object();

    @Override
    public String version() {
        return VersionUtil.getVersion();
    }

    @Override
    public void start(Map<String, String> props) {
        config = new LanceDbSinkConnectorConfig(props);
        schemaEvolver = new TableSchemaEvolver(config, this::awaitOperation);
        try {
            connection = await(openConnection(), config.getConnectTimeoutMs());
        } catch (Exception e) {
            throw new ConnectException("Failed to connect to LanceDB at '" + config.getUri() + "'", unwrap(e));
        }
        log.info("Connected to LanceDB at '{}'", config.getUri());
        registerEmbeddingProviderIfConfigured();
        startRteFlushScheduler();
        startBatchTimeoutScheduler();
    }

    private boolean isBuffering() {
        return config.getBatchTimeoutMs() > 0;
    }

    private void startBatchTimeoutScheduler() {
        if (!isBuffering()) {
            return; // Every put() is written right away.
        }
        batchTimeoutScheduler = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable, "lancedb-batch-timeout");
            thread.setDaemon(true);
            return thread;
        });
        // On stop(), drop pending timeouts but let a write in progress finish.
        batchTimeoutScheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        batchTimeoutScheduler.setRemoveOnCancelPolicy(true);
        log.info("Buffering up to {} records or {} ms before writing to LanceDB",
                config.getBatchSize(), config.getBatchTimeoutMs());
    }

    private void startRteFlushScheduler() {
        long intervalMs = config.getRteFlushIntervalMs();
        if (!config.isRteEnabled() || intervalMs <= 0) {
            return; // LanceDB decides when to flush.
        }
        rteFlushScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "lancedb-rte-flush");
            thread.setDaemon(true);
            return thread;
        });
        // Fixed delay, so a slow flush never queues up back-to-back runs.
        rteFlushScheduler.scheduleWithFixedDelay(() -> {
            try {
                flushPendingRte();
            } catch (Throwable t) {
                // An exception escaping here would cancel every later run.
                log.error("Unexpected error in the periodic RTE flush", t);
            }
        }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        log.info("Flushing RTE tables every {} ms", intervalMs);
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
        String hostOverride = config.getHostOverride();
        if (apiKey == null && region == null && hostOverride == null) {
            return Lancedb.connect(config.getUri());
        }
        ConnectOptions options = new ConnectOptions(
                apiKey,
                region,
                hostOverride,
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
        // Validate up front, so a bad record fails this put() rather than a later, buffered write.
        for (SinkRecord record : records) {
            if (record.value() != null) {
                requireVector(record);
            }
        }
        if (!isBuffering()) {
            if (records.isEmpty()) {
                return;
            }
            synchronized (lock) {
                writeRecords(records);
            }
            return;
        }
        synchronized (lock) {
            rethrowBatchTimeoutFailure();
            bufferAndMaybeWrite(records);
        }
    }

    /**
     * Adds {@code records} to the buffer, then writes the whole buffer if it holds at least
     * {@link LanceDbSinkConnectorConfig#getBatchSize()} records or its oldest record has waited
     * {@link LanceDbSinkConnectorConfig#getBatchTimeoutMs()}; otherwise leaves it to a later
     * put() or to the timer.
     */
    private void bufferAndMaybeWrite(Collection<SinkRecord> records) {
        if (buffer.isEmpty()) {
            bufferStartNanos = System.nanoTime();
        }
        buffer.addAll(records);
        try {
            if (buffer.size() >= config.getBatchSize() || batchTimeoutRemainingNanos() <= 0) {
                writeBuffer();
            }
        } catch (RetriableException e) {
            // Connect redelivers this same put() after backing off: take its records back out so
            // they are not buffered twice. Older records stay buffered for the retry.
            buffer.subList(buffer.size() - records.size(), buffer.size()).clear();
            throw e;
        } finally {
            if (!buffer.isEmpty()) {
                scheduleBatchTimeoutFlush();
            }
        }
    }

    private long batchTimeoutRemainingNanos() {
        long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(config.getBatchTimeoutMs());
        return timeoutNanos - (System.nanoTime() - bufferStartNanos);
    }

    /** Arms the timer for the current buffer, unless a timeout write is already pending. */
    private void scheduleBatchTimeoutFlush() {
        if (batchTimeoutFlush != null && !batchTimeoutFlush.isDone()) {
            return;
        }
        batchTimeoutFlush = batchTimeoutScheduler.schedule(
                this::flushOnBatchTimeout, Math.max(0L, batchTimeoutRemainingNanos()), TimeUnit.NANOSECONDS);
    }

    private void cancelBatchTimeoutFlush() {
        if (batchTimeoutFlush != null) {
            batchTimeoutFlush.cancel(false);
            batchTimeoutFlush = null;
        }
    }

    /**
     * Runs on {@link #batchTimeoutScheduler}: writes the buffer if its oldest record has waited
     * the batch timeout. A retriable failure is retried after another timeout (the buffer is
     * kept, and the next put() also retries it); any other failure is kept for the next put() or
     * preCommit() to rethrow, failing the task.
     */
    void flushOnBatchTimeout() {
        synchronized (lock) {
            // A put() may have written the buffer, and maybe started a new one, while this run
            // waited for the lock: that newer buffer has its own timer.
            if (buffer.isEmpty() || batchTimeoutFailure != null || batchTimeoutRemainingNanos() > 0) {
                return;
            }
            try {
                writeBuffer();
            } catch (RetriableException e) {
                log.warn("Failed to write {} buffered record(s) on batch timeout; retrying in {} ms",
                        buffer.size(), config.getBatchTimeoutMs(), e);
                batchTimeoutFlush = batchTimeoutScheduler.schedule(
                        this::flushOnBatchTimeout, config.getBatchTimeoutMs(), TimeUnit.MILLISECONDS);
            } catch (RuntimeException e) {
                log.error("Failed to write {} buffered record(s) on batch timeout", buffer.size(), e);
                batchTimeoutFailure = e;
            }
        }
    }

    private void rethrowBatchTimeoutFailure() {
        if (batchTimeoutFailure != null) {
            throw new ConnectException(
                    "A buffered write triggered by " + LanceDbSinkConnectorConfig.BATCH_TIMEOUT_MS_CONFIG
                            + " failed",
                    batchTimeoutFailure);
        }
    }

    /**
     * Writes every buffered record, then empties the buffer and records their offsets as
     * committable. On failure the buffer is left as it was.
     */
    private void writeBuffer() {
        cancelBatchTimeoutFlush();
        if (buffer.isEmpty()) {
            return;
        }
        writeRecords(buffer);
        for (SinkRecord record : buffer) {
            writtenOffsets.merge(
                    sourcePartition(record),
                    new OffsetAndMetadata(sourceOffset(record) + 1),
                    (a, b) -> a.offset() >= b.offset() ? a : b);
        }
        buffer.clear();
    }

    /**
     * With buffering, commits only the offsets of records already written to LanceDB: buffered
     * ones are redelivered after a restart or rebalance. Without it, every record handed to put()
     * has been written by the time Connect calls this.
     */
    @Override
    public Map<TopicPartition, OffsetAndMetadata> preCommit(Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        if (!isBuffering()) {
            return super.preCommit(currentOffsets);
        }
        synchronized (lock) {
            rethrowBatchTimeoutFailure();
            Map<TopicPartition, OffsetAndMetadata> committable = new HashMap<>();
            for (TopicPartition partition : currentOffsets.keySet()) {
                OffsetAndMetadata written = writtenOffsets.get(partition);
                if (written != null) {
                    committable.put(partition, written);
                }
            }
            return committable;
        }
    }

    /**
     * Drops the buffered records of partitions this task no longer owns: their offsets were not
     * committed, so the partitions' new owner reads them again.
     */
    @Override
    public void close(Collection<TopicPartition> partitions) {
        synchronized (lock) {
            Set<TopicPartition> closed = new HashSet<>(partitions);
            // Another task may write these partitions next: read their watermarks back if they return.
            for (Map<TopicPartition, Watermark> watermarks : watermarksByTable.values()) {
                watermarks.keySet().removeAll(closed);
            }
            if (!isBuffering()) {
                return;
            }
            int before = buffer.size();
            buffer.removeIf(record -> closed.contains(sourcePartition(record)));
            if (buffer.size() < before) {
                log.info("Dropped {} buffered record(s) of revoked partitions {}; they will be redelivered",
                        before - buffer.size(), closed);
            }
            writtenOffsets.keySet().removeAll(closed);
            if (buffer.isEmpty()) {
                cancelBatchTimeoutFlush();
            }
        }
    }

    /** The record's partition as Connect tracks its offsets: before any SMT renamed its topic. */
    private static TopicPartition sourcePartition(SinkRecord record) {
        try {
            return new TopicPartition(record.originalTopic(), record.originalKafkaPartition());
        } catch (NoSuchMethodError e) { // Connect worker older than 3.6
            return new TopicPartition(record.topic(), record.kafkaPartition());
        }
    }

    private static long sourceOffset(SinkRecord record) {
        try {
            return record.originalKafkaOffset();
        } catch (NoSuchMethodError e) { // Connect worker older than 3.6
            return record.kafkaOffset();
        }
    }

    private void writeRecords(Collection<SinkRecord> records) {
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

    /**
     * Fails on a record without a vector, unless the connector computes it (an embedding provider)
     * or {@link LanceDbSinkConnectorConfig#ALLOW_NO_VECTOR_FIELD_CONFIG} lets it be filled in later.
     */
    private void requireVector(SinkRecord record) {
        if (config.getEmbeddingProvider() != LanceDbSinkConnectorConfig.EmbeddingProvider.NONE
                || config.isNoVectorFieldAllowed()) {
            return;
        }
        if (!RecordConverter.hasVector(record, config.getVectorField())) {
            throw new DataException(
                    "Record at " + describe(record) + " has no vector in field '" + config.getVectorField()
                            + "' (missing, null, or empty). Set '"
                            + LanceDbSinkConnectorConfig.ALLOW_NO_VECTOR_FIELD_CONFIG
                            + "=true' to write such records with a null vector, e.g. when it is computed "
                            + "later by a feature-engineering job.");
        }
    }

    private void writeToTable(String tableName, List<SinkRecord> records) {
        Table table = tableFor(tableName, records.get(0));
        // Reconcile the table's columns with every record shape in the batch before writing it.
        // This is a single equality check per record once a shape has been reconciled. Applying
        // all alterations first gives the same rows as interleaving them with the writes (a row
        // written before a drop loses that column either way), while keeping write batches whole.
        if (schemaEvolver.isEnabled()) {
            for (SinkRecord record : records) {
                evolveSchema(tableName, table, record);
            }
        }
        writeRows(tableName, table, records);
    }

    private void writeRows(String tableName, Table table, List<SinkRecord> records) {
        if (config.isRteEnabled()) {
            upsertThroughRte(tableName, table, records);
        } else {
            append(tableName, table, records);
        }
    }

    /** Adds/drops columns of {@code table} so it matches {@code record}'s schema, if needed. */
    private void evolveSchema(String tableName, Table table, SinkRecord record) {
        if (!schemaEvolver.needsCheck(tableName, record)) {
            return;
        }
        TableSchemaEvolver.Plan plan = schemaEvolver.plan(tableName, table, record, protectedColumns(tableName));
        if (plan.altersTable() && rteRoutersByName.containsKey(tableName)) {
            // Flush the open MemWAL shard writer first, so no buffered rows of the old schema
            // straddle the change; it reopens lazily on the next write.
            awaitOperation(table.closeRteWriters(), "close the RTE shard writer of LanceDB table '" + tableName + "'");
            rteOpenShardByName.remove(tableName);
        }
        schemaEvolver.apply(tableName, table, record, plan);
    }

    /** Columns schema evolution must never drop from {@code tableName}. */
    private Set<String> protectedColumns(String tableName) {
        Set<String> columns = new java.util.HashSet<>();
        if (config.getEmbeddingProvider() == LanceDbSinkConnectorConfig.EmbeddingProvider.NONE) {
            columns.add(config.getVectorField());
        } else {
            columns.add(config.getEmbeddingSourceField());
            String dest = config.getEmbeddingDestField();
            columns.add(dest != null ? dest : config.getEmbeddingSourceField() + "_embedding");
        }
        if (isExactlyOnceAppend()) {
            columns.add(KAFKA_TOPIC_COLUMN);
            columns.add(KAFKA_PARTITION_COLUMN);
            columns.add(KAFKA_OFFSET_COLUMN);
        }
        if (config.isRteEnabled()) {
            columns.add(config.getRtePrimaryKey());
            RteShardRouter router = rteRoutersByName.get(tableName);
            if (router != null && router.column() != null) {
                columns.add(router.column());
            }
        }
        return columns;
    }

    /**
     * Awaits one LanceDB operation, rethrowing a failure as a {@link RetriableException} or
     * {@link ConnectException} naming {@code what} was attempted.
     */
    private <T> T awaitOperation(CompletableFuture<T> future, String what) {
        try {
            return await(future, config.getRequestTimeoutMs());
        } catch (Exception e) {
            Throwable cause = unwrap(e);
            String message = "Failed to " + what;
            if (isRetriable(cause)) {
                throw new RetriableException(message, cause);
            }
            throw new ConnectException(message, cause);
        }
    }

    private boolean isExactlyOnceAppend() {
        return config.getDeliveryGuarantee() == LanceDbSinkConnectorConfig.DeliveryGuarantee.EXACTLY_ONCE
                && !config.isRteEnabled();
    }

    /**
     * The classic write path: appends every row with {@code Table.add}. With exactly-once, records
     * already in the table are skipped and every row carries its Kafka coordinates.
     */
    private void append(String tableName, Table table, List<SinkRecord> records) {
        if (!isExactlyOnceAppend()) {
            List<String> rows = new ArrayList<>(records.size());
            for (SinkRecord record : records) {
                rows.add(RecordConverter.toJsonRow(record));
            }
            writeInBatches(tableName, rows, batch -> table.add(batch));
            return;
        }

        List<SinkRecord> toWrite = skipAlreadyWritten(tableName, table, records);
        if (toWrite.isEmpty()) {
            return;
        }
        List<String> rows = new ArrayList<>(toWrite.size());
        for (SinkRecord record : toWrite) {
            ObjectNode row = (ObjectNode) RecordConverter.toJsonObject(record);
            TopicPartition partition = sourcePartition(record);
            row.put(KAFKA_TOPIC_COLUMN, partition.topic());
            row.put(KAFKA_PARTITION_COLUMN, partition.partition());
            row.put(KAFKA_OFFSET_COLUMN, sourceOffset(record));
            rows.add(row.toString());
        }
        try {
            writeInBatches(tableName, rows, batch -> table.add(batch));
        } catch (RuntimeException e) {
            // Some batches may have been committed: learn how far from the table itself next time.
            watermarksByTable.remove(tableName);
            throw e;
        }
        Map<TopicPartition, Watermark> watermarks = watermarksByTable.get(tableName);
        for (SinkRecord record : toWrite) {
            Watermark watermark = watermarks.get(sourcePartition(record));
            watermark.lastWritten = Math.max(watermark.lastWritten, sourceOffset(record));
        }
    }

    /** Drops the records whose offset is at or below what {@code table} already holds. */
    private List<SinkRecord> skipAlreadyWritten(String tableName, Table table, List<SinkRecord> records) {
        Map<TopicPartition, Watermark> watermarks =
                watermarksByTable.computeIfAbsent(tableName, name -> new HashMap<>());
        List<SinkRecord> toWrite = new ArrayList<>(records.size());
        for (SinkRecord record : records) {
            TopicPartition partition = sourcePartition(record);
            long offset = sourceOffset(record);
            Watermark watermark = watermarks.get(partition);
            if (watermark == null || offset < watermark.floor) {
                watermark = new Watermark(offset, lastWrittenOffset(tableName, table, partition, offset));
                watermarks.put(partition, watermark);
                if (watermark.lastWritten >= offset) {
                    log.info("LanceDB table '{}' already holds {} up to offset {}; skipping records up to it",
                            tableName, partition, watermark.lastWritten);
                }
            }
            if (offset > watermark.lastWritten) {
                toWrite.add(record);
            } else {
                log.debug("Skipping record already in LanceDB table '{}' ({})", tableName, describe(record));
            }
        }
        return toWrite;
    }

    /**
     * The highest {@link #KAFKA_OFFSET_COLUMN} of {@code partition}'s rows in {@code table} that is
     * at least {@code from}, or {@code from - 1} if there is none. {@code from} is the first offset
     * the task sees after an assignment, i.e. the committed one, so usually only the rows written
     * since the last offset commit match.
     */
    private long lastWrittenOffset(String tableName, Table table, TopicPartition partition, long from) {
        String what = "read the last offset of " + partition + " written to LanceDB table '" + tableName + "'";
        String partitionFilter = KAFKA_TOPIC_COLUMN + " = '" + partition.topic().replace("'", "''") + "' AND "
                + KAFKA_PARTITION_COLUMN + " = " + partition.partition() + " AND " + KAFKA_OFFSET_COLUMN + " >= ";
        long matching = awaitOperation(table.countRowsWithFilter(partitionFilter + from), what);
        if (matching == 0) {
            return from - 1;
        }
        if (matching <= watermarkScanLimit) {
            List<String> rows = awaitOperation(
                    table.queryWithOptions(new QueryOptions(
                            partitionFilter + from, List.of(KAFKA_OFFSET_COLUMN), (int) matching, null)),
                    what);
            long max = from - 1;
            for (String row : rows) {
                try {
                    max = Math.max(max, MAPPER.readTree(row).get(KAFKA_OFFSET_COLUMN).asLong());
                } catch (Exception e) {
                    throw new ConnectException("Failed to " + what + ": unexpected row " + row, e);
                }
            }
            return max;
        }
        // Gallop then bisect: rows exist at or above `low`, none at or above `high`.
        long low = from;
        long step = watermarkScanLimit;
        long high = from + step;
        while (awaitOperation(table.countRowsWithFilter(partitionFilter + high), what) > 0) {
            low = high;
            step = Math.multiplyExact(step, 2L);
            high = Math.addExact(from, step);
        }
        while (high - low > 1) {
            long mid = low + (high - low) / 2;
            if (awaitOperation(table.countRowsWithFilter(partitionFilter + mid), what) > 0) {
                low = mid;
            } else {
                high = mid;
            }
        }
        return low;
    }

    /** Adds the exactly-once columns {@code table} is missing; rows already there get nulls. */
    private void ensureKafkaColumns(String tableName, Table table) {
        Set<String> existing = new HashSet<>();
        for (SchemaField field : awaitOperation(table.schema(), "read the schema of LanceDB table '" + tableName + "'")) {
            existing.add(field.name());
        }
        List<SchemaField> missing = new ArrayList<>();
        if (!existing.contains(KAFKA_TOPIC_COLUMN)) {
            missing.add(new SchemaField(KAFKA_TOPIC_COLUMN, new DataType.Utf8(), true));
        }
        if (!existing.contains(KAFKA_PARTITION_COLUMN)) {
            missing.add(new SchemaField(KAFKA_PARTITION_COLUMN, new DataType.Int32(), true));
        }
        if (!existing.contains(KAFKA_OFFSET_COLUMN)) {
            missing.add(new SchemaField(KAFKA_OFFSET_COLUMN, new DataType.Int64(), true));
        }
        if (missing.isEmpty()) {
            return;
        }
        log.info("Adding exactly-once columns {} to LanceDB table '{}'",
                missing.stream().map(SchemaField::name).toList(), tableName);
        awaitOperation(table.addColumns(missing), "add exactly-once columns to LanceDB table '" + tableName + "'");
    }

    /**
     * The RTE write path: upserts rows with {@code Table.mergeInsert}, one call per shard (and per
     * {@link LanceDbSinkConnectorConfig#BATCH_SIZE_CONFIG} rows within a shard). Rows keep their
     * relative order within a shard, so a later record for a key wins over an earlier one.
     */
    private void upsertThroughRte(String tableName, Table table, List<SinkRecord> records) {
        RteShardRouter router = rteRoutersByName.get(tableName);
        Map<Object, List<String>> rowsByShard = new LinkedHashMap<>();
        for (SinkRecord record : records) {
            JsonNode row = RecordConverter.toJsonObject(record);
            rowsByShard.computeIfAbsent(router.shardKey(row), key -> new ArrayList<>()).add(row.toString());
        }
        // Start with the shard whose writer is already open, to save one writer switch.
        Object openShard = rteOpenShardByName.get(tableName);
        List<Map.Entry<Object, List<String>>> shards = new ArrayList<>(rowsByShard.entrySet());
        shards.sort((a, b) -> Boolean.compare(!a.getKey().equals(openShard), !b.getKey().equals(openShard)));

        MergeInsertOptions options = rteUpsertOptions();
        for (Map.Entry<Object, List<String>> shard : shards) {
            switchRteShard(tableName, table, shard.getKey());
            writeInBatches(tableName, shard.getValue(), batch -> table.mergeInsert(batch, options));
        }
        rteTablesToFlush.add(tableName);
    }

    /**
     * Flushes every RTE table written to since its last flush; tables whose flush failed stay
     * pending for the next run. Called every
     * {@link LanceDbSinkConnectorConfig#getRteFlushIntervalMs()} by {@link #rteFlushScheduler}.
     */
    void flushPendingRte() {
        synchronized (lock) {
            Iterator<String> pending = rteTablesToFlush.iterator();
            while (pending.hasNext()) {
                String tableName = pending.next();
                if (flushRte(tableName, tablesByName.get(tableName))) {
                    pending.remove();
                }
            }
        }
    }

    /**
     * Flushes one RTE table: {@code flush_rte} on LanceDB Cloud/Enterprise, which seals its
     * memtables into L0; elsewhere, where {@code flush_rte} is not supported, draining and
     * closing this task's shard writer, which reopens lazily on the next write. A failure is only
     * logged and the table is retried on the next interval: its rows are already durable in the
     * write-ahead log, so a missed flush delays their visibility but loses nothing.
     *
     * @return whether the flush succeeded
     */
    private boolean flushRte(String tableName, Table table) {
        if (table == null) {
            return true;
        }
        try {
            if (config.isRemote()) {
                await(table.flushRte(), config.getRequestTimeoutMs());
            } else {
                await(table.closeRteWriters(), config.getRequestTimeoutMs());
                rteOpenShardByName.remove(tableName);
            }
            log.debug("Flushed RTE of LanceDB table '{}'", tableName);
            return true;
        } catch (Exception e) {
            log.warn("Failed to flush RTE of LanceDB table '{}'; retrying in {} ms",
                    tableName, config.getRteFlushIntervalMs(), unwrap(e));
            return false;
        }
    }

    private void switchRteShard(String tableName, Table table, Object shardKey) {
        if (!rteOpenShardByName.containsKey(tableName) || shardKey.equals(rteOpenShardByName.get(tableName))) {
            rteOpenShardByName.put(tableName, shardKey);
            return;
        }
        try {
            await(table.closeRteWriters(), config.getRequestTimeoutMs());
        } catch (Exception e) {
            Throwable cause = unwrap(e);
            String message = "Failed to close the RTE shard writer of LanceDB table '" + tableName + "'";
            if (isRetriable(cause)) {
                throw new RetriableException(message, cause);
            }
            throw new ConnectException(message, cause);
        }
        rteOpenShardByName.put(tableName, shardKey);
    }

    /**
     * An upsert on the configured primary key (which must match the table's unenforced primary
     * key; the remote client rejects an empty {@code on} rather than defaulting it), forced
     * through the MemWAL ({@code useRte = true} errors rather than silently falling back to the
     * standard merge path if the table has no RTE write spec).
     */
    private MergeInsertOptions rteUpsertOptions() {
        return new MergeInsertOptions(
                List.of(config.getRtePrimaryKey()), // on: must equal the table's unenforced primary key
                true, // whenMatchedUpdateAll
                null, // whenMatchedUpdateAllFilter
                true, // whenNotMatchedInsertAll
                false, // whenNotMatchedBySourceDelete
                null, // whenNotMatchedBySourceDeleteFilter
                null, // useIndex
                true, // useRte
                null, // validateSingleShard: keep the default (check every row)
                config.getRequestTimeoutMs());
    }

    private interface BatchWrite {
        CompletableFuture<?> write(List<String> batch);
    }

    private void writeInBatches(String tableName, List<String> rows, BatchWrite write) {
        int batchSize = config.getBatchSize();
        for (int start = 0; start < rows.size(); start += batchSize) {
            List<String> batch = rows.subList(start, Math.min(start + batchSize, rows.size()));
            try {
                await(write.write(batch), config.getRequestTimeoutMs());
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
        if (isExactlyOnceAppend()) {
            try {
                ensureKafkaColumns(tableName, table);
            } catch (RuntimeException e) {
                closeQuietly(table);
                throw e;
            }
        }
        if (config.isRteEnabled()) {
            try {
                rteRoutersByName.put(tableName, prepareRte(tableName, table));
            } catch (RuntimeException e) {
                closeQuietly(table);
                throw e;
            }
        }
        tablesByName.put(tableName, table);
        return table;
    }

    /**
     * Makes sure {@code table} has an RTE write spec -- installing the configured unenforced
     * primary key and spec if it has none -- and returns a router for the spec actually installed
     * (which, for a table that already had one, may differ from the configured one).
     */
    private RteShardRouter prepareRte(String tableName, Table table) {
        long timeout = config.getRequestTimeoutMs();
        RteWriteSpec spec;
        try {
            spec = await(table.getRteSpec(), timeout);
        } catch (Exception e) {
            throw new ConnectException("Failed to read the RTE write spec of LanceDB table '" + tableName + "'", unwrap(e));
        }

        if (spec == null) {
            spec = installRte(tableName, table);
        } else {
            log.info("LanceDB table '{}' already has an RTE write spec, routing writes by it: {}", tableName, describe(spec));
        }

        List<SchemaField> schema = null;
        if (spec.sharding() instanceof RteSharding.Bucket) {
            try {
                schema = await(table.schema(), timeout);
            } catch (Exception e) {
                log.warn(
                        "Could not read the schema of LanceDB table '{}'; bucket-sharded writes will be "
                                + "grouped by sharding column value instead of by bucket",
                        tableName,
                        unwrap(e));
            }
        }
        return RteShardRouter.forSpec(spec.sharding(), schema);
    }

    private RteWriteSpec installRte(String tableName, Table table) {
        long timeout = config.getRequestTimeoutMs();
        List<String> primaryKey = List.of(config.getRtePrimaryKey());
        RteWriteSpec configured = configuredRteSpec();

        Exception primaryKeyFailure = null;
        try {
            await(table.setUnenforcedPrimaryKey(primaryKey), timeout);
        } catch (Exception e) {
            // Possibly already set (e.g. by another task racing on the same table, or by the
            // table's owner): enabling the RTE below fails with a clear error if it truly is not.
            primaryKeyFailure = e;
            log.debug("Setting the unenforced primary key {} on LanceDB table '{}' failed", primaryKey, tableName, unwrap(e));
        }

        try {
            await(table.enableRte(configured), timeout);
            log.info(
                    "Enabled RTE on LanceDB table '{}' with primary key {} and write spec {}",
                    tableName,
                    primaryKey,
                    describe(configured));
            return configured;
        } catch (Exception e) {
            // Another task may have installed a spec concurrently; use it if so.
            try {
                RteWriteSpec installed = await(table.getRteSpec(), timeout);
                if (installed != null) {
                    log.info("LanceDB table '{}' got an RTE write spec concurrently, routing writes by it: {}", tableName, describe(installed));
                    return installed;
                }
            } catch (Exception ignored) {
                // Report the original failure below.
            }
            ConnectException failure = new ConnectException(
                    "Failed to enable RTE on LanceDB table '" + tableName + "' (primary key " + primaryKey + ")",
                    unwrap(e));
            if (primaryKeyFailure != null) {
                failure.addSuppressed(unwrap(primaryKeyFailure));
            }
            throw failure;
        }
    }

    private RteWriteSpec configuredRteSpec() {
        RteSharding sharding;
        switch (config.getRteSharding()) {
            case BUCKET:
                sharding = new RteSharding.Bucket(config.getRteShardingColumn(), config.getRteShardingNumBuckets());
                break;
            case IDENTITY:
                sharding = new RteSharding.Identity(config.getRteShardingColumn());
                break;
            case UNSHARDED:
                sharding = new RteSharding.Unsharded();
                break;
            default:
                throw new IllegalStateException("Unhandled RTE sharding: " + config.getRteSharding());
        }
        return new RteWriteSpec(sharding, config.getRteMaintainedIndexes(), Map.of());
    }

    private static String describe(RteWriteSpec spec) {
        return "sharding=" + spec.sharding() + " maintainedIndexes=" + spec.maintainedIndexes();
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
                List<RecordConverter.InferredField> inferred = RecordConverter.inferSchema(
                        sampleRecord,
                        config.getVectorField(),
                        config.getVectorDimension(),
                        config.isNoVectorFieldAllowed());
                if (inferred.stream().noneMatch(f -> f.kind == RecordConverter.InferredField.Kind.VECTOR)) {
                    log.warn(
                            "Auto-creating LanceDB table '{}' without a vector column: the first record has "
                                    + "no '{}' and '{}' is unset. Add the column later, e.g. with '{}' once "
                                    + "records carry a vector, or from the job that computes it.",
                            tableName,
                            config.getVectorField(),
                            LanceDbSinkConnectorConfig.VECTOR_DIMENSION_CONFIG,
                            LanceDbSinkConnectorConfig.SCHEMA_EVOLUTION_CONFIG);
                }
                List<SchemaField> schema = toSchemaFields(inferred, nonNullableColumns());
                log.info("Auto-creating LanceDB table '{}' with schema {}", tableName, schema);
                return await(connection.createEmptyTable(tableName, schema), config.getRequestTimeoutMs());
            }

            List<SchemaField> schema =
                    toSchemaFields(RecordConverter.inferScalarSchema(sampleRecord), nonNullableColumns());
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

    /** Primary key columns are created non-nullable on the RTE path; nothing is otherwise. */
    private Set<String> nonNullableColumns() {
        return config.isRteEnabled() ? Set.of(config.getRtePrimaryKey()) : Set.of();
    }

    private static List<SchemaField> toSchemaFields(
            List<RecordConverter.InferredField> inferred, Set<String> nonNullableColumns) {
        List<SchemaField> fields = new ArrayList<>(inferred.size());
        for (RecordConverter.InferredField field : inferred) {
            fields.add(new SchemaField(field.name, toDataType(field), !nonNullableColumns.contains(field.name)));
        }
        return fields;
    }

    static DataType toDataType(RecordConverter.InferredField field) {
        switch (field.kind) {
            case BOOLEAN:
                return new DataType.Boolean();
            case INT32:
                return new DataType.Int32();
            case INT64:
                return new DataType.Int64();
            case FLOAT32:
                return new DataType.Float32();
            case FLOAT64:
                return new DataType.Float64();
            case UTF8:
                return new DataType.Utf8();
            case VECTOR:
                return new DataType.Vector(field.vectorDimension);
            default:
                throw new IllegalStateException("Unhandled inferred field kind: " + field.kind);
        }
    }

    @Override
    public void stop() {
        // Outside the lock: a flush in progress holds it until it completes.
        stopRteFlushScheduler();
        stopBatchTimeoutScheduler();
        synchronized (lock) {
            closeTablesAndConnection();
        }
    }

    private void stopRteFlushScheduler() {
        if (rteFlushScheduler == null) {
            return;
        }
        rteFlushScheduler.shutdown();
        try {
            if (!rteFlushScheduler.awaitTermination(config.getRequestTimeoutMs(), TimeUnit.MILLISECONDS)) {
                rteFlushScheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            rteFlushScheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        rteFlushScheduler = null;
    }

    /**
     * Records still buffered are not written: their offsets were never committed, so they are
     * redelivered when the task restarts.
     */
    private void stopBatchTimeoutScheduler() {
        if (batchTimeoutScheduler == null) {
            return;
        }
        batchTimeoutScheduler.shutdown();
        try {
            if (!batchTimeoutScheduler.awaitTermination(config.getRequestTimeoutMs(), TimeUnit.MILLISECONDS)) {
                batchTimeoutScheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            batchTimeoutScheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        batchTimeoutScheduler = null;
    }

    /** Closing the RTE shard writers below also flushes whatever the timer had not yet. */
    private void closeTablesAndConnection() {
        for (Map.Entry<String, Table> entry : tablesByName.entrySet()) {
            if (rteRoutersByName.containsKey(entry.getKey())) {
                // Drain and close the cached MemWAL shard writers before dropping the handle.
                try {
                    await(entry.getValue().closeRteWriters(), config.getRequestTimeoutMs());
                } catch (Exception e) {
                    log.warn("Failed to close RTE writers of LanceDB table '{}'", entry.getKey(), unwrap(e));
                }
            }
            closeQuietly(entry.getValue());
        }
        tablesByName.clear();
        rteRoutersByName.clear();
        rteOpenShardByName.clear();
        rteTablesToFlush.clear();
        if (!buffer.isEmpty()) {
            log.info("Stopping with {} unwritten buffered record(s); they will be redelivered", buffer.size());
        }
        buffer.clear();
        writtenOffsets.clear();
        watermarksByTable.clear();
        batchTimeoutFlush = null;
        batchTimeoutFailure = null;
        if (schemaEvolver != null) {
            schemaEvolver.clear();
        }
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
