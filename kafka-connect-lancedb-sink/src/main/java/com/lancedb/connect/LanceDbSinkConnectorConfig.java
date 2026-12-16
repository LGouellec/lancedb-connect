package com.lancedb.connect;

import com.lancedb.uniffi.BedrockEmbeddingModel;
import com.lancedb.uniffi.OpenAiEmbeddingModel;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigException;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Configuration for {@link LanceDbSinkConnector} and {@link LanceDbSinkTask}.
 */
public class LanceDbSinkConnectorConfig extends AbstractConfig {

    /**
     * Which of LanceDB's own built-in embedding functions (if any) computes the vector column
     * for auto-created tables. See {@code lancedb::embeddings} in the underlying binding.
     */
    public enum EmbeddingProvider {
        /** No embedding provider: the vector column is expected to already be in each record. */
        NONE,
        OPENAI,
        BEDROCK,
        SENTENCE_TRANSFORMERS,
        /** Calls Cohere's API directly; no Rust implementation exists in the {@code lancedb} crate. */
        COHERE,
        /** Calls the Gemini API directly; no Rust implementation exists in the {@code lancedb} crate. */
        GEMINI,
        /** Calls the watsonx.ai API directly; no Rust implementation exists in the {@code lancedb} crate. */
        IBM_WATSONX
    }

    /** How an RTE (MemWAL) write spec installed by the connector shards rows. */
    public enum RteSharding {
        /** Every write goes to a single shard. */
        UNSHARDED,
        /** Hash-bucket sharding of {@link #RTE_SHARDING_COLUMN_CONFIG} into a fixed number of buckets. */
        BUCKET,
        /** One shard per distinct value of {@link #RTE_SHARDING_COLUMN_CONFIG}. */
        IDENTITY
    }

    /** How a destination table's columns follow changes in the records' schema. */
    public enum SchemaEvolution {
        /** Never alter an existing table. */
        NONE,
        /** Add a column for every new record field. */
        ADD,
        /** Add columns for new fields and drop columns whose field left the record schema. */
        ADD_DROP
    }

    public static final String URI_CONFIG = "lancedb.uri";
    private static final String URI_DOC =
            "LanceDB database URI. A local filesystem path (e.g. /data/lancedb), an object-store URI "
                    + "(s3://bucket/path, gs://bucket/path, az://container/path), or a LanceDB "
                    + "Cloud/Enterprise URI (db://my-database).";

    public static final String API_KEY_CONFIG = "lancedb.api.key";
    private static final String API_KEY_DOC =
            "API key for LanceDB Cloud/Enterprise connections. Leave unset for local or "
                    + "object-store URIs.";

    public static final String REGION_CONFIG = "lancedb.region";
    private static final String REGION_DOC = "Region for LanceDB Cloud/Enterprise connections.";

    public static final String HOST_OVERRIDE_CONFIG = "lancedb.host.override";
    private static final String HOST_OVERRIDE_DOC =
            "Endpoint of a self-hosted LanceDB Enterprise cluster (e.g. https://lancedb.example.com), "
                    + "used instead of the LanceDB Cloud endpoint derived from lancedb.uri and "
                    + "lancedb.region. Only applies to db:// URIs.";

    public static final String TABLE_NAME_FORMAT_CONFIG = "lancedb.table.name.format";
    public static final String TABLE_NAME_FORMAT_DEFAULT = "${topic}";
    private static final String TABLE_NAME_FORMAT_DOC =
            "Format string used to derive the destination LanceDB table name from a record's "
                    + "Kafka topic. The placeholder '${topic}' is replaced with the record's topic name.";

    public static final String TABLE_AUTO_CREATE_CONFIG = "lancedb.table.auto.create";
    public static final boolean TABLE_AUTO_CREATE_DEFAULT = true;
    private static final String TABLE_AUTO_CREATE_DOC =
            "Whether to create a destination table automatically -- inferring its schema from the "
                    + "first record seen for that table -- when it does not already exist. When false, "
                    + "the connector fails records destined for a table that does not already exist.";

    public static final String VECTOR_FIELD_CONFIG = "lancedb.vector.field";
    public static final String VECTOR_FIELD_DEFAULT = "vector";
    private static final String VECTOR_FIELD_DOC =
            "Name of the top-level record field holding the embedding vector, expected to be an "
                    + "array/list of numbers.";

    public static final String ALLOW_NO_VECTOR_FIELD_CONFIG = "lancedb.allow.no.vector.field";
    public static final boolean ALLOW_NO_VECTOR_FIELD_DEFAULT = false;
    private static final String ALLOW_NO_VECTOR_FIELD_DOC =
            "Whether records may lack the vector field (absent or null), e.g. because the embedding "
                    + "is computed later by a feature-engineering job that backfills the column. When "
                    + "false (default), such a record fails the task. When true, it is written with a "
                    + "null vector; if it is the first record for a table being auto-created, the "
                    + "vector column is created with " + "'lancedb.vector.dimension'" + " when set, and "
                    + "otherwise left out of the table (added later by 'lancedb.schema.evolution' once "
                    + "a record carries a vector, or by the backfill job). Ignored when "
                    + "'lancedb.embedding.provider' is set, since LanceDB then computes the vector.";

    public static final String VECTOR_DIMENSION_CONFIG = "lancedb.vector.dimension";
    private static final String VECTOR_DIMENSION_DOC =
            "Fixed dimension of the vector field. Only used when a table is being auto-created; "
                    + "if unset, the dimension is inferred from the vector field's length on the first "
                    + "record seen for that table. Set this explicitly if the first record's vector "
                    + "could be null or empty.";

    public static final String BATCH_SIZE_CONFIG = "lancedb.batch.size";
    public static final int BATCH_SIZE_DEFAULT = 1000;
    private static final String BATCH_SIZE_DOC =
            "Maximum number of rows to send to LanceDB in a single add() call. Records handed to "
                    + "put() are chunked into batches of at most this size per destination table. "
                    + "With lancedb.batch.timeout.ms > 0, it is also the number of buffered "
                    + "records that triggers a write.";

    public enum DeliveryGuarantee {
        /** A restart after a partial failure may write some records twice. */
        AT_LEAST_ONCE,
        /** Every record ends up in LanceDB exactly once, even across restarts and rebalances. */
        EXACTLY_ONCE
    }

    public static final String DELIVERY_GUARANTEE_CONFIG = "lancedb.delivery.guarantee";
    private static final String DELIVERY_GUARANTEE_DEFAULT = "at-least-once";
    private static final String DELIVERY_GUARANTEE_DOC =
            "at-least-once (default) or exactly-once. With exactly-once on the append path, every "
                    + "row also stores its source Kafka topic, partition and offset (columns "
                    + "_kafka_topic, _kafka_partition, _kafka_offset, added to existing tables if "
                    + "missing), written in the same commit as the row. When a partition is "
                    + "(re)assigned, the task reads back the last offset written to each table and "
                    + "skips records already there, so redelivered records are never appended twice. "
                    + "With lancedb.rte.enabled=true, upserts on the primary key are already "
                    + "idempotent, so no columns are added.";

    public static final String BATCH_TIMEOUT_MS_CONFIG = "lancedb.batch.timeout.ms";
    public static final long BATCH_TIMEOUT_MS_DEFAULT = 0L;
    private static final String BATCH_TIMEOUT_MS_DOC =
            "Maximum time, in milliseconds, a record may wait in the task's buffer before it is "
                    + "written to LanceDB. When > 0, records are buffered across put() calls and "
                    + "written once " + BATCH_SIZE_CONFIG + " records are buffered or the oldest "
                    + "buffered record has waited this long, whichever comes first; a timer writes "
                    + "the buffer even when no further put() call arrives. Offsets are only "
                    + "committed for written records, so delivery stays at-least-once. "
                    + "0 (default) disables buffering: every put() call is written immediately and "
                    + "only " + BATCH_SIZE_CONFIG + " applies.";

    public static final String CONNECT_TIMEOUT_MS_CONFIG = "lancedb.connect.timeout.ms";
    public static final long CONNECT_TIMEOUT_MS_DEFAULT = 30_000L;
    private static final String CONNECT_TIMEOUT_MS_DOC =
            "Maximum time, in milliseconds, to wait when opening the LanceDB connection.";

    public static final String REQUEST_TIMEOUT_MS_CONFIG = "lancedb.request.timeout.ms";
    public static final long REQUEST_TIMEOUT_MS_DEFAULT = 60_000L;
    private static final String REQUEST_TIMEOUT_MS_DOC =
            "Maximum time, in milliseconds, to wait for a single LanceDB operation "
                    + "(table open/create, row insert) to complete.";

    public static final String EMBEDDING_PROVIDER_CONFIG = "lancedb.embedding.provider";
    private static final String EMBEDDING_PROVIDER_DEFAULT = "none";
    private static final String EMBEDDING_PROVIDER_DOC =
            "Which embedding function computes the vector column for auto-created tables, instead "
                    + "of expecting a precomputed vector already on each record. One of 'none' "
                    + "(default; " + VECTOR_FIELD_CONFIG + "/" + VECTOR_DIMENSION_CONFIG + " apply), "
                    + "'openai', 'bedrock', or 'sentence-transformers' (backed by a real Rust "
                    + "implementation in the lancedb crate), or 'cohere', 'gemini', or 'ibm-watsonx' "
                    + "(implemented in the binding itself, calling each provider's API directly, since "
                    + "lancedb has no Rust implementation of them). When not 'none', "
                    + "'lancedb.embedding.source.field' names the text column embedded, and "
                    + VECTOR_FIELD_CONFIG + "/" + VECTOR_DIMENSION_CONFIG + " are ignored.";

    public static final String EMBEDDING_NAME_CONFIG = "lancedb.embedding.name";
    public static final String EMBEDDING_NAME_DEFAULT = "default";
    private static final String EMBEDDING_NAME_DOC =
            "Name the embedding function is registered under in LanceDB's embedding registry, and "
                    + "referenced by on the table's embedding column. Only used when "
                    + EMBEDDING_PROVIDER_CONFIG + " is not 'none'.";

    public static final String EMBEDDING_SOURCE_FIELD_CONFIG = "lancedb.embedding.source.field";
    public static final String EMBEDDING_SOURCE_FIELD_DEFAULT = "text";
    private static final String EMBEDDING_SOURCE_FIELD_DOC =
            "Name of the top-level text record field to embed. Only used when "
                    + EMBEDDING_PROVIDER_CONFIG + " is not 'none'.";

    public static final String EMBEDDING_DEST_FIELD_CONFIG = "lancedb.embedding.dest.field";
    private static final String EMBEDDING_DEST_FIELD_DOC =
            "Name of the embedding column LanceDB computes and stores the vector in. Defaults to "
                    + "'{" + EMBEDDING_SOURCE_FIELD_CONFIG + "}_embedding' when unset. Only used when "
                    + EMBEDDING_PROVIDER_CONFIG + " is not 'none'.";

    public static final String EMBEDDING_OPENAI_API_KEY_CONFIG = "lancedb.embedding.openai.api.key";
    private static final String EMBEDDING_OPENAI_API_KEY_DOC =
            "OpenAI API key. Required when " + EMBEDDING_PROVIDER_CONFIG + " is 'openai'.";

    public static final String EMBEDDING_OPENAI_MODEL_CONFIG = "lancedb.embedding.openai.model";
    private static final String EMBEDDING_OPENAI_MODEL_DEFAULT = "text-embedding-ada-002";
    private static final List<String> EMBEDDING_OPENAI_MODEL_VALID_VALUES =
            List.of("text-embedding-ada-002", "text-embedding-3-small", "text-embedding-3-large");
    private static final String EMBEDDING_OPENAI_MODEL_DOC =
            "OpenAI embedding model. One of " + EMBEDDING_OPENAI_MODEL_VALID_VALUES + ".";

    public static final String EMBEDDING_OPENAI_API_BASE_CONFIG = "lancedb.embedding.openai.api.base";
    private static final String EMBEDDING_OPENAI_API_BASE_DOC =
            "Overrides the default 'https://api.openai.com/v1' base URL, e.g. for Azure OpenAI or a "
                    + "proxy.";

    public static final String EMBEDDING_OPENAI_ORG_ID_CONFIG = "lancedb.embedding.openai.org.id";
    private static final String EMBEDDING_OPENAI_ORG_ID_DOC = "OpenAI organization ID.";

    public static final String EMBEDDING_BEDROCK_MODEL_CONFIG = "lancedb.embedding.bedrock.model";
    private static final String EMBEDDING_BEDROCK_MODEL_DEFAULT = "titan-embed-text-v1";
    private static final List<String> EMBEDDING_BEDROCK_MODEL_VALID_VALUES =
            List.of("titan-embed-text-v1", "cohere-embed-english-v3");
    private static final String EMBEDDING_BEDROCK_MODEL_DOC =
            "AWS Bedrock embedding model. One of " + EMBEDDING_BEDROCK_MODEL_VALID_VALUES + ".";

    public static final String EMBEDDING_BEDROCK_REGION_CONFIG = "lancedb.embedding.bedrock.region";
    private static final String EMBEDDING_BEDROCK_REGION_DOC =
            "AWS region, e.g. 'us-east-1'. Falls back to the standard AWS region provider chain "
                    + "when unset.";

    public static final String EMBEDDING_BEDROCK_ENDPOINT_URL_CONFIG =
            "lancedb.embedding.bedrock.endpoint.url";
    private static final String EMBEDDING_BEDROCK_ENDPOINT_URL_DOC =
            "Overrides the Bedrock runtime endpoint (e.g. for a VPC endpoint or test double).";

    public static final String EMBEDDING_BEDROCK_ACCESS_KEY_ID_CONFIG =
            "lancedb.embedding.bedrock.access.key.id";
    private static final String EMBEDDING_BEDROCK_ACCESS_KEY_ID_DOC =
            "Explicit static AWS access key ID. Falls back to the standard AWS credential provider "
                    + "chain (environment, shared config/credentials files, container/IMDS credentials) "
                    + "when unset.";

    public static final String EMBEDDING_BEDROCK_SECRET_ACCESS_KEY_CONFIG =
            "lancedb.embedding.bedrock.secret.access.key";
    private static final String EMBEDDING_BEDROCK_SECRET_ACCESS_KEY_DOC =
            "Explicit static AWS secret access key. Must be set together with " + EMBEDDING_BEDROCK_ACCESS_KEY_ID_CONFIG
                    + ".";

    public static final String EMBEDDING_BEDROCK_SESSION_TOKEN_CONFIG =
            "lancedb.embedding.bedrock.session.token";
    private static final String EMBEDDING_BEDROCK_SESSION_TOKEN_DOC =
            "Explicit AWS session token, for temporary credentials. Only meaningful together with "
                    + EMBEDDING_BEDROCK_ACCESS_KEY_ID_CONFIG + "/" + EMBEDDING_BEDROCK_SECRET_ACCESS_KEY_CONFIG + ".";

    public static final String EMBEDDING_SENTENCE_TRANSFORMERS_MODEL_CONFIG =
            "lancedb.embedding.sentence-transformers.model";
    private static final String EMBEDDING_SENTENCE_TRANSFORMERS_MODEL_DOC =
            "HuggingFace 'sentence-transformers/{model}' model name. Defaults to 'all-MiniLM-L6-v2'.";

    public static final String EMBEDDING_SENTENCE_TRANSFORMERS_NORMALIZE_CONFIG =
            "lancedb.embedding.sentence-transformers.normalize";
    public static final boolean EMBEDDING_SENTENCE_TRANSFORMERS_NORMALIZE_DEFAULT = true;
    private static final String EMBEDDING_SENTENCE_TRANSFORMERS_NORMALIZE_DOC =
            "L2-normalize output vectors.";

    public static final String EMBEDDING_SENTENCE_TRANSFORMERS_DIMENSION_CONFIG =
            "lancedb.embedding.sentence-transformers.dimension";
    private static final String EMBEDDING_SENTENCE_TRANSFORMERS_DIMENSION_DOC =
            "Skips a model inference call to detect the embedding dimension, if already known.";

    public static final String EMBEDDING_SENTENCE_TRANSFORMERS_REVISION_CONFIG =
            "lancedb.embedding.sentence-transformers.revision";
    private static final String EMBEDDING_SENTENCE_TRANSFORMERS_REVISION_DOC =
            "HuggingFace repo revision (branch, tag, or commit hash) to load the model from.";

    public static final String EMBEDDING_SENTENCE_TRANSFORMERS_CONFIG_PATH_CONFIG =
            "lancedb.embedding.sentence-transformers.config.path";
    private static final String EMBEDDING_SENTENCE_TRANSFORMERS_CONFIG_PATH_DOC =
            "Path to the config file *inside* the HuggingFace repo. Defaults to 'config.json'.";

    public static final String EMBEDDING_SENTENCE_TRANSFORMERS_TOKENIZER_PATH_CONFIG =
            "lancedb.embedding.sentence-transformers.tokenizer.path";
    private static final String EMBEDDING_SENTENCE_TRANSFORMERS_TOKENIZER_PATH_DOC =
            "Path to the tokenizer file *inside* the HuggingFace repo. Defaults to 'tokenizer.json'.";

    public static final String EMBEDDING_SENTENCE_TRANSFORMERS_MODEL_PATH_CONFIG =
            "lancedb.embedding.sentence-transformers.model.path";
    private static final String EMBEDDING_SENTENCE_TRANSFORMERS_MODEL_PATH_DOC =
            "Path to the model weights file *inside* the HuggingFace repo. Defaults to "
                    + "'model.safetensors'.";

    public static final String EMBEDDING_COHERE_API_KEY_CONFIG = "lancedb.embedding.cohere.api.key";
    private static final String EMBEDDING_COHERE_API_KEY_DOC =
            "Cohere API key. Required when " + EMBEDDING_PROVIDER_CONFIG + " is 'cohere'.";

    public static final String EMBEDDING_COHERE_MODEL_CONFIG = "lancedb.embedding.cohere.model";
    private static final String EMBEDDING_COHERE_MODEL_DOC =
            "Cohere embedding model, e.g. 'embed-english-v3.0'. Required when "
                    + EMBEDDING_PROVIDER_CONFIG + " is 'cohere'. See "
                    + "https://docs.cohere.com/docs/cohere-embed for the full, evolving model list.";

    public static final String EMBEDDING_COHERE_DIMENSION_CONFIG = "lancedb.embedding.cohere.dimension";
    private static final String EMBEDDING_COHERE_DIMENSION_DOC =
            "Output vector dimension for " + EMBEDDING_COHERE_MODEL_CONFIG + " (e.g. 1024 for "
                    + "'embed-english-v3.0', 384 for 'embed-english-light-v3.0'). Cohere has no small "
                    + "fixed model list the way OpenAI/Bedrock do, and no API to discover this without "
                    + "spending a real request, so it must be supplied explicitly. Required when "
                    + EMBEDDING_PROVIDER_CONFIG + " is 'cohere'.";

    public static final String EMBEDDING_COHERE_INPUT_TYPE_CONFIG = "lancedb.embedding.cohere.input.type";
    private static final String EMBEDDING_COHERE_INPUT_TYPE_DOC =
            "'search_document', 'search_query', 'classification', or 'clustering'; required by "
                    + "Cohere's v3 embedding models. Defaults to 'search_document'.";

    public static final String EMBEDDING_COHERE_API_BASE_CONFIG = "lancedb.embedding.cohere.api.base";
    private static final String EMBEDDING_COHERE_API_BASE_DOC =
            "Overrides the default 'https://api.cohere.com' base URL.";

    public static final String EMBEDDING_GEMINI_API_KEY_CONFIG = "lancedb.embedding.gemini.api.key";
    private static final String EMBEDDING_GEMINI_API_KEY_DOC =
            "Google Gemini API key. Required when " + EMBEDDING_PROVIDER_CONFIG + " is 'gemini'.";

    public static final String EMBEDDING_GEMINI_MODEL_CONFIG = "lancedb.embedding.gemini.model";
    private static final String EMBEDDING_GEMINI_MODEL_DOC =
            "Gemini embedding model, e.g. 'text-embedding-004' or 'gemini-embedding-001', with or "
                    + "without the 'models/' prefix Gemini's API itself uses. Required when "
                    + EMBEDDING_PROVIDER_CONFIG + " is 'gemini'.";

    public static final String EMBEDDING_GEMINI_DIMENSION_CONFIG = "lancedb.embedding.gemini.dimension";
    private static final String EMBEDDING_GEMINI_DIMENSION_DOC =
            "Output vector dimension for " + EMBEDDING_GEMINI_MODEL_CONFIG + " (768 for "
                    + "'text-embedding-004'; 'gemini-embedding-001' defaults to 3072 but supports "
                    + "smaller values via output_dimensionality, passed through as this value). Gemini "
                    + "has no small fixed model list the way OpenAI/Bedrock do, so it must be supplied "
                    + "explicitly. Required when " + EMBEDDING_PROVIDER_CONFIG + " is 'gemini'.";

    public static final String EMBEDDING_GEMINI_TASK_TYPE_CONFIG = "lancedb.embedding.gemini.task.type";
    private static final String EMBEDDING_GEMINI_TASK_TYPE_DOC =
            "'RETRIEVAL_DOCUMENT', 'RETRIEVAL_QUERY', 'SEMANTIC_SIMILARITY', 'CLASSIFICATION', "
                    + "'CLUSTERING', 'QUESTION_ANSWERING', 'FACT_VERIFICATION', or "
                    + "'CODE_RETRIEVAL_QUERY'. Defaults to 'RETRIEVAL_DOCUMENT'.";

    public static final String EMBEDDING_GEMINI_API_BASE_CONFIG = "lancedb.embedding.gemini.api.base";
    private static final String EMBEDDING_GEMINI_API_BASE_DOC =
            "Overrides the default 'https://generativelanguage.googleapis.com' base URL.";

    public static final String EMBEDDING_IBM_WATSONX_API_KEY_CONFIG = "lancedb.embedding.ibm-watsonx.api.key";
    private static final String EMBEDDING_IBM_WATSONX_API_KEY_DOC =
            "IBM Cloud API key, exchanged for a short-lived IAM bearer token before every "
                    + "embedding call. Required when " + EMBEDDING_PROVIDER_CONFIG + " is 'ibm-watsonx'.";

    public static final String EMBEDDING_IBM_WATSONX_MODEL_ID_CONFIG = "lancedb.embedding.ibm-watsonx.model.id";
    private static final String EMBEDDING_IBM_WATSONX_MODEL_ID_DOC =
            "watsonx.ai embedding model ID, e.g. 'ibm/slate-125m-english-rtrvr-v2'. Required when "
                    + EMBEDDING_PROVIDER_CONFIG + " is 'ibm-watsonx'. See "
                    + "https://cloud.ibm.com/apidocs/watsonx-ai#text-embeddings for the full model list.";

    public static final String EMBEDDING_IBM_WATSONX_DIMENSION_CONFIG = "lancedb.embedding.ibm-watsonx.dimension";
    private static final String EMBEDDING_IBM_WATSONX_DIMENSION_DOC =
            "Output vector dimension for " + EMBEDDING_IBM_WATSONX_MODEL_ID_CONFIG + " (768 for the "
                    + "'slate' models). watsonx.ai has no small fixed model list the way OpenAI/Bedrock "
                    + "do, so it must be supplied explicitly. Required when " + EMBEDDING_PROVIDER_CONFIG
                    + " is 'ibm-watsonx'.";

    public static final String EMBEDDING_IBM_WATSONX_PROJECT_ID_CONFIG = "lancedb.embedding.ibm-watsonx.project.id";
    private static final String EMBEDDING_IBM_WATSONX_PROJECT_ID_DOC =
            "watsonx.ai project ID. Required when " + EMBEDDING_PROVIDER_CONFIG + " is 'ibm-watsonx'.";

    public static final String EMBEDDING_IBM_WATSONX_URL_CONFIG = "lancedb.embedding.ibm-watsonx.url";
    private static final String EMBEDDING_IBM_WATSONX_URL_DOC =
            "Overrides the default 'https://us-south.ml.cloud.ibm.com' watsonx.ai service URL -- "
                    + "pick the one matching your project's region.";

    public static final String EMBEDDING_IBM_WATSONX_IAM_URL_CONFIG = "lancedb.embedding.ibm-watsonx.iam.url";
    private static final String EMBEDDING_IBM_WATSONX_IAM_URL_DOC =
            "Overrides the default 'https://iam.cloud.ibm.com/identity/token' IAM token endpoint.";

    public static final String SCHEMA_EVOLUTION_CONFIG = "lancedb.schema.evolution";
    private static final String SCHEMA_EVOLUTION_DEFAULT = "none";
    private static final String SCHEMA_EVOLUTION_DOC =
            "How an existing table's columns follow the records' schema, checked on the first record "
                    + "for each table after the task starts and again whenever the record schema "
                    + "changes. 'none' (default) never alters a table: unknown record fields are "
                    + "ignored and missing ones written as null. 'add' adds a nullable column for "
                    + "every new top-level field. 'add-drop' also drops columns whose field is no "
                    + "longer in the record's schema -- only for records with a declared Connect "
                    + "schema (Struct), never for schemaless JSON where a missing key may just be "
                    + "absent. The vector, embedding source/destination, and RTE primary key and "
                    + "sharding columns are never dropped.";

    public static final String RTE_ENABLED_CONFIG = "lancedb.rte.enabled";
    public static final boolean RTE_ENABLED_DEFAULT = false;
    private static final String RTE_ENABLED_DOC =
            "Whether to write through LanceDB's real-time engine (RTE, the MemWAL LSM write path). "
                    + "When false (default), records are appended with add(). When true, records are "
                    + "upserted with merge_insert() keyed on 'lancedb.rte.primary.key'"
                    + ": each destination table gets that unenforced primary key and an RTE write "
                    + "spec installed if it has none yet, and rows are routed per shard. Not "
                    + "compatible with 'lancedb.embedding.provider' (merge_insert does not compute "
                    + "embedding columns).";

    public static final String RTE_PRIMARY_KEY_CONFIG = "lancedb.rte.primary.key";
    private static final String RTE_PRIMARY_KEY_DOC =
            "Record field used as the table's unenforced primary key, which the RTE dedups upserts "
                    + "on (LanceDB supports a single-column key only). Required when "
                    + RTE_ENABLED_CONFIG + " is true. Only "
                    + "used for tables that do not have an RTE write spec yet; a table that already "
                    + "has one keeps its own primary key.";

    public static final String RTE_SHARDING_CONFIG = "lancedb.rte.sharding";
    private static final String RTE_SHARDING_DEFAULT = "unsharded";
    private static final String RTE_SHARDING_DOC =
            "How the RTE write spec installed on a table shards rows: 'unsharded' (default; a single "
                    + "shard), 'bucket' (Murmur3 hash of " + "'lancedb.rte.sharding.column'"
                    + " into 'lancedb.rte.sharding.num.buckets' buckets), or 'identity' (one shard "
                    + "per distinct value of the sharding column, which must be a deterministic "
                    + "function of the primary key). Only used for tables without an RTE write spec "
                    + "yet; the connector always routes rows by the spec actually installed.";

    public static final String RTE_SHARDING_COLUMN_CONFIG = "lancedb.rte.sharding.column";
    private static final String RTE_SHARDING_COLUMN_DOC =
            "Column the 'bucket' and 'identity' sharding strategies route on. Defaults to "
                    + RTE_PRIMARY_KEY_CONFIG + ".";

    public static final String RTE_SHARDING_NUM_BUCKETS_CONFIG = "lancedb.rte.sharding.num.buckets";
    private static final String RTE_SHARDING_NUM_BUCKETS_DOC =
            "Number of buckets, in [1, 1024]. Required when " + RTE_SHARDING_CONFIG + " is 'bucket'.";

    public static final String RTE_MAINTAINED_INDEXES_CONFIG = "lancedb.rte.maintained.indexes";
    private static final String RTE_MAINTAINED_INDEXES_DOC =
            "Comma-separated names of the indexes the RTE keeps up to date in memory as rows are "
                    + "appended. Unset (default) maintains every index the table has when the spec is "
                    + "installed; an empty value maintains none.";

    public static final String RTE_FLUSH_INTERVAL_MS_CONFIG = "lancedb.rte.flush.interval.ms";
    public static final long RTE_FLUSH_INTERVAL_MS_DEFAULT = 0L;
    private static final String RTE_FLUSH_INTERVAL_MS_DOC =
            "How often, in milliseconds, each task flushes the RTE tables it has written to since "
                    + "its last flush. 0 (default) never flushes from the connector and leaves it to "
                    + "LanceDB: the cluster for LanceDB Cloud/Enterprise, the MemWAL writer's own "
                    + "thresholds otherwise. On LanceDB Cloud/Enterprise (db:// URIs) a flush seals "
                    + "the table's memtables into L0 (flush_rte). flush_rte is not supported on other "
                    + "URIs, so there the task drains and closes its shard writer instead "
                    + "(close_rte_writers), which makes the rows readable by other processes. "
                    + "Only used when " + RTE_ENABLED_CONFIG + " is true.";

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(URI_CONFIG, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH, URI_DOC)
            .define(API_KEY_CONFIG, Type.PASSWORD, null, Importance.HIGH, API_KEY_DOC)
            .define(REGION_CONFIG, Type.STRING, null, Importance.MEDIUM, REGION_DOC)
            .define(HOST_OVERRIDE_CONFIG, Type.STRING, null, Importance.MEDIUM, HOST_OVERRIDE_DOC)
            .define(
                    TABLE_NAME_FORMAT_CONFIG,
                    Type.STRING,
                    TABLE_NAME_FORMAT_DEFAULT,
                    Importance.MEDIUM,
                    TABLE_NAME_FORMAT_DOC)
            .define(
                    TABLE_AUTO_CREATE_CONFIG,
                    Type.BOOLEAN,
                    TABLE_AUTO_CREATE_DEFAULT,
                    Importance.MEDIUM,
                    TABLE_AUTO_CREATE_DOC)
            .define(
                    VECTOR_FIELD_CONFIG,
                    Type.STRING,
                    VECTOR_FIELD_DEFAULT,
                    Importance.HIGH,
                    VECTOR_FIELD_DOC)
            // No ConfigDef.Range validator here: Kafka's ConfigDef validates a key's default
            // value against its validator at definition time, and a null default (this field is
            // optional) fails Range.atLeast(1) even though no value was actually configured yet.
            // Bounds are checked instead in getVectorDimension() below.
            .define(
                    VECTOR_DIMENSION_CONFIG,
                    Type.INT,
                    null,
                    Importance.MEDIUM,
                    VECTOR_DIMENSION_DOC)
            .define(
                    ALLOW_NO_VECTOR_FIELD_CONFIG,
                    Type.BOOLEAN,
                    ALLOW_NO_VECTOR_FIELD_DEFAULT,
                    Importance.MEDIUM,
                    ALLOW_NO_VECTOR_FIELD_DOC)
            .define(
                    BATCH_SIZE_CONFIG,
                    Type.INT,
                    BATCH_SIZE_DEFAULT,
                    ConfigDef.Range.atLeast(1),
                    Importance.MEDIUM,
                    BATCH_SIZE_DOC)
            .define(
                    DELIVERY_GUARANTEE_CONFIG,
                    Type.STRING,
                    DELIVERY_GUARANTEE_DEFAULT,
                    ConfigDef.ValidString.in("at-least-once", "exactly-once"),
                    Importance.MEDIUM,
                    DELIVERY_GUARANTEE_DOC)
            .define(
                    BATCH_TIMEOUT_MS_CONFIG,
                    Type.LONG,
                    BATCH_TIMEOUT_MS_DEFAULT,
                    ConfigDef.Range.atLeast(0L),
                    Importance.MEDIUM,
                    BATCH_TIMEOUT_MS_DOC)
            .define(
                    CONNECT_TIMEOUT_MS_CONFIG,
                    Type.LONG,
                    CONNECT_TIMEOUT_MS_DEFAULT,
                    ConfigDef.Range.atLeast(1),
                    Importance.LOW,
                    CONNECT_TIMEOUT_MS_DOC)
            .define(
                    REQUEST_TIMEOUT_MS_CONFIG,
                    Type.LONG,
                    REQUEST_TIMEOUT_MS_DEFAULT,
                    ConfigDef.Range.atLeast(1),
                    Importance.LOW,
                    REQUEST_TIMEOUT_MS_DOC)
            .define(
                    EMBEDDING_PROVIDER_CONFIG,
                    Type.STRING,
                    EMBEDDING_PROVIDER_DEFAULT,
                    ConfigDef.ValidString.in(
                            "none", "openai", "bedrock", "sentence-transformers", "cohere", "gemini", "ibm-watsonx"),
                    Importance.HIGH,
                    EMBEDDING_PROVIDER_DOC)
            .define(
                    EMBEDDING_NAME_CONFIG,
                    Type.STRING,
                    EMBEDDING_NAME_DEFAULT,
                    Importance.LOW,
                    EMBEDDING_NAME_DOC)
            .define(
                    EMBEDDING_SOURCE_FIELD_CONFIG,
                    Type.STRING,
                    EMBEDDING_SOURCE_FIELD_DEFAULT,
                    Importance.HIGH,
                    EMBEDDING_SOURCE_FIELD_DOC)
            .define(
                    EMBEDDING_DEST_FIELD_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_DEST_FIELD_DOC)
            .define(
                    EMBEDDING_OPENAI_API_KEY_CONFIG,
                    Type.PASSWORD,
                    null,
                    Importance.HIGH,
                    EMBEDDING_OPENAI_API_KEY_DOC)
            .define(
                    EMBEDDING_OPENAI_MODEL_CONFIG,
                    Type.STRING,
                    EMBEDDING_OPENAI_MODEL_DEFAULT,
                    ConfigDef.ValidString.in(EMBEDDING_OPENAI_MODEL_VALID_VALUES.toArray(new String[0])),
                    Importance.MEDIUM,
                    EMBEDDING_OPENAI_MODEL_DOC)
            .define(
                    EMBEDDING_OPENAI_API_BASE_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_OPENAI_API_BASE_DOC)
            .define(
                    EMBEDDING_OPENAI_ORG_ID_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_OPENAI_ORG_ID_DOC)
            .define(
                    EMBEDDING_BEDROCK_MODEL_CONFIG,
                    Type.STRING,
                    EMBEDDING_BEDROCK_MODEL_DEFAULT,
                    ConfigDef.ValidString.in(EMBEDDING_BEDROCK_MODEL_VALID_VALUES.toArray(new String[0])),
                    Importance.MEDIUM,
                    EMBEDDING_BEDROCK_MODEL_DOC)
            .define(
                    EMBEDDING_BEDROCK_REGION_CONFIG,
                    Type.STRING,
                    null,
                    Importance.MEDIUM,
                    EMBEDDING_BEDROCK_REGION_DOC)
            .define(
                    EMBEDDING_BEDROCK_ENDPOINT_URL_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_BEDROCK_ENDPOINT_URL_DOC)
            .define(
                    EMBEDDING_BEDROCK_ACCESS_KEY_ID_CONFIG,
                    Type.STRING,
                    null,
                    Importance.MEDIUM,
                    EMBEDDING_BEDROCK_ACCESS_KEY_ID_DOC)
            .define(
                    EMBEDDING_BEDROCK_SECRET_ACCESS_KEY_CONFIG,
                    Type.PASSWORD,
                    null,
                    Importance.MEDIUM,
                    EMBEDDING_BEDROCK_SECRET_ACCESS_KEY_DOC)
            .define(
                    EMBEDDING_BEDROCK_SESSION_TOKEN_CONFIG,
                    Type.PASSWORD,
                    null,
                    Importance.LOW,
                    EMBEDDING_BEDROCK_SESSION_TOKEN_DOC)
            .define(
                    EMBEDDING_SENTENCE_TRANSFORMERS_MODEL_CONFIG,
                    Type.STRING,
                    null,
                    Importance.MEDIUM,
                    EMBEDDING_SENTENCE_TRANSFORMERS_MODEL_DOC)
            .define(
                    EMBEDDING_SENTENCE_TRANSFORMERS_NORMALIZE_CONFIG,
                    Type.BOOLEAN,
                    EMBEDDING_SENTENCE_TRANSFORMERS_NORMALIZE_DEFAULT,
                    Importance.LOW,
                    EMBEDDING_SENTENCE_TRANSFORMERS_NORMALIZE_DOC)
            .define(
                    EMBEDDING_SENTENCE_TRANSFORMERS_DIMENSION_CONFIG,
                    Type.INT,
                    null,
                    Importance.LOW,
                    EMBEDDING_SENTENCE_TRANSFORMERS_DIMENSION_DOC)
            .define(
                    EMBEDDING_SENTENCE_TRANSFORMERS_REVISION_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_SENTENCE_TRANSFORMERS_REVISION_DOC)
            .define(
                    EMBEDDING_SENTENCE_TRANSFORMERS_CONFIG_PATH_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_SENTENCE_TRANSFORMERS_CONFIG_PATH_DOC)
            .define(
                    EMBEDDING_SENTENCE_TRANSFORMERS_TOKENIZER_PATH_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_SENTENCE_TRANSFORMERS_TOKENIZER_PATH_DOC)
            .define(
                    EMBEDDING_SENTENCE_TRANSFORMERS_MODEL_PATH_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_SENTENCE_TRANSFORMERS_MODEL_PATH_DOC)
            .define(
                    EMBEDDING_COHERE_API_KEY_CONFIG,
                    Type.PASSWORD,
                    null,
                    Importance.HIGH,
                    EMBEDDING_COHERE_API_KEY_DOC)
            .define(
                    EMBEDDING_COHERE_MODEL_CONFIG,
                    Type.STRING,
                    null,
                    Importance.HIGH,
                    EMBEDDING_COHERE_MODEL_DOC)
            .define(
                    EMBEDDING_COHERE_DIMENSION_CONFIG,
                    Type.INT,
                    null,
                    Importance.HIGH,
                    EMBEDDING_COHERE_DIMENSION_DOC)
            .define(
                    EMBEDDING_COHERE_INPUT_TYPE_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_COHERE_INPUT_TYPE_DOC)
            .define(
                    EMBEDDING_COHERE_API_BASE_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_COHERE_API_BASE_DOC)
            .define(
                    EMBEDDING_GEMINI_API_KEY_CONFIG,
                    Type.PASSWORD,
                    null,
                    Importance.HIGH,
                    EMBEDDING_GEMINI_API_KEY_DOC)
            .define(
                    EMBEDDING_GEMINI_MODEL_CONFIG,
                    Type.STRING,
                    null,
                    Importance.HIGH,
                    EMBEDDING_GEMINI_MODEL_DOC)
            .define(
                    EMBEDDING_GEMINI_DIMENSION_CONFIG,
                    Type.INT,
                    null,
                    Importance.HIGH,
                    EMBEDDING_GEMINI_DIMENSION_DOC)
            .define(
                    EMBEDDING_GEMINI_TASK_TYPE_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_GEMINI_TASK_TYPE_DOC)
            .define(
                    EMBEDDING_GEMINI_API_BASE_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_GEMINI_API_BASE_DOC)
            .define(
                    EMBEDDING_IBM_WATSONX_API_KEY_CONFIG,
                    Type.PASSWORD,
                    null,
                    Importance.HIGH,
                    EMBEDDING_IBM_WATSONX_API_KEY_DOC)
            .define(
                    EMBEDDING_IBM_WATSONX_MODEL_ID_CONFIG,
                    Type.STRING,
                    null,
                    Importance.HIGH,
                    EMBEDDING_IBM_WATSONX_MODEL_ID_DOC)
            .define(
                    EMBEDDING_IBM_WATSONX_DIMENSION_CONFIG,
                    Type.INT,
                    null,
                    Importance.HIGH,
                    EMBEDDING_IBM_WATSONX_DIMENSION_DOC)
            .define(
                    EMBEDDING_IBM_WATSONX_PROJECT_ID_CONFIG,
                    Type.STRING,
                    null,
                    Importance.HIGH,
                    EMBEDDING_IBM_WATSONX_PROJECT_ID_DOC)
            .define(
                    EMBEDDING_IBM_WATSONX_URL_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_IBM_WATSONX_URL_DOC)
            .define(
                    EMBEDDING_IBM_WATSONX_IAM_URL_CONFIG,
                    Type.STRING,
                    null,
                    Importance.LOW,
                    EMBEDDING_IBM_WATSONX_IAM_URL_DOC)
            .define(
                    SCHEMA_EVOLUTION_CONFIG,
                    Type.STRING,
                    SCHEMA_EVOLUTION_DEFAULT,
                    ConfigDef.ValidString.in("none", "add", "add-drop"),
                    Importance.MEDIUM,
                    SCHEMA_EVOLUTION_DOC)
            .define(RTE_ENABLED_CONFIG, Type.BOOLEAN, RTE_ENABLED_DEFAULT, Importance.HIGH, RTE_ENABLED_DOC)
            .define(RTE_PRIMARY_KEY_CONFIG, Type.STRING, null, Importance.HIGH, RTE_PRIMARY_KEY_DOC)
            .define(
                    RTE_SHARDING_CONFIG,
                    Type.STRING,
                    RTE_SHARDING_DEFAULT,
                    ConfigDef.ValidString.in("unsharded", "bucket", "identity"),
                    Importance.MEDIUM,
                    RTE_SHARDING_DOC)
            .define(RTE_SHARDING_COLUMN_CONFIG, Type.STRING, null, Importance.MEDIUM, RTE_SHARDING_COLUMN_DOC)
            // Optional, so bounds are checked in validateRteConfig() rather than with a Range
            // validator (see the VECTOR_DIMENSION_CONFIG comment above).
            .define(
                    RTE_SHARDING_NUM_BUCKETS_CONFIG,
                    Type.INT,
                    null,
                    Importance.MEDIUM,
                    RTE_SHARDING_NUM_BUCKETS_DOC)
            .define(
                    RTE_MAINTAINED_INDEXES_CONFIG,
                    Type.LIST,
                    null,
                    Importance.LOW,
                    RTE_MAINTAINED_INDEXES_DOC)
            .define(
                    RTE_FLUSH_INTERVAL_MS_CONFIG,
                    Type.LONG,
                    RTE_FLUSH_INTERVAL_MS_DEFAULT,
                    ConfigDef.Range.atLeast(0L),
                    Importance.MEDIUM,
                    RTE_FLUSH_INTERVAL_MS_DOC);

    public LanceDbSinkConnectorConfig(Map<String, String> props) {
        super(CONFIG_DEF, props);
        // Eagerly validate: bounds on this field can't be expressed as a ConfigDef.Range
        // validator because the field is optional (see the CONFIG_DEF comment above).
        getVectorDimension();
        validateEmbeddingConfig();
        validateRteConfig();
    }

    private void validateRteConfig() {
        if (!isRteEnabled()) {
            return;
        }
        String primaryKey = getRtePrimaryKey();
        if (primaryKey == null) {
            throw new ConfigException(
                    RTE_PRIMARY_KEY_CONFIG, null, "Required when " + RTE_ENABLED_CONFIG + " is true");
        }
        if (primaryKey.contains(",")) {
            throw new ConfigException(
                    RTE_PRIMARY_KEY_CONFIG,
                    primaryKey,
                    "LanceDB only supports a single-column unenforced primary key");
        }
        if (getEmbeddingProvider() != EmbeddingProvider.NONE) {
            throw new ConfigException(
                    EMBEDDING_PROVIDER_CONFIG,
                    getString(EMBEDDING_PROVIDER_CONFIG),
                    "Not supported when " + RTE_ENABLED_CONFIG + " is true: the RTE write path "
                            + "(merge_insert) does not compute embedding columns, so records must "
                            + "carry their vector");
        }
        if (getRteSharding() == RteSharding.BUCKET) {
            Integer numBuckets = getRteShardingNumBuckets();
            if (numBuckets == null) {
                throw new ConfigException(
                        RTE_SHARDING_NUM_BUCKETS_CONFIG,
                        null,
                        "Required when " + RTE_SHARDING_CONFIG + " is 'bucket'");
            }
            if (numBuckets < 1 || numBuckets > 1024) {
                throw new ConfigException(
                        RTE_SHARDING_NUM_BUCKETS_CONFIG, numBuckets, "Value must be in [1, 1024]");
            }
        }
    }

    private void validateEmbeddingConfig() {
        EmbeddingProvider provider = getEmbeddingProvider();
        if (provider == EmbeddingProvider.OPENAI && getEmbeddingOpenAiApiKey() == null) {
            throw new ConfigException(
                    EMBEDDING_OPENAI_API_KEY_CONFIG,
                    null,
                    "Required when " + EMBEDDING_PROVIDER_CONFIG + " is 'openai'");
        }
        if (provider == EmbeddingProvider.BEDROCK
                && getEmbeddingBedrockSessionToken() != null
                && (getEmbeddingBedrockAccessKeyId() == null || getEmbeddingBedrockSecretAccessKey() == null)) {
            throw new ConfigException(
                    EMBEDDING_BEDROCK_SESSION_TOKEN_CONFIG,
                    null,
                    "Requires " + EMBEDDING_BEDROCK_ACCESS_KEY_ID_CONFIG + " and "
                            + EMBEDDING_BEDROCK_SECRET_ACCESS_KEY_CONFIG + " to also be set");
        }
        if (provider == EmbeddingProvider.COHERE) {
            requireForProvider(EMBEDDING_COHERE_API_KEY_CONFIG, getEmbeddingCohereApiKey(), "cohere");
            requireForProvider(EMBEDDING_COHERE_MODEL_CONFIG, getEmbeddingCohereModel(), "cohere");
            requireForProvider(EMBEDDING_COHERE_DIMENSION_CONFIG, getEmbeddingCohereDimension(), "cohere");
        }
        if (provider == EmbeddingProvider.GEMINI) {
            requireForProvider(EMBEDDING_GEMINI_API_KEY_CONFIG, getEmbeddingGeminiApiKey(), "gemini");
            requireForProvider(EMBEDDING_GEMINI_MODEL_CONFIG, getEmbeddingGeminiModel(), "gemini");
            requireForProvider(EMBEDDING_GEMINI_DIMENSION_CONFIG, getEmbeddingGeminiDimension(), "gemini");
        }
        if (provider == EmbeddingProvider.IBM_WATSONX) {
            requireForProvider(EMBEDDING_IBM_WATSONX_API_KEY_CONFIG, getEmbeddingIbmWatsonxApiKey(), "ibm-watsonx");
            requireForProvider(EMBEDDING_IBM_WATSONX_MODEL_ID_CONFIG, getEmbeddingIbmWatsonxModelId(), "ibm-watsonx");
            requireForProvider(
                    EMBEDDING_IBM_WATSONX_DIMENSION_CONFIG, getEmbeddingIbmWatsonxDimension(), "ibm-watsonx");
            requireForProvider(
                    EMBEDDING_IBM_WATSONX_PROJECT_ID_CONFIG, getEmbeddingIbmWatsonxProjectId(), "ibm-watsonx");
        }
    }

    private static void requireForProvider(String configKey, Object value, String providerName) {
        if (value == null) {
            throw new ConfigException(
                    configKey, null, "Required when " + EMBEDDING_PROVIDER_CONFIG + " is '" + providerName + "'");
        }
    }

    public String getUri() {
        return getString(URI_CONFIG);
    }

    public String getApiKey() {
        var password = getPassword(API_KEY_CONFIG);
        return password == null ? null : password.value();
    }

    public String getRegion() {
        return getString(REGION_CONFIG);
    }

    /**
     * Returns null for a blank value as well as an unset one, so a config that resolves the
     * endpoint from an empty environment variable (e.g. {@code ${env:LANCEDB_HOST_OVERRIDE}})
     * falls back to the default LanceDB Cloud endpoint instead of an empty host.
     */
    public String getHostOverride() {
        String value = getString(HOST_OVERRIDE_CONFIG);
        return value == null || value.isBlank() ? null : value.trim();
    }

    public String getTableNameFormat() {
        return getString(TABLE_NAME_FORMAT_CONFIG);
    }

    public boolean isTableAutoCreateEnabled() {
        return getBoolean(TABLE_AUTO_CREATE_CONFIG);
    }

    public String getVectorField() {
        return getString(VECTOR_FIELD_CONFIG);
    }

    public Integer getVectorDimension() {
        Integer value = getInt(VECTOR_DIMENSION_CONFIG);
        if (value != null && value < 1) {
            throw new ConfigException(VECTOR_DIMENSION_CONFIG, value, "Value must be at least 1");
        }
        return value;
    }

    /** Whether records may lack the vector field; see {@link #ALLOW_NO_VECTOR_FIELD_CONFIG}. */
    public boolean isNoVectorFieldAllowed() {
        return getBoolean(ALLOW_NO_VECTOR_FIELD_CONFIG);
    }

    public int getBatchSize() {
        return getInt(BATCH_SIZE_CONFIG);
    }

    public DeliveryGuarantee getDeliveryGuarantee() {
        return DeliveryGuarantee.valueOf(
                getString(DELIVERY_GUARANTEE_CONFIG).toUpperCase(Locale.ROOT).replace('-', '_'));
    }

    /** See {@link #BATCH_TIMEOUT_MS_CONFIG}; 0 disables buffering across put() calls. */
    public long getBatchTimeoutMs() {
        return getLong(BATCH_TIMEOUT_MS_CONFIG);
    }

    public long getConnectTimeoutMs() {
        return getLong(CONNECT_TIMEOUT_MS_CONFIG);
    }

    public long getRequestTimeoutMs() {
        return getLong(REQUEST_TIMEOUT_MS_CONFIG);
    }

    public SchemaEvolution getSchemaEvolution() {
        return SchemaEvolution.valueOf(
                getString(SCHEMA_EVOLUTION_CONFIG).toUpperCase(Locale.ROOT).replace('-', '_'));
    }

    public boolean isRteEnabled() {
        return getBoolean(RTE_ENABLED_CONFIG);
    }

    /** The primary key column, or {@code null} when unset or blank. */
    public String getRtePrimaryKey() {
        String column = getString(RTE_PRIMARY_KEY_CONFIG);
        return column == null || column.isBlank() ? null : column.trim();
    }

    public RteSharding getRteSharding() {
        return RteSharding.valueOf(getString(RTE_SHARDING_CONFIG).toUpperCase(Locale.ROOT));
    }

    /** The configured sharding column, defaulting to the primary key column. */
    public String getRteShardingColumn() {
        String column = getString(RTE_SHARDING_COLUMN_CONFIG);
        if (column != null && !column.isBlank()) {
            return column.trim();
        }
        return getRtePrimaryKey();
    }

    public Integer getRteShardingNumBuckets() {
        return getInt(RTE_SHARDING_NUM_BUCKETS_CONFIG);
    }

    /** {@code null} maintains every index the table has when the spec is installed. */
    public List<String> getRteMaintainedIndexes() {
        List<String> indexes = getList(RTE_MAINTAINED_INDEXES_CONFIG);
        if (indexes == null) {
            return null;
        }
        return indexes.stream().map(String::trim).filter(name -> !name.isEmpty()).toList();
    }

    /** Interval between connector-driven RTE flushes; 0 leaves flushing to LanceDB. */
    public long getRteFlushIntervalMs() {
        return getLong(RTE_FLUSH_INTERVAL_MS_CONFIG);
    }

    /** Whether {@link #getUri()} names a LanceDB Cloud/Enterprise database rather than a path. */
    public boolean isRemote() {
        return getUri().startsWith("db://");
    }

    /** Resolves {@link #getTableNameFormat()} against a record's topic. */
    public String tableNameForTopic(String topic) {
        return getTableNameFormat().replace("${topic}", topic);
    }

    public EmbeddingProvider getEmbeddingProvider() {
        return EmbeddingProvider.valueOf(
                getString(EMBEDDING_PROVIDER_CONFIG).toUpperCase(Locale.ROOT).replace('-', '_'));
    }

    public String getEmbeddingName() {
        return getString(EMBEDDING_NAME_CONFIG);
    }

    public String getEmbeddingSourceField() {
        return getString(EMBEDDING_SOURCE_FIELD_CONFIG);
    }

    public String getEmbeddingDestField() {
        return getString(EMBEDDING_DEST_FIELD_CONFIG);
    }

    public String getEmbeddingOpenAiApiKey() {
        var password = getPassword(EMBEDDING_OPENAI_API_KEY_CONFIG);
        return password == null ? null : password.value();
    }

    public OpenAiEmbeddingModel getEmbeddingOpenAiModel() {
        return switch (getString(EMBEDDING_OPENAI_MODEL_CONFIG)) {
            case "text-embedding-ada-002" -> OpenAiEmbeddingModel.TEXT_EMBEDDING_ADA002;
            case "text-embedding-3-small" -> OpenAiEmbeddingModel.TEXT_EMBEDDING3_SMALL;
            case "text-embedding-3-large" -> OpenAiEmbeddingModel.TEXT_EMBEDDING3_LARGE;
            default -> throw new ConfigException(
                    EMBEDDING_OPENAI_MODEL_CONFIG, getString(EMBEDDING_OPENAI_MODEL_CONFIG));
        };
    }

    public String getEmbeddingOpenAiApiBase() {
        return getString(EMBEDDING_OPENAI_API_BASE_CONFIG);
    }

    public String getEmbeddingOpenAiOrgId() {
        return getString(EMBEDDING_OPENAI_ORG_ID_CONFIG);
    }

    public BedrockEmbeddingModel getEmbeddingBedrockModel() {
        return switch (getString(EMBEDDING_BEDROCK_MODEL_CONFIG)) {
            case "titan-embed-text-v1" -> BedrockEmbeddingModel.TITAN_EMBEDDING;
            case "cohere-embed-english-v3" -> BedrockEmbeddingModel.COHERE_LARGE;
            default -> throw new ConfigException(
                    EMBEDDING_BEDROCK_MODEL_CONFIG, getString(EMBEDDING_BEDROCK_MODEL_CONFIG));
        };
    }

    public String getEmbeddingBedrockRegion() {
        return getString(EMBEDDING_BEDROCK_REGION_CONFIG);
    }

    public String getEmbeddingBedrockEndpointUrl() {
        return getString(EMBEDDING_BEDROCK_ENDPOINT_URL_CONFIG);
    }

    public String getEmbeddingBedrockAccessKeyId() {
        return getString(EMBEDDING_BEDROCK_ACCESS_KEY_ID_CONFIG);
    }

    public String getEmbeddingBedrockSecretAccessKey() {
        var password = getPassword(EMBEDDING_BEDROCK_SECRET_ACCESS_KEY_CONFIG);
        return password == null ? null : password.value();
    }

    public String getEmbeddingBedrockSessionToken() {
        var password = getPassword(EMBEDDING_BEDROCK_SESSION_TOKEN_CONFIG);
        return password == null ? null : password.value();
    }

    public String getEmbeddingSentenceTransformersModel() {
        return getString(EMBEDDING_SENTENCE_TRANSFORMERS_MODEL_CONFIG);
    }

    public boolean isEmbeddingSentenceTransformersNormalizeEnabled() {
        return getBoolean(EMBEDDING_SENTENCE_TRANSFORMERS_NORMALIZE_CONFIG);
    }

    public Integer getEmbeddingSentenceTransformersDimension() {
        return getInt(EMBEDDING_SENTENCE_TRANSFORMERS_DIMENSION_CONFIG);
    }

    public String getEmbeddingSentenceTransformersRevision() {
        return getString(EMBEDDING_SENTENCE_TRANSFORMERS_REVISION_CONFIG);
    }

    public String getEmbeddingSentenceTransformersConfigPath() {
        return getString(EMBEDDING_SENTENCE_TRANSFORMERS_CONFIG_PATH_CONFIG);
    }

    public String getEmbeddingSentenceTransformersTokenizerPath() {
        return getString(EMBEDDING_SENTENCE_TRANSFORMERS_TOKENIZER_PATH_CONFIG);
    }

    public String getEmbeddingSentenceTransformersModelPath() {
        return getString(EMBEDDING_SENTENCE_TRANSFORMERS_MODEL_PATH_CONFIG);
    }

    public String getEmbeddingCohereApiKey() {
        var password = getPassword(EMBEDDING_COHERE_API_KEY_CONFIG);
        return password == null ? null : password.value();
    }

    public String getEmbeddingCohereModel() {
        return getString(EMBEDDING_COHERE_MODEL_CONFIG);
    }

    public Integer getEmbeddingCohereDimension() {
        return getInt(EMBEDDING_COHERE_DIMENSION_CONFIG);
    }

    public String getEmbeddingCohereInputType() {
        return getString(EMBEDDING_COHERE_INPUT_TYPE_CONFIG);
    }

    public String getEmbeddingCohereApiBase() {
        return getString(EMBEDDING_COHERE_API_BASE_CONFIG);
    }

    public String getEmbeddingGeminiApiKey() {
        var password = getPassword(EMBEDDING_GEMINI_API_KEY_CONFIG);
        return password == null ? null : password.value();
    }

    public String getEmbeddingGeminiModel() {
        return getString(EMBEDDING_GEMINI_MODEL_CONFIG);
    }

    public Integer getEmbeddingGeminiDimension() {
        return getInt(EMBEDDING_GEMINI_DIMENSION_CONFIG);
    }

    public String getEmbeddingGeminiTaskType() {
        return getString(EMBEDDING_GEMINI_TASK_TYPE_CONFIG);
    }

    public String getEmbeddingGeminiApiBase() {
        return getString(EMBEDDING_GEMINI_API_BASE_CONFIG);
    }

    public String getEmbeddingIbmWatsonxApiKey() {
        var password = getPassword(EMBEDDING_IBM_WATSONX_API_KEY_CONFIG);
        return password == null ? null : password.value();
    }

    public String getEmbeddingIbmWatsonxModelId() {
        return getString(EMBEDDING_IBM_WATSONX_MODEL_ID_CONFIG);
    }

    public Integer getEmbeddingIbmWatsonxDimension() {
        return getInt(EMBEDDING_IBM_WATSONX_DIMENSION_CONFIG);
    }

    public String getEmbeddingIbmWatsonxProjectId() {
        return getString(EMBEDDING_IBM_WATSONX_PROJECT_ID_CONFIG);
    }

    public String getEmbeddingIbmWatsonxUrl() {
        return getString(EMBEDDING_IBM_WATSONX_URL_CONFIG);
    }

    public String getEmbeddingIbmWatsonxIamUrl() {
        return getString(EMBEDDING_IBM_WATSONX_IAM_URL_CONFIG);
    }
}
