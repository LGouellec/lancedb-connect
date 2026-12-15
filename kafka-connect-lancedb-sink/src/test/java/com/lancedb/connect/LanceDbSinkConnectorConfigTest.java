package com.lancedb.connect;

import com.lancedb.uniffi.BedrockEmbeddingModel;
import com.lancedb.uniffi.OpenAiEmbeddingModel;
import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LanceDbSinkConnectorConfigTest {

    private static Map<String, String> minimalProps() {
        Map<String, String> props = new HashMap<>();
        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, "/tmp/lancedb-test");
        return props;
    }

    @Test
    void appliesDefaults() {
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(minimalProps());

        assertEquals("/tmp/lancedb-test", config.getUri());
        assertNull(config.getApiKey());
        assertNull(config.getRegion());
        assertNull(config.getHostOverride());
        assertEquals("${topic}", config.getTableNameFormat());
        assertTrue(config.isTableAutoCreateEnabled());
        assertEquals("vector", config.getVectorField());
        assertNull(config.getVectorDimension());
        assertFalse(config.isNoVectorFieldAllowed());
        assertEquals(1000, config.getBatchSize());
    }

    @Test
    void requiresUri() {
        assertThrows(Exception.class, () -> new LanceDbSinkConnectorConfig(new HashMap<>()));
    }

    @Test
    void resolvesTableNameFormatAgainstTopic() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.TABLE_NAME_FORMAT_CONFIG, "kafka_${topic}");
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(props);

        assertEquals("kafka_orders", config.tableNameForTopic("orders"));
    }

    @Test
    void exposesApiKeyValue() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.API_KEY_CONFIG, "secret-key");
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(props);

        assertEquals("secret-key", config.getApiKey());
    }

    @Test
    void deliveryGuaranteeDefaultsToAtLeastOnce() {
        Map<String, String> props = minimalProps();
        assertEquals(
                LanceDbSinkConnectorConfig.DeliveryGuarantee.AT_LEAST_ONCE,
                new LanceDbSinkConnectorConfig(props).getDeliveryGuarantee());

        props.put(LanceDbSinkConnectorConfig.DELIVERY_GUARANTEE_CONFIG, "exactly-once");
        assertEquals(
                LanceDbSinkConnectorConfig.DeliveryGuarantee.EXACTLY_ONCE,
                new LanceDbSinkConnectorConfig(props).getDeliveryGuarantee());

        props.put(LanceDbSinkConnectorConfig.DELIVERY_GUARANTEE_CONFIG, "at-most-once");
        assertThrows(ConfigException.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void batchTimeoutDefaultsToZeroAndRejectsNegatives() {
        Map<String, String> props = minimalProps();
        assertEquals(0L, new LanceDbSinkConnectorConfig(props).getBatchTimeoutMs());

        props.put(LanceDbSinkConnectorConfig.BATCH_TIMEOUT_MS_CONFIG, "2000");
        assertEquals(2000L, new LanceDbSinkConnectorConfig(props).getBatchTimeoutMs());

        props.put(LanceDbSinkConnectorConfig.BATCH_TIMEOUT_MS_CONFIG, "-1");
        assertThrows(ConfigException.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void rteFlushIntervalDefaultsToZeroAndRejectsNegatives() {
        Map<String, String> props = minimalProps();
        assertEquals(0L, new LanceDbSinkConnectorConfig(props).getRteFlushIntervalMs());

        props.put(LanceDbSinkConnectorConfig.RTE_FLUSH_INTERVAL_MS_CONFIG, "5000");
        assertEquals(5000L, new LanceDbSinkConnectorConfig(props).getRteFlushIntervalMs());

        props.put(LanceDbSinkConnectorConfig.RTE_FLUSH_INTERVAL_MS_CONFIG, "-1");
        assertThrows(ConfigException.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void treatsOnlyDbUrisAsRemote() {
        Map<String, String> props = minimalProps();
        assertFalse(new LanceDbSinkConnectorConfig(props).isRemote());

        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, "s3://bucket/path");
        assertFalse(new LanceDbSinkConnectorConfig(props).isRemote());

        props.put(LanceDbSinkConnectorConfig.URI_CONFIG, "db://my-database");
        assertTrue(new LanceDbSinkConnectorConfig(props).isRemote());
    }

    @Test
    void exposesHostOverrideAndTreatsBlankAsUnset() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.HOST_OVERRIDE_CONFIG, " https://lancedb.example.com ");
        assertEquals("https://lancedb.example.com", new LanceDbSinkConnectorConfig(props).getHostOverride());

        // What ${env:LANCEDB_HOST_OVERRIDE} resolves to when the variable is empty.
        props.put(LanceDbSinkConnectorConfig.HOST_OVERRIDE_CONFIG, "");
        assertNull(new LanceDbSinkConnectorConfig(props).getHostOverride());
    }

    @Test
    void rejectsNonPositiveVectorDimension() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.VECTOR_DIMENSION_CONFIG, "0");

        assertThrows(Exception.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void embeddingProviderDefaultsToNoneWithNoOtherEmbeddingConfigRequired() {
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(minimalProps());

        assertEquals(LanceDbSinkConnectorConfig.EmbeddingProvider.NONE, config.getEmbeddingProvider());
        assertEquals("text", config.getEmbeddingSourceField());
        assertNull(config.getEmbeddingDestField());
    }

    @Test
    void requiresOpenAiApiKeyWhenProviderIsOpenai() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "openai");

        assertThrows(Exception.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void parsesOpenAiEmbeddingConfig() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "openai");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_OPENAI_API_KEY_CONFIG, "sk-test");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_OPENAI_MODEL_CONFIG, "text-embedding-3-large");
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(props);

        assertEquals(LanceDbSinkConnectorConfig.EmbeddingProvider.OPENAI, config.getEmbeddingProvider());
        assertEquals("sk-test", config.getEmbeddingOpenAiApiKey());
        assertEquals(OpenAiEmbeddingModel.TEXT_EMBEDDING3_LARGE, config.getEmbeddingOpenAiModel());
    }

    @Test
    void parsesBedrockEmbeddingConfig() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "bedrock");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_BEDROCK_MODEL_CONFIG, "cohere-embed-english-v3");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_BEDROCK_REGION_CONFIG, "us-east-1");
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(props);

        assertEquals(LanceDbSinkConnectorConfig.EmbeddingProvider.BEDROCK, config.getEmbeddingProvider());
        assertEquals(BedrockEmbeddingModel.COHERE_LARGE, config.getEmbeddingBedrockModel());
        assertEquals("us-east-1", config.getEmbeddingBedrockRegion());
    }

    @Test
    void bedrockWithNoExplicitCredentialsDoesNotRequireAnyAtConfigTime() {
        // Falls back to the standard AWS provider chain at registration time; config validation
        // itself has nothing to require.
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "bedrock");

        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(props);
        assertNull(config.getEmbeddingBedrockAccessKeyId());
        assertNull(config.getEmbeddingBedrockSecretAccessKey());
    }

    @Test
    void rejectsBedrockSessionTokenWithoutStaticCredentials() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "bedrock");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_BEDROCK_SESSION_TOKEN_CONFIG, "session-token-only");

        assertThrows(Exception.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void parsesSentenceTransformersEmbeddingConfig() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "sentence-transformers");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_SENTENCE_TRANSFORMERS_NORMALIZE_CONFIG, "false");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_SENTENCE_TRANSFORMERS_DIMENSION_CONFIG, "384");
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(props);

        assertEquals(
                LanceDbSinkConnectorConfig.EmbeddingProvider.SENTENCE_TRANSFORMERS, config.getEmbeddingProvider());
        assertNull(config.getEmbeddingSentenceTransformersModel());
        assertFalse(config.isEmbeddingSentenceTransformersNormalizeEnabled());
        assertEquals(384, config.getEmbeddingSentenceTransformersDimension());
    }

    @Test
    void requiresCohereApiKeyModelAndDimension() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "cohere");

        assertThrows(Exception.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void parsesCohereEmbeddingConfig() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "cohere");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_COHERE_API_KEY_CONFIG, "co-test");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_COHERE_MODEL_CONFIG, "embed-english-v3.0");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_COHERE_DIMENSION_CONFIG, "1024");
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(props);

        assertEquals(LanceDbSinkConnectorConfig.EmbeddingProvider.COHERE, config.getEmbeddingProvider());
        assertEquals("co-test", config.getEmbeddingCohereApiKey());
        assertEquals("embed-english-v3.0", config.getEmbeddingCohereModel());
        assertEquals(1024, config.getEmbeddingCohereDimension());
    }

    @Test
    void requiresGeminiApiKeyModelAndDimension() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "gemini");

        assertThrows(Exception.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void parsesGeminiEmbeddingConfig() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "gemini");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_GEMINI_API_KEY_CONFIG, "gm-test");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_GEMINI_MODEL_CONFIG, "text-embedding-004");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_GEMINI_DIMENSION_CONFIG, "768");
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(props);

        assertEquals(LanceDbSinkConnectorConfig.EmbeddingProvider.GEMINI, config.getEmbeddingProvider());
        assertEquals("gm-test", config.getEmbeddingGeminiApiKey());
        assertEquals("text-embedding-004", config.getEmbeddingGeminiModel());
        assertEquals(768, config.getEmbeddingGeminiDimension());
    }

    @Test
    void requiresIbmWatsonxApiKeyModelDimensionAndProjectId() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "ibm-watsonx");

        assertThrows(Exception.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void parsesIbmWatsonxEmbeddingConfig() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "ibm-watsonx");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_IBM_WATSONX_API_KEY_CONFIG, "ibm-test");
        props.put(
                LanceDbSinkConnectorConfig.EMBEDDING_IBM_WATSONX_MODEL_ID_CONFIG,
                "ibm/slate-125m-english-rtrvr-v2");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_IBM_WATSONX_DIMENSION_CONFIG, "768");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_IBM_WATSONX_PROJECT_ID_CONFIG, "proj-test");
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(props);

        assertEquals(LanceDbSinkConnectorConfig.EmbeddingProvider.IBM_WATSONX, config.getEmbeddingProvider());
        assertEquals("ibm-test", config.getEmbeddingIbmWatsonxApiKey());
        assertEquals("ibm/slate-125m-english-rtrvr-v2", config.getEmbeddingIbmWatsonxModelId());
        assertEquals(768, config.getEmbeddingIbmWatsonxDimension());
        assertEquals("proj-test", config.getEmbeddingIbmWatsonxProjectId());
    }

    @Test
    void rteIsDisabledByDefault() {
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(minimalProps());

        assertFalse(config.isRteEnabled());
        assertNull(config.getRtePrimaryKey());
        assertEquals(LanceDbSinkConnectorConfig.RteSharding.UNSHARDED, config.getRteSharding());
        assertNull(config.getRteMaintainedIndexes());
    }

    @Test
    void rteRequiresPrimaryKey() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.RTE_ENABLED_CONFIG, "true");

        assertThrows(ConfigException.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void rteParsesPrimaryKeyShardingAndIndexes() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.RTE_ENABLED_CONFIG, "true");
        props.put(LanceDbSinkConnectorConfig.RTE_PRIMARY_KEY_CONFIG, " id ");
        props.put(LanceDbSinkConnectorConfig.RTE_SHARDING_CONFIG, "bucket");
        props.put(LanceDbSinkConnectorConfig.RTE_SHARDING_NUM_BUCKETS_CONFIG, "16");
        props.put(LanceDbSinkConnectorConfig.RTE_MAINTAINED_INDEXES_CONFIG, "");
        LanceDbSinkConnectorConfig config = new LanceDbSinkConnectorConfig(props);

        assertTrue(config.isRteEnabled());
        assertEquals("id", config.getRtePrimaryKey());
        assertEquals(LanceDbSinkConnectorConfig.RteSharding.BUCKET, config.getRteSharding());
        // Defaults to the primary key column.
        assertEquals("id", config.getRteShardingColumn());
        assertEquals(16, config.getRteShardingNumBuckets());
        assertEquals(List.of(), config.getRteMaintainedIndexes());
    }

    @Test
    void rteRejectsCompoundPrimaryKey() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.RTE_ENABLED_CONFIG, "true");
        props.put(LanceDbSinkConnectorConfig.RTE_PRIMARY_KEY_CONFIG, "tenant,id");

        assertThrows(ConfigException.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void rteBucketShardingRequiresValidBucketCount() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.RTE_ENABLED_CONFIG, "true");
        props.put(LanceDbSinkConnectorConfig.RTE_PRIMARY_KEY_CONFIG, "id");
        props.put(LanceDbSinkConnectorConfig.RTE_SHARDING_CONFIG, "bucket");
        assertThrows(ConfigException.class, () -> new LanceDbSinkConnectorConfig(props));

        props.put(LanceDbSinkConnectorConfig.RTE_SHARDING_NUM_BUCKETS_CONFIG, "2048");
        assertThrows(ConfigException.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void rteRejectsEmbeddingProvider() {
        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.RTE_ENABLED_CONFIG, "true");
        props.put(LanceDbSinkConnectorConfig.RTE_PRIMARY_KEY_CONFIG, "id");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_PROVIDER_CONFIG, "openai");
        props.put(LanceDbSinkConnectorConfig.EMBEDDING_OPENAI_API_KEY_CONFIG, "key");

        assertThrows(ConfigException.class, () -> new LanceDbSinkConnectorConfig(props));
    }

    @Test
    void schemaEvolutionDefaultsToNoneAndParsesModes() {
        assertEquals(
                LanceDbSinkConnectorConfig.SchemaEvolution.NONE,
                new LanceDbSinkConnectorConfig(minimalProps()).getSchemaEvolution());

        Map<String, String> props = minimalProps();
        props.put(LanceDbSinkConnectorConfig.SCHEMA_EVOLUTION_CONFIG, "add-drop");
        assertEquals(
                LanceDbSinkConnectorConfig.SchemaEvolution.ADD_DROP,
                new LanceDbSinkConnectorConfig(props).getSchemaEvolution());

        props.put(LanceDbSinkConnectorConfig.SCHEMA_EVOLUTION_CONFIG, "rename");
        assertThrows(ConfigException.class, () -> new LanceDbSinkConnectorConfig(props));
    }
}
