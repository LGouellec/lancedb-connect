package com.lancedb.connect;

import com.lancedb.uniffi.BedrockEmbeddingModel;
import com.lancedb.uniffi.OpenAiEmbeddingModel;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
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
        assertEquals("${topic}", config.getTableNameFormat());
        assertTrue(config.isTableAutoCreateEnabled());
        assertEquals("vector", config.getVectorField());
        assertNull(config.getVectorDimension());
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
}
