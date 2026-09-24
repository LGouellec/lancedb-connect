package com.lancedb.connect;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Kafka Connect sink connector that writes records into <a href="https://lancedb.com">LanceDB</a>
 * tables via the {@code lancedb-uniffi} Java binding ({@code com.lancedb:lancedb-uniffi}).
 *
 * <p>Each record's value is written as one row. A {@link LanceDbSinkConnectorConfig#VECTOR_FIELD_CONFIG}
 * field on the record is expected to hold the embedding vector. See {@code README.md} for the full
 * configuration reference and current limitations.
 */
public class LanceDbSinkConnector extends SinkConnector {

    private Map<String, String> configProps;

    @Override
    public void start(Map<String, String> props) {
        // Validates eagerly so a malformed config fails at connector-start time, before any task
        // is ever scheduled.
        new LanceDbSinkConnectorConfig(props);
        this.configProps = props;
    }

    @Override
    public Class<? extends Task> taskClass() {
        return LanceDbSinkTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<Map<String, String>> configs = new ArrayList<>(maxTasks);
        for (int i = 0; i < maxTasks; i++) {
            configs.add(configProps);
        }
        return configs;
    }

    @Override
    public void stop() {
        // No connector-level resources to release; each task owns its own LanceDB connection.
    }

    @Override
    public ConfigDef config() {
        return LanceDbSinkConnectorConfig.CONFIG_DEF;
    }

    @Override
    public String version() {
        return VersionUtil.getVersion();
    }
}
