package com.bahalla.stateful.config;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Configuration builder for Kafka Streams applications
 */
public class StreamsConfigBuilder {

    private static final Logger logger = LoggerFactory.getLogger(StreamsConfigBuilder.class);

    private String applicationId;
    private String bootstrapServers;
    private String stateDir;
    private String autoOffsetReset;
    private int commitIntervalMs;

    public StreamsConfigBuilder() {
        // Default values
        this.bootstrapServers = "localhost:9092";
        this.stateDir = "/tmp/kafka-streams-state";
        this.autoOffsetReset = "earliest";
        this.commitIntervalMs = 1000;
    }

    /**
     * Create default configuration for sales aggregation app
     */
    public static Properties defaultSalesAggregationConfig() {
        return new StreamsConfigBuilder()
                .applicationId("sales-aggregation-app")
                .build();
    }

    public StreamsConfigBuilder applicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    public StreamsConfigBuilder bootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
        return this;
    }

    public StreamsConfigBuilder stateDir(String stateDir) {
        this.stateDir = stateDir;
        return this;
    }

    public StreamsConfigBuilder autoOffsetReset(String autoOffsetReset) {
        this.autoOffsetReset = autoOffsetReset;
        return this;
    }

    public StreamsConfigBuilder commitIntervalMs(int commitIntervalMs) {
        this.commitIntervalMs = commitIntervalMs;
        return this;
    }

    public Properties build() {
        if (applicationId == null || applicationId.isEmpty()) {
            throw new IllegalStateException("Application ID is required");
        }

        Properties props = new Properties();

        // Required configs
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Default serialization
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        // State store configuration
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);

        // Consumer configuration
        props.put(StreamsConfig.CONSUMER_PREFIX + "auto.offset.reset", autoOffsetReset);

        // Commit interval
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, commitIntervalMs);

        // Processing guarantee (at least once by default)
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);

        logger.info("Streams configuration created: applicationId={}, bootstrapServers={}",
                applicationId, bootstrapServers);

        return props;
    }
}