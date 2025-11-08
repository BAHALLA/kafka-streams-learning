package com.bahalla.stateless;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class App {

    // IMPROVEMENT: Use a proper logger instead of System.out
    private static final Logger log = LoggerFactory.getLogger(App.class);

    // IMPROVEMENT: Centralize configuration keys
    private static final String INPUT_TOPIC = "input-topic";
    private static final String OUTPUT_TOPIC = "output-topic";
    private static final String APP_ID = "stateless-uppercase-app-v2";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static void main(String[] args) {
        // IMPROVEMENT: Configuration is now in its own method
        Properties props = buildProperties();

        // IMPROVEMENT: Topology building is now in its own method
        Topology topology = buildTopology();
        log.info("Topology Description:\n{}", topology.describe());

        final KafkaStreams streams = new KafkaStreams(topology, props);
        final CountDownLatch latch = new CountDownLatch(1);


        // IMPROVEMENT: Attach a shutdown hook for graceful exit
        Runtime.getRuntime().addShutdownHook(new Thread("streams-shutdown-hook") {
            @Override
            public void run() {
                log.info("Closing Kafka Streams application...");
                streams.close();
                latch.countDown();
            }
        });

        try {
            log.info("Starting Kafka Streams application...");
            streams.start();
            latch.await();
        } catch (Throwable e) {
            log.error("Application failed to start.", e);
            System.exit(1);
        }
        System.exit(0);
    }

    // IMPROVEMENT: Separated method for building properties for clarity.
    public static Properties buildProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APP_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        // This ensures data is consumed from the beginning of the topic on first run.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Recommended for production: ensure at least one replica has the data.
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        return props;
    }

    // IMPROVEMENT: Separated method for building the topology.
    public static Topology buildTopology() {
        final StreamsBuilder builder = new StreamsBuilder();
        final KStream<String, String> input = builder.stream(INPUT_TOPIC);

        input
                // IMPROVEMENT: Add a filter to process only non-empty values.
                .filter((key, value) -> value != null && !value.isEmpty())
                // IMPROVEMENT: Use `peek` to log the message before transformation (great for debugging).
                .peek((key, value) -> log.info("Processing message - Key: {}, Value: {}", key, value))
                .mapValues(value -> value.toUpperCase())
                // IMPROVEMENT: Use `peek` again to see the result after transformation.
                .peek((key, value) -> log.info("Transformed message - Key: {}, Value: {}", key, value))
                .to(OUTPUT_TOPIC);

        return builder.build();
    }
}