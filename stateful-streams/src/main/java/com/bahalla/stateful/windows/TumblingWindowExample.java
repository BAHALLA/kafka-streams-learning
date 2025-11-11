package com.bahalla.stateful.windows;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;

/**
 * Tumbling Window Example
 * <p>
 * Fixed-size, non-overlapping time intervals
 * Use case: Count events every 5 minutes (non-overlapping)
 * <p>
 * Example timeline:
 * Window 1: [00:00 - 00:05)
 * Window 2: [00:05 - 00:10)
 * Window 3: [00:10 - 00:15)
 * <p>
 * Grace Period: Allows late data for 2 minutes after window closes
 * Suppress: Only emit final result when window closes + grace period ends
 */
public class TumblingWindowExample {

    private static final Logger logger = LoggerFactory.getLogger(TumblingWindowExample.class);

    public static void main(String[] args) {
        Properties props = getStreamsConfig();
        StreamsBuilder builder = new StreamsBuilder();

        buildTopology(builder);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down...");
            streams.close();
        }));

        logger.info("Starting Tumbling Window Example...");
        streams.start();
    }

    private static void buildTopology(StreamsBuilder builder) {
        // Read click events: "userId,productId"
        KStream<String, String> clicks = builder.stream(
                "clicks-input",
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Count clicks per product in 5-minute tumbling windows
        // WITH grace period and suppression
        KTable<Windowed<String>, Long> clicksPerProduct = clicks
                // Extract product as key
                .selectKey((key, value) -> {
                    String[] parts = value.split(",");
                    return parts.length > 1 ? parts[1] : "unknown";
                })
                // Group by product
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                // Tumbling window: 5 minutes
                // Grace period: 2 minutes (allow late arrivals)
                .windowedBy(TimeWindows
                        .ofSizeWithNoGrace(Duration.ofMinutes(5))  // Window size
                        .grace(Duration.ofMinutes(2)))              // Grace period
                // Count clicks
                .count(Materialized.with(Serdes.String(), Serdes.Long()))
                // Suppress: Only emit when window + grace period ends
                .suppress(Suppressed.untilWindowCloses(
                        Suppressed.BufferConfig.unbounded()         // Unlimited buffer
                                .shutDownWhenFull()));                   // Graceful handling

        // Output results
        clicksPerProduct.toStream()
                .map((windowedKey, count) -> {
                    String product = windowedKey.key();
                    long windowStart = windowedKey.window().start();
                    long windowEnd = windowedKey.window().end();

                    String outputKey = String.format("%s_%d_%d",
                            product, windowStart, windowEnd);
                    String outputValue = String.format(
                            "Product=%s, Window=[%d-%d], Count=%d",
                            product, windowStart, windowEnd, count);

                    logger.info("TUMBLING WINDOW RESULT: {}", outputValue);
                    return new KeyValue<>(outputKey, outputValue);
                })
                .to("clicks-tumbling-output",
                        Produced.with(Serdes.String(), Serdes.String()));
    }

    private static Properties getStreamsConfig() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "tumbling-window-example");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/kafka-streams-state");
        props.put(StreamsConfig.CONSUMER_PREFIX + "auto.offset.reset", "earliest");
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        return props;
    }
}