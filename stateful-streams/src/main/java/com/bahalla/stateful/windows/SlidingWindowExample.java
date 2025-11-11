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
 * Sliding Window Example
 * <p>
 * Windows are created for EACH record and slide continuously
 * Use case: Find correlations - events within X time of each other
 * <p>
 * Example: Window size = 5 minutes, time difference = 3 minutes
 * Event at 00:00 → Window: [00:00 - 00:05)
 * Event at 00:01 → Window: [00:01 - 00:06)
 * Event at 00:02 → Window: [00:02 - 00:07)
 * <p>
 * Two events are in same window if their timestamps differ by <= timeDifference
 * <p>
 * Grace Period: Allows late data
 * Suppress: Reduces intermediate updates
 */
public class SlidingWindowExample {

    private static final Logger logger = LoggerFactory.getLogger(SlidingWindowExample.class);

    public static void main(String[] args) {
        Properties props = getStreamsConfig();
        StreamsBuilder builder = new StreamsBuilder();

        buildTopology(builder);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down...");
            streams.close();
        }));

        logger.info("Starting Sliding Window Example...");
        streams.start();
    }

    private static void buildTopology(StreamsBuilder builder) {
        // Read user actions: "userId,action"
        KStream<String, String> userActions = builder.stream(
                "user-actions-input",
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Find actions that occur within 3 minutes of each other
        // for the same user
        KTable<Windowed<String>, Long> actionsInWindow = userActions
                // Extract user ID
                .selectKey((key, value) -> {
                    String[] parts = value.split(",");
                    return parts.length > 0 ? parts[0] : "unknown";
                })
                // Group by user
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                // Sliding window: 5-minute window with 3-minute time difference
                .windowedBy(SlidingWindows
                        .ofTimeDifferenceAndGrace(
                                Duration.ofMinutes(3),      // Time difference
                                Duration.ofMinutes(1)))     // Grace period
                // Count actions
                .count(Materialized.with(Serdes.String(), Serdes.Long()))
                // Suppress: Only emit when window is unlikely to change
                .suppress(Suppressed.untilWindowCloses(
                        Suppressed.BufferConfig.unbounded()
                                .shutDownWhenFull()));

        // Output results
        actionsInWindow.toStream()
                .filter((windowedKey, count) -> count > 1)  // Only show multiple actions
                .map((windowedKey, count) -> {
                    String userId = windowedKey.key();
                    long windowStart = windowedKey.window().start();
                    long windowEnd = windowedKey.window().end();

                    String outputKey = String.format("%s_%d_%d",
                            userId, windowStart, windowEnd);
                    String outputValue = String.format(
                            "User=%s, Window=[%d-%d], Actions=%d (within 3min)",
                            userId, windowStart, windowEnd, count);

                    logger.info("SLIDING WINDOW RESULT: {}", outputValue);
                    return new KeyValue<>(outputKey, outputValue);
                })
                .to("user-actions-sliding-output",
                        Produced.with(Serdes.String(), Serdes.String()));
    }

    private static Properties getStreamsConfig() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "sliding-window-example");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/kafka-streams-state");
        props.put(StreamsConfig.CONSUMER_PREFIX + "auto.offset.reset", "earliest");
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        return props;
    }
}