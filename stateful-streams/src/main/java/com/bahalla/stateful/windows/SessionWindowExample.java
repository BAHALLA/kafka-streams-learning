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
 * Session Window Example
 * <p>
 * Dynamic windows based on activity - windows close after inactivity gap
 * Use case: User sessions - group events until user is inactive for X time
 * <p>
 * Example: Inactivity gap = 5 minutes
 * Events at: 00:00, 00:02, 00:03 → Session 1: [00:00 - 00:08)
 * (5 min gap)
 * Events at: 00:13, 00:14 → Session 2: [00:13 - 00:19)
 * <p>
 * Sessions merge if gap < inactivity timeout
 * <p>
 * Grace Period: Allows late arrivals that might merge sessions
 * Suppress: Only emit when session is truly closed
 */
public class SessionWindowExample {

    private static final Logger logger = LoggerFactory.getLogger(SessionWindowExample.class);

    public static void main(String[] args) {
        Properties props = getStreamsConfig();
        StreamsBuilder builder = new StreamsBuilder();

        buildTopology(builder);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down...");
            streams.close();
        }));

        logger.info("Starting Session Window Example...");
        streams.start();
    }

    private static void buildTopology(StreamsBuilder builder) {
        // Read page views: "userId,page"
        KStream<String, String> pageViews = builder.stream(
                "page-views-input",
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Track user sessions - close session after 5 minutes of inactivity
        KTable<Windowed<String>, Long> userSessions = pageViews
                // Extract user ID
                .selectKey((key, value) -> {
                    String[] parts = value.split(",");
                    return parts.length > 0 ? parts[0] : "unknown";
                })
                // Group by user
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                // Session window: 5-minute inactivity gap
                .windowedBy(SessionWindows
                        .ofInactivityGapAndGrace(
                                Duration.ofMinutes(5),      // Inactivity gap
                                Duration.ofMinutes(2)))     // Grace period
                // Count page views in session
                .count(Materialized.with(Serdes.String(), Serdes.Long()))
                // Suppress: Only emit when session is closed (after inactivity + grace)
                .suppress(Suppressed.untilWindowCloses(
                        Suppressed.BufferConfig.unbounded()
                                .shutDownWhenFull()));

        // Output results - these are complete sessions
        userSessions.toStream()
                .map((windowedKey, count) -> {
                    String userId = windowedKey.key();
                    long sessionStart = windowedKey.window().start();
                    long sessionEnd = windowedKey.window().end();
                    long sessionDuration = sessionEnd - sessionStart;

                    String outputKey = String.format("%s_%d_%d",
                            userId, sessionStart, sessionEnd);
                    String outputValue = String.format(
                            "User=%s, Session=[%d-%d], Duration=%dms, PageViews=%d",
                            userId, sessionStart, sessionEnd, sessionDuration, count);

                    logger.info("SESSION WINDOW RESULT: {}", outputValue);
                    logger.info("  → Session lasted {} minutes with {} page views",
                            sessionDuration / 60000, count);

                    return new KeyValue<>(outputKey, outputValue);
                })
                .to("page-views-session-output",
                        Produced.with(Serdes.String(), Serdes.String()));

    }

    private static Properties getStreamsConfig() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "session-window-example");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/kafka-streams-state");
        props.put(StreamsConfig.CONSUMER_PREFIX + "auto.offset.reset", "earliest");
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        return props;
    }
}