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
 * Hopping Window Example
 * <p>
 * Fixed-size, OVERLAPPING time intervals
 * Use case: Moving average - compute average every 2 minutes over last 5 minutes
 * <p>
 * Example timeline (Window size: 5 min, Advance: 2 min):
 * Window 1: [00:00 - 00:05)
 * Window 2: [00:02 - 00:07)  ← Overlaps with Window 1
 * Window 3: [00:04 - 00:09)  ← Overlaps with Windows 1 & 2
 * <p>
 * Grace Period: Allows late data for 1 minute after window closes
 * Suppress: Emit only final results to reduce noise
 */
public class HoppingWindowExample {

    private static final Logger logger = LoggerFactory.getLogger(HoppingWindowExample.class);

    public static void main(String[] args) {
        Properties props = getStreamsConfig();
        StreamsBuilder builder = new StreamsBuilder();

        buildTopology(builder);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down...");
            streams.close();
        }));

        logger.info("Starting Hopping Window Example...");
        streams.start();
    }

    private static void buildTopology(StreamsBuilder builder) {
        // Read sensor data: "sensorId,temperature"
        KStream<String, String> sensorData = builder.stream(
                "sensor-input",
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Compute average temperature per sensor
        // Window: 5 minutes, Advance: 2 minutes (overlapping)
        KTable<Windowed<String>, Double> avgTemperature = sensorData
                // Parse and extract sensor ID and temperature
                .map((key, value) -> {
                    String[] parts = value.split(",");
                    String sensorId = parts.length > 0 ? parts[0] : "unknown";
                    Double temp = parts.length > 1 ? Double.parseDouble(parts[1]) : 0.0;
                    return new KeyValue<>(sensorId, temp);
                })
                // Group by sensor
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Double()))
                // Hopping window: 5-minute window, 2-minute advance
                .windowedBy(TimeWindows
                        .ofSizeAndGrace(
                                Duration.ofMinutes(5),      // Window size
                                Duration.ofMinutes(1))      // Grace period
                        .advanceBy(Duration.ofMinutes(2)))  // Advance/Hop interval
                // Aggregate: compute average
                .aggregate(
                        () -> new TemperatureStats(0.0, 0L),  // Initializer
                        (key, value, aggregate) -> new TemperatureStats(
                                aggregate.sum + value,
                                aggregate.count + 1
                        ),  // Adder
                        Materialized.with(Serdes.String(), new TemperatureStatsSerde())
                )
                // Map to average
                .mapValues(stats -> stats.count > 0 ? stats.sum / stats.count : 0.0)
                // Suppress: Emit only when window closes
                .suppress(Suppressed.untilWindowCloses(
                        Suppressed.BufferConfig.unbounded()
                                .shutDownWhenFull()));

        // Output results
        avgTemperature.toStream()
                .map((windowedKey, avg) -> {
                    String sensorId = windowedKey.key();
                    long windowStart = windowedKey.window().start();
                    long windowEnd = windowedKey.window().end();

                    String outputKey = String.format("%s_%d_%d",
                            sensorId, windowStart, windowEnd);
                    String outputValue = String.format(
                            "Sensor=%s, Window=[%d-%d], AvgTemp=%.2f°C",
                            sensorId, windowStart, windowEnd, avg);

                    logger.info("HOPPING WINDOW RESULT: {}", outputValue);
                    return new KeyValue<>(outputKey, outputValue);
                })
                .to("sensor-hopping-output",
                        Produced.with(Serdes.String(), Serdes.String()));
    }

    private static Properties getStreamsConfig() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "hopping-window-example");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/kafka-streams-state");
        props.put(StreamsConfig.CONSUMER_PREFIX + "auto.offset.reset", "earliest");
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        return props;
    }

    // Helper class for temperature statistics
    private static class TemperatureStats {
        double sum;
        long count;

        TemperatureStats(double sum, long count) {
            this.sum = sum;
            this.count = count;
        }
    }

    // Simple Serde for TemperatureStats
    private static class TemperatureStatsSerde implements org.apache.kafka.common.serialization.Serde<TemperatureStats> {
        @Override
        public org.apache.kafka.common.serialization.Serializer<TemperatureStats> serializer() {
            return (topic, data) -> {
                if (data == null) return null;
                String str = data.sum + "," + data.count;
                return str.getBytes();
            };
        }

        @Override
        public org.apache.kafka.common.serialization.Deserializer<TemperatureStats> deserializer() {
            return (topic, bytes) -> {
                if (bytes == null) return null;
                String str = new String(bytes);
                String[] parts = str.split(",");
                return new TemperatureStats(
                        Double.parseDouble(parts[0]),
                        Long.parseLong(parts[1])
                );
            };
        }
    }
}