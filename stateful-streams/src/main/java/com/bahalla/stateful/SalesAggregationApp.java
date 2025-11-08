package com.bahalla.stateful;

import com.bahalla.stateful.config.StreamsConfigBuilder;
import com.bahalla.stateful.topology.SalesTopology;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Main application for Sales Aggregation using Kafka Streams
 * This application demonstrates stateful stream processing with:
 * - Input parsing and validation
 * - Time-windowed aggregation
 * - State store management
 */
public class SalesAggregationApp {

    private static final Logger logger = LoggerFactory.getLogger(SalesAggregationApp.class);

    private final KafkaStreams streams;
    private final CountDownLatch latch;

    public SalesAggregationApp(Properties config, Duration windowSize) {
        StreamsBuilder builder = new StreamsBuilder();

        // Build topology
        SalesTopology topology = new SalesTopology(windowSize);
        topology.buildTopology(builder);

        // Create streams instance
        this.streams = new KafkaStreams(builder.build(), config);
        this.latch = new CountDownLatch(1);

        // Setup state listener
        setupStateListener();

        // Setup shutdown hook
        setupShutdownHook();
    }

    public SalesAggregationApp(Properties config) {
        this(config, Duration.ofMinutes(1));
    }

    /**
     * Setup state change listener for monitoring
     */
    private void setupStateListener() {
        streams.setStateListener((newState, oldState) -> {
            logger.info("State transition: {} -> {}", oldState, newState);

            if (newState == KafkaStreams.State.ERROR) {
                logger.error("Application entered ERROR state");
                latch.countDown();
            }
        });
    }

    /**
     * Setup graceful shutdown hook
     */
    private void setupShutdownHook() {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutdown signal received");
            stop();
        }, "shutdown-hook"));
    }

    /**
     * Start the Kafka Streams application
     */
    public void start() {
        try {
            logger.info("Starting Sales Aggregation application...");
            streams.start();
            logger.info("Application started successfully");

            // Wait for shutdown
            latch.await();

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("Application interrupted", e);
        }
    }

    /**
     * Stop the Kafka Streams application
     */
    public void stop() {
        logger.info("Stopping application...");
        streams.close(Duration.ofSeconds(10));
        latch.countDown();
        logger.info("Application stopped");
    }

    /**
     * Get the current state of the application
     */
    public KafkaStreams.State getState() {
        return streams.state();
    }

    public static void main(String[] args) {
        // Parse command line arguments
        Duration windowSize = parseWindowSize(args);

        // Build configuration
        Properties config = StreamsConfigBuilder.defaultSalesAggregationConfig();

        // Create and start application
        SalesAggregationApp app = new SalesAggregationApp(config, windowSize);
        app.start();
    }

    /**
     * Parse window size from command line arguments
     * Usage: java SalesAggregationApp [windowSizeMinutes]
     */
    private static Duration parseWindowSize(String[] args) {
        if (args.length > 0) {
            try {
                long minutes = Long.parseLong(args[0]);
                logger.info("Using window size from arguments: {} minutes", minutes);
                return Duration.ofMinutes(minutes);
            } catch (NumberFormatException e) {
                logger.warn("Invalid window size argument: {}, using default", args[0]);
            }
        }

        logger.info("Using default window size: 1 minute");
        return Duration.ofMinutes(1);
    }
}