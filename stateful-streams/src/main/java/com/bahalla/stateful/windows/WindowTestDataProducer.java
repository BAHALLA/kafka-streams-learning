package com.bahalla.stateful.windows;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Unified test data producer for all window examples
 * <p>
 * Automatically produces data for ALL window types:
 * - Clicks (Tumbling windows)
 * - Sensor data (Hopping windows)
 * - User actions (Sliding windows)
 * - Page views (Session windows)
 * <p>
 * Usage: Just run it! No arguments needed.
 */
public class WindowTestDataProducer {

    private static final Logger logger = LoggerFactory.getLogger(WindowTestDataProducer.class);
    private static final Random random = new Random();

    private static final String[] PRODUCTS = {"laptop", "phone", "tablet", "monitor", "keyboard"};
    private static final String[] USERS = {"user1", "user2", "user3", "user4", "user5"};
    private static final String[] SENSORS = {"sensor-A", "sensor-B", "sensor-C"};
    private static final String[] ACTIONS = {"view", "click", "add-to-cart", "purchase"};
    private static final String[] PAGES = {"home", "products", "checkout", "profile", "about"};

    public static void main(String[] args) throws Exception {
        logger.info("═══════════════════════════════════════════════════════");
        logger.info("  Window Test Data Producer - ALL DATA TYPES");
        logger.info("═══════════════════════════════════════════════════════");
        logger.info("");
        logger.info("This producer will generate data for:");
        logger.info("  ✓ Tumbling Windows (clicks)");
        logger.info("  ✓ Hopping Windows (sensor data)");
        logger.info("  ✓ Sliding Windows (user actions)");
        logger.info("  ✓ Session Windows (page views)");
        logger.info("");
        logger.info("Starting in 3 seconds...");
        TimeUnit.SECONDS.sleep(3);

        // Create executor for concurrent production
        ExecutorService executor = Executors.newFixedThreadPool(4);

        try {
            // Start all producers concurrently
            executor.submit(() -> {
                try {
                    produceClicks();
                } catch (Exception e) {
                    logger.error("Error producing clicks", e);
                }
            });

            executor.submit(() -> {
                try {
                    produceSensorData();
                } catch (Exception e) {
                    logger.error("Error producing sensor data", e);
                }
            });

            executor.submit(() -> {
                try {
                    produceUserActions();
                } catch (Exception e) {
                    logger.error("Error producing user actions", e);
                }
            });

            executor.submit(() -> {
                try {
                    producePageViews();
                } catch (Exception e) {
                    logger.error("Error producing page views", e);
                }
            });

            // Wait for all producers to finish
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.MINUTES);

            logger.info("");
            logger.info("═══════════════════════════════════════════════════════");
            logger.info("  ALL DATA PRODUCTION COMPLETE!");
            logger.info("═══════════════════════════════════════════════════════");
            logger.info("");
            logger.info("Check your window applications for results:");
            logger.info("  • clicks-tumbling-output");
            logger.info("  • sensor-hopping-output");
            logger.info("  • user-actions-sliding-output");
            logger.info("  • page-views-session-output");
            logger.info("");

        } catch (InterruptedException e) {
            logger.error("Producer interrupted", e);
            executor.shutdownNow();
        }
    }

    /**
     * Produce clicks for Tumbling Window example
     * Format: userId,productId
     */
    private static void produceClicks() throws Exception {
        KafkaProducer<String, String> producer = createProducer();

        logger.info("[CLICKS] Starting production for Tumbling Windows...");

        int totalMessages = 50;
        int successCount = 0;

        for (int i = 0; i < totalMessages; i++) {
            String user = USERS[random.nextInt(USERS.length)];
            String product = PRODUCTS[random.nextInt(PRODUCTS.length)];
            String value = String.format("%s,%s", user, product);

            ProducerRecord<String, String> record = new ProducerRecord<>(
                    "clicks-input",
                    "click-" + i,
                    value
            );

            final int messageNum = i + 1;
            producer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    logger.debug("[CLICKS] [{}/{}] Sent: {} to partition {}",
                            messageNum, totalMessages, value, metadata.partition());
                } else {
                    logger.error("[CLICKS] Error: {}", exception.getMessage());
                }
            });

            successCount++;

            // Progress every 10 messages
            if ((i + 1) % 10 == 0) {
                logger.info("[CLICKS] Progress: {}/{} messages", i + 1, totalMessages);
            }

            // Vary delay for natural traffic
            long delay = 500 + random.nextInt(1000);
            TimeUnit.MILLISECONDS.sleep(delay);
        }

        producer.flush();
        producer.close();

        logger.info("[CLICKS] ✓ Completed: {} messages sent", successCount);
    }

    /**
     * Produce sensor data for Hopping Window example
     * Format: sensorId,temperature
     */
    private static void produceSensorData() throws Exception {
        KafkaProducer<String, String> producer = createProducer();

        logger.info("[SENSOR] Starting production for Hopping Windows...");

        int totalMessages = 60;
        int successCount = 0;

        for (int i = 0; i < totalMessages; i++) {
            String sensor = SENSORS[random.nextInt(SENSORS.length)];
            // Simulate temperature drift over time
            double baseTemp = 20.0 + (i / 10.0);
            double temperature = baseTemp + random.nextDouble() * 5.0; // Add variance
            String value = String.format("%s,%.2f", sensor, temperature);

            ProducerRecord<String, String> record = new ProducerRecord<>(
                    "sensor-input",
                    "reading-" + i,
                    value
            );

            final int messageNum = i + 1;
            producer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    logger.debug("[SENSOR] [{}/{}] Sent: {} to partition {}",
                            messageNum, totalMessages, value, metadata.partition());
                } else {
                    logger.error("[SENSOR] Error: {}", exception.getMessage());
                }
            });

            successCount++;

            // Progress every 15 messages
            if ((i + 1) % 15 == 0) {
                logger.info("[SENSOR] Progress: {}/{} messages", i + 1, totalMessages);
            }

            // Frequent readings
            TimeUnit.MILLISECONDS.sleep(300);
        }

        producer.flush();
        producer.close();

        logger.info("[SENSOR] ✓ Completed: {} messages sent", successCount);
    }

    /**
     * Produce user actions for Sliding Window example
     * Format: userId,action
     */
    private static void produceUserActions() throws Exception {
        KafkaProducer<String, String> producer = createProducer();

        logger.info("[ACTIONS] Starting production for Sliding Windows...");

        int totalBursts = 5;
        int totalMessages = 0;

        // Produce bursts of activity
        for (int burst = 0; burst < totalBursts; burst++) {
            String user = USERS[random.nextInt(USERS.length)];

            // Multiple actions from same user in quick succession
            int actionsInBurst = 3 + random.nextInt(5);
            logger.info("[ACTIONS] Burst {}: {} will perform {} actions",
                    burst + 1, user, actionsInBurst);

            for (int i = 0; i < actionsInBurst; i++) {
                String action = ACTIONS[random.nextInt(ACTIONS.length)];
                String value = String.format("%s,%s", user, action);

                ProducerRecord<String, String> record = new ProducerRecord<>(
                        "user-actions-input",
                        "action-" + burst + "-" + i,
                        value
                );

                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        logger.debug("[ACTIONS]   Sent: {}", value);
                    } else {
                        logger.error("[ACTIONS]   Error: {}", exception.getMessage());
                    }
                });

                totalMessages++;

                // Quick succession within burst
                TimeUnit.MILLISECONDS.sleep(200);
            }

            // Gap between bursts (some > 3 min, some < 3 min)
            long gap = random.nextBoolean() ?
                    2000 + random.nextInt(60000) :      // 2-62 seconds (within window)
                    180000 + random.nextInt(120000);    // 3-5 minutes (outside window)

            logger.info("[ACTIONS]   Gap: {}ms", gap);
            TimeUnit.MILLISECONDS.sleep(gap);
        }

        producer.flush();
        producer.close();

        logger.info("[ACTIONS] ✓ Completed: {} bursts, {} messages sent", totalBursts, totalMessages);
    }

    /**
     * Produce page views for Session Window example
     * Format: userId,page
     */
    private static void producePageViews() throws Exception {
        KafkaProducer<String, String> producer = createProducer();

        logger.info("[PAGEVIEWS] Starting production for Session Windows...");

        int totalSessions = 4;
        int totalMessages = 0;

        // Simulate multiple user sessions
        for (int session = 0; session < totalSessions; session++) {
            String user = USERS[random.nextInt(USERS.length)];
            int pagesInSession = 5 + random.nextInt(10);

            logger.info("[PAGEVIEWS] Session {}: {} will view {} pages",
                    session + 1, user, pagesInSession);

            for (int i = 0; i < pagesInSession; i++) {
                String page = PAGES[random.nextInt(PAGES.length)];
                String value = String.format("%s,%s", user, page);

                ProducerRecord<String, String> record = new ProducerRecord<>(
                        "page-views-input",
                        "view-" + session + "-" + i,
                        value
                );

                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        logger.debug("[PAGEVIEWS]   Sent: {}", value);
                    } else {
                        logger.error("[PAGEVIEWS]   Error: {}", exception.getMessage());
                    }
                });

                totalMessages++;

                // Page views within active session (< 5 min apart)
                TimeUnit.MILLISECONDS.sleep(500 + random.nextInt(30000));  // 0.5-30 sec
            }

            // Session gap (> 5 minutes to end session)
            if (session < totalSessions - 1) {  // Don't wait after last session
                long sessionGap = 300000 + random.nextInt(60000);  // 5-6 minutes
                logger.info("[PAGEVIEWS]   Session gap: {}ms (session will close)", sessionGap);
                TimeUnit.MILLISECONDS.sleep(sessionGap);
            }
        }

        producer.flush();
        producer.close();

        logger.info("[PAGEVIEWS] ✓ Completed: {} sessions, {} messages sent",
                totalSessions, totalMessages);
    }

    /**
     * Create configured Kafka producer
     */
    private static KafkaProducer<String, String> createProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);

        return new KafkaProducer<>(props);
    }
}