package com.bahalla.stateful;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Test producer to generate sample sales data for testing aggregations
 * <p>
 * Usage:
 * - Default (100 sales over ~50 seconds): java TestDataProducer
 * - Custom count: java TestDataProducer 200
 * - Continuous mode: java TestDataProducer continuous
 */
public class TestDataProducer {

    private static final Logger logger = LoggerFactory.getLogger(TestDataProducer.class);
    private static final Random random = new Random();

    // Product catalog with realistic prices
    private static final Product[] PRODUCTS = {
            new Product("laptop", 800, 2500),
            new Product("phone", 400, 1500),
            new Product("tablet", 300, 1200),
            new Product("monitor", 200, 800),
            new Product("keyboard", 50, 300),
            new Product("mouse", 20, 150),
            new Product("headphones", 50, 400),
            new Product("webcam", 40, 250),
            new Product("printer", 100, 600),
            new Product("router", 50, 300)
    };

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            // Default: produce 100 sales
            produceSales(100, 500);
        } else if ("continuous".equalsIgnoreCase(args[0])) {
            // Continuous mode: keep producing
            produceContinuous();
        } else {
            // Custom count
            try {
                int count = Integer.parseInt(args[0]);
                produceSales(count, 500);
            } catch (NumberFormatException e) {
                logger.error("Invalid argument. Usage: java TestDataProducer [count|continuous]");
                System.exit(1);
            }
        }
    }

    /**
     * Produce a fixed number of sales transactions
     */
    private static void produceSales(int count, long delayMs) throws Exception {
        KafkaProducer<String, String> producer = createProducer();

        logger.info("Starting to produce {} sales transactions...", count);
        logger.info("Delay between messages: {}ms", delayMs);

        int successCount = 0;

        for (int i = 0; i < count; i++) {
            Product product = PRODUCTS[random.nextInt(PRODUCTS.length)];
            double amount = generatePrice(product);
            String value = String.format("%s,%.2f", product.name, amount);

            ProducerRecord<String, String> record = new ProducerRecord<>(
                    "input-sales",
                    "sale-" + i,
                    value
            );

            final int messageNum = i + 1;
            producer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    logger.info("[{}/{}] Sent: '{}' to partition {} (offset: {})",
                            messageNum, count, value, metadata.partition(), metadata.offset());
                } else {
                    logger.error("[{}/{}] Error sending message: {}", messageNum, count, value, exception);
                }
            });

            successCount++;

            // Add some variation to delay for more realistic traffic
            long actualDelay = delayMs + random.nextInt(200) - 100;
            TimeUnit.MILLISECONDS.sleep(Math.max(actualDelay, 100));

            // Log progress every 10 messages
            if ((i + 1) % 10 == 0) {
                logger.info("Progress: {}/{} messages sent", i + 1, count);
            }
        }

        producer.flush();
        producer.close();

        logger.info("=".repeat(60));
        logger.info("Finished producing sales!");
        logger.info("Total messages sent: {}", successCount);
        logger.info("=".repeat(60));
    }

    /**
     * Produce sales continuously until stopped (Ctrl+C)
     */
    private static void produceContinuous() throws Exception {
        try (KafkaProducer<String, String> producer = createProducer()) {

            logger.info("Starting CONTINUOUS sales production (press Ctrl+C to stop)...");

            // Add shutdown hook for graceful termination
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                logger.info("Shutting down producer gracefully...");
                producer.flush();
                producer.close();
                logger.info("Producer closed.");
            }));

            int messageCount = 0;
            long startTime = System.currentTimeMillis();

            while (true) {
                Product product = PRODUCTS[random.nextInt(PRODUCTS.length)];
                double amount = generatePrice(product);
                String value = String.format("%s,%.2f", product.name, amount);

                ProducerRecord<String, String> record = new ProducerRecord<>(
                        "input-sales",
                        "sale-" + messageCount,
                        value
                );

                final int currentCount = messageCount;
                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        logger.info("[{}] Sent: '{}' to partition {}",
                                currentCount, value, metadata.partition());
                    } else {
                        logger.error("[{}] Error: {}", currentCount, exception.getMessage());
                    }
                });

                messageCount++;

                // Log statistics every 50 messages
                if (messageCount % 50 == 0) {
                    long elapsed = System.currentTimeMillis() - startTime;
                    double rate = messageCount / (elapsed / 1000.0);
                    logger.info("=== Stats: {} messages sent, {:.2f} msg/sec ===",
                            messageCount, rate);
                }

                // Random delay between 300ms and 700ms
                TimeUnit.MILLISECONDS.sleep(300 + random.nextInt(400));
            }
        }
    }

    /**
     * Generate a realistic price within the product's price range
     */
    private static double generatePrice(Product product) {
        double range = product.maxPrice - product.minPrice;
        return product.minPrice + (random.nextDouble() * range);
    }

    /**
     * Create and configure Kafka producer
     */
    private static KafkaProducer<String, String> createProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);

        logger.info("Producer configured with bootstrap.servers=localhost:9092");
        return new KafkaProducer<>(props);
    }

    /**
     * Product model with price range
     */
    private record Product(String name, double minPrice, double maxPrice) {
    }
}