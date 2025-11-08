package com.bahalla.stateful.topology;

import com.bahalla.stateful.models.Sale;
import com.bahalla.stateful.processors.SaleParser;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Builds the Kafka Streams topology for sales aggregation
 */
public class SalesTopology {

    private static final Logger logger = LoggerFactory.getLogger(SalesTopology.class);

    private static final String INPUT_TOPIC = "input-sales";
    private static final String OUTPUT_TOPIC = "output-sales-aggregated";

    private final Duration windowSize;

    public SalesTopology() {
        this(Duration.ofMinutes(1));
    }

    public SalesTopology(Duration windowSize) {
        this.windowSize = windowSize;
    }

    /**
     * Build the complete topology
     */
    public void buildTopology(StreamsBuilder builder) {
        logger.info("Building sales aggregation topology with window size: {}", windowSize);

        // Source: read sales transactions
        KStream<String, String> rawSales = builder.stream(
                INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Parse and validate sales
        KStream<String, Sale> validSales = parseAndValidateSales(rawSales);

        // Extract product as key and amount as value
        KStream<String, Double> salesByProduct = validSales
                .selectKey((key, sale) -> sale.getProduct())
                .mapValues(Sale::getAmount);

        // Aggregate sales by product with time windows
        KTable<Windowed<String>, Double> aggregatedSales = aggregateSales(salesByProduct);

        // Output results
        outputResults(aggregatedSales);

        logger.info("Topology built successfully");
    }

    /**
     * Parse raw CSV strings into Sale objects
     */
    private KStream<String, Sale> parseAndValidateSales(KStream<String, String> rawSales) {
        return rawSales
                .peek((key, value) -> logger.debug("Received: {}", value))
                .filter((key, value) -> {
                    boolean isValid = SaleParser.isValid(value);
                    if (!isValid) {
                        logger.warn("Filtering out invalid sale: {}", value);
                    }
                    return isValid;
                })
                .mapValues(value -> SaleParser.parse(value).orElse(null))
                .filter((key, sale) -> sale != null)
                .peek((key, sale) -> logger.info("Parsed sale: {}", sale));
    }

    /**
     * Aggregate sales by product using time windows
     */
    private KTable<Windowed<String>, Double> aggregateSales(KStream<String, Double> salesByProduct) {
        return salesByProduct
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Double()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(windowSize))
                .aggregate(
                        () -> 0.0,  // initializer
                        (key, value, aggregate) -> aggregate + value,  // aggregator
                        Materialized.with(Serdes.String(), Serdes.Double())
                );
    }

    /**
     * Output aggregated results to output topic
     */
    private void outputResults(KTable<Windowed<String>, Double> aggregatedSales) {
        aggregatedSales.toStream()
                .peek((windowedKey, totalSales) -> {
                    String product = windowedKey.key();
                    long windowStart = windowedKey.window().start();
                    long windowEnd = windowedKey.window().end();
                    logger.info("Product: {}, Window: [{} - {}], Total: ${:.2f}",
                            product, windowStart, windowEnd, totalSales);
                })
                .map((windowedKey, totalSales) -> {
                    String outputKey = formatWindowedKey(windowedKey);
                    return new org.apache.kafka.streams.KeyValue<>(outputKey, totalSales);
                })
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.Double()));
    }

    /**
     * Format windowed key as string for output
     */
    private String formatWindowedKey(Windowed<String> windowedKey) {
        return String.format("%s_%d_%d",
                windowedKey.key(),
                windowedKey.window().start(),
                windowedKey.window().end()
        );
    }

    public String getInputTopic() {
        return INPUT_TOPIC;
    }

    public String getOutputTopic() {
        return OUTPUT_TOPIC;
    }

    public Duration getWindowSize() {
        return windowSize;
    }
}