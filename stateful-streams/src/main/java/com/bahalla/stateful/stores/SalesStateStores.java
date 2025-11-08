package com.bahalla.stateful.stores;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.kstream.Materialized;

/**
 * Configuration for state stores used in sales aggregation
 */
public class SalesStateStores {

    // Store names
    public static final String SALES_BY_PRODUCT_STORE = "sales-by-product-store";
    public static final String WINDOWED_SALES_STORE = "windowed-sales-store";
    public static final String SALES_COUNT_STORE = "sales-count-store";

    /**
     * Simple materialized config for windowed aggregation
     * Use this for time-windowed aggregations
     */
    public static Materialized<String, Double, ?> windowedSales() {
        return Materialized.with(Serdes.String(), Serdes.Double());
    }

    /**
     * Alternative: In-memory windowed sales store
     * Good for development/testing
     */
    public static Materialized<String, Double, ?> inMemoryWindowedSales() {
        return Materialized.<String, Double>as(
                        org.apache.kafka.streams.state.Stores.inMemoryWindowStore(
                                WINDOWED_SALES_STORE + "-mem",
                                java.time.Duration.ofHours(24),
                                java.time.Duration.ofMinutes(1),
                                false
                        )
                )
                .withKeySerde(Serdes.String())
                .withValueSerde(Serdes.Double());
    }

    /**
     * Materialized config for counting sales by product
     */
    public static Materialized<String, Long, ?> salesCount() {
        return Materialized.with(Serdes.String(), Serdes.Long());
    }

    /**
     * Simple materialized config for non-windowed aggregation
     */
    public static Materialized<String, Double, ?> totalSales() {
        return Materialized.with(Serdes.String(), Serdes.Double());
    }

    /**
     * Get store name for sales by product
     */
    public static String getSalesByProductStoreName() {
        return SALES_BY_PRODUCT_STORE;
    }

    /**
     * Get store name for windowed sales
     */
    public static String getWindowedSalesStoreName() {
        return WINDOWED_SALES_STORE;
    }

    /**
     * Get store name for sales count
     */
    public static String getSalesCountStoreName() {
        return SALES_COUNT_STORE;
    }
}