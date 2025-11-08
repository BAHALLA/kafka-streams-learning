package com.bahalla.stateful.processors;

import com.bahalla.stateful.models.SalesAggregate;
import org.apache.kafka.streams.kstream.Aggregator;
import org.apache.kafka.streams.kstream.Initializer;

/**
 * Contains aggregation logic for sales data
 */
public class SalesAggregator {

    /**
     * Initializer for aggregation - creates empty aggregate
     */
    public static class SalesInitializer implements Initializer<SalesAggregate> {
        private final String product;

        public SalesInitializer(String product) {
            this.product = product;
        }

        public SalesInitializer() {
            this("");
        }

        @Override
        public SalesAggregate apply() {
            return new SalesAggregate(product, 0.0, 0L);
        }
    }

    /**
     * Aggregator for adding sales amounts
     */
    public static class SalesAdder implements Aggregator<String, Double, SalesAggregate> {

        @Override
        public SalesAggregate apply(String key, Double value, SalesAggregate aggregate) {
            // If aggregate doesn't have product set, use the key
            String product = aggregate.getProduct().isEmpty() ? key : aggregate.getProduct();

            return new SalesAggregate(
                    product,
                    aggregate.getTotalAmount() + value,
                    aggregate.getCount() + 1,
                    aggregate.getWindowStart(),
                    aggregate.getWindowEnd()
            );
        }
    }
}