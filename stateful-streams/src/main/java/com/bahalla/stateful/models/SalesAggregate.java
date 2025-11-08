package com.bahalla.stateful.models;

/**
 * Represents aggregated sales data for a product
 */
public class SalesAggregate {
    private final String product;
    private final double totalAmount;
    private final long count;
    private final long windowStart;
    private final long windowEnd;

    public SalesAggregate(String product, double totalAmount, long count, long windowStart, long windowEnd) {
        this.product = product;
        this.totalAmount = totalAmount;
        this.count = count;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
    }

    public SalesAggregate(String product, double totalAmount, long count) {
        this(product, totalAmount, count, 0L, 0L);
    }

    public String getProduct() {
        return product;
    }

    public double getTotalAmount() {
        return totalAmount;
    }

    public long getCount() {
        return count;
    }

    public long getWindowStart() {
        return windowStart;
    }

    public long getWindowEnd() {
        return windowEnd;
    }

    public double getAverageAmount() {
        return count > 0 ? totalAmount / count : 0.0;
    }

    /**
     * Add a sale to this aggregate
     */
    public SalesAggregate add(double amount) {
        return new SalesAggregate(
                this.product,
                this.totalAmount + amount,
                this.count + 1,
                this.windowStart,
                this.windowEnd
        );
    }

    /**
     * Create aggregate with window information
     */
    public SalesAggregate withWindow(long windowStart, long windowEnd) {
        return new SalesAggregate(
                this.product,
                this.totalAmount,
                this.count,
                windowStart,
                windowEnd
        );
    }

    @Override
    public String toString() {
        return String.format("SalesAggregate{product='%s', total=$%.2f, count=%d, avg=$%.2f, window=[%d-%d]}",
                product, totalAmount, count, getAverageAmount(), windowStart, windowEnd);
    }
}