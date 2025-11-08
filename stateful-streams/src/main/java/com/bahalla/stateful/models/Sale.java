package com.bahalla.stateful.models;

/**
 * Represents a sales transaction
 */
public class Sale {
    private final String product;
    private final double amount;
    private final long timestamp;

    public Sale(String product, double amount, long timestamp) {
        this.product = product;
        this.amount = amount;
        this.timestamp = timestamp;
    }

    public Sale(String product, double amount) {
        this(product, amount, System.currentTimeMillis());
    }

    public String getProduct() {
        return product;
    }

    public double getAmount() {
        return amount;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public String toString() {
        return "Sale{" +
                "product='" + product + '\'' +
                ", amount=" + amount +
                ", timestamp=" + timestamp +
                '}';
    }
}