package com.bahalla.stateful.processors;

import com.bahalla.stateful.models.Sale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;

/**
 * Parses raw CSV sale strings into Sale objects
 */
public class SaleParser {

    private static final Logger logger = LoggerFactory.getLogger(SaleParser.class);
    private static final String DELIMITER = ",";

    /**
     * Parse CSV format: "product,amount"
     * Example: "laptop,1299.99"
     */
    public static Optional<Sale> parse(String csvValue) {
        if (csvValue == null || csvValue.trim().isEmpty()) {
            logger.warn("Received null or empty value");
            return Optional.empty();
        }

        if (!csvValue.contains(DELIMITER)) {
            logger.warn("Invalid format (missing delimiter): {}", csvValue);
            return Optional.empty();
        }

        String[] parts = csvValue.split(DELIMITER, 2);

        if (parts.length != 2) {
            logger.warn("Invalid CSV format: {}", csvValue);
            return Optional.empty();
        }

        String product = parts[0].trim();

        if (product.isEmpty()) {
            logger.warn("Empty product name in: {}", csvValue);
            return Optional.empty();
        }

        try {
            double amount = Double.parseDouble(parts[1].trim());

            if (amount < 0) {
                logger.warn("Negative amount in: {}", csvValue);
                return Optional.empty();
            }

            return Optional.of(new Sale(product, amount));

        } catch (NumberFormatException e) {
            logger.warn("Invalid amount format in: {}", csvValue, e);
            return Optional.empty();
        }
    }

    /**
     * Validates if a string can be parsed as a sale
     */
    public static boolean isValid(String csvValue) {
        return parse(csvValue).isPresent();
    }
}