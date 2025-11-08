# Sales Aggregation - Refactored Architecture

A well-structured Kafka Streams application demonstrating stateful aggregation with clean architecture principles.

## 📁 Project Structure

```
stateful-streams/
└── src/main/java/com/bahalla/stateful/
    ├── SalesAggregationApp.java          # Main application entry point
    ├── models/
    │   ├── Sale.java                      # Sale transaction model
    │   └── SalesAggregate.java            # Aggregated sales model
    ├── processors/
    │   ├── SaleParser.java                # CSV parsing logic
    │   └── SalesAggregator.java           # Aggregation logic
    ├── stores/
    │   └── SalesStateStores.java          # State store configurations
    ├── topology/
    │   └── SalesTopology.java             # Stream topology builder
    └── config/
        └── StreamsConfigBuilder.java      # Configuration builder
```

## 🏗️ Architecture Overview

### Models (`models/`)
**Purpose**: Define data structures used throughout the application

- **Sale**: Represents a single sales transaction
    - Fields: product, amount, timestamp
    - Immutable value object

- **SalesAggregate**: Represents aggregated sales data
    - Fields: product, totalAmount, count, windowStart, windowEnd
    - Methods: add(), withWindow(), getAverageAmount()

### Processors (`processors/`)
**Purpose**: Contain business logic for processing and aggregation

- **SaleParser**: Parses CSV strings into Sale objects
    - Methods: parse(), isValid()
    - Handles validation and error cases

- **SalesAggregator**: Defines aggregation logic
    - Initializers: Create initial aggregate state
    - Aggregators: Add values to aggregates
    - Supports both simple (Double) and complex (SalesAggregate) aggregation

### Stores (`stores/`)
**Purpose**: Configure and manage state stores

- **SalesStateStores**: Centralized state store configuration
    - Store names as constants
    - Materialized configurations
    - Window retention policies

### Topology (`topology/`)
**Purpose**: Build the complete stream processing topology

- **SalesTopology**: Constructs the processing pipeline
    - Input: Raw CSV sales from `input-sales`
    - Processing: Parse → Validate → Group → Aggregate → Window
    - Output: Aggregated results to `output-sales-aggregated`

### Config (`config/`)
**Purpose**: Manage application configuration

- **StreamsConfigBuilder**: Fluent API for building Streams config
    - Builder pattern for clean configuration
    - Sensible defaults
    - Validation

### Main Application
**Purpose**: Application lifecycle management

- **SalesAggregationApp**: Main entry point
    - Initializes all components
    - Manages lifecycle (start/stop)
    - Handles graceful shutdown
    - State monitoring

## 🔄 Data Flow

```
Input Topic                Processing Pipeline                      Output Topic
───────────              ──────────────────────                   ─────────────
input-sales    →    Parse & Validate    →    Extract Key/Value
                           ↓
                    Group by Product
                           ↓
                    Window (1 minute)
                           ↓
                      Aggregate (Sum)
                           ↓                    →    output-sales-aggregated
                    Format & Output
```

## 🚀 Getting Started

### Prerequisites
- Java 17+
- Apache Kafka running on `localhost:9092`
- Maven

### Create Topics

```bash
kafka-topics --create --topic input-sales \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1

kafka-topics --create --topic output-sales-aggregated \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1
```

### Build

```bash
mvn clean package
```

### Run Application

**Default (1-minute windows):**
```bash
mvn exec:java -Dexec.mainClass="com.bahalla.stateful.SalesAggregationApp"
```

**Custom window size (e.g., 5 minutes):**
```bash
mvn exec:java -Dexec.mainClass="com.bahalla.stateful.SalesAggregationApp" \
  -Dexec.args="5"
```

### Produce Test Data

```bash
# Terminal 1: Run the producer
mvn exec:java -Dexec.mainClass="com.bahalla.stateful.TestDataProducer" \
  -Dexec.args="sales"

# Or manually produce
kafka-console-producer --bootstrap-server localhost:9092 --topic input-sales
> laptop,1299.99
> phone,899.50
> laptop,1499.00
> tablet,599.99
```

### Consume Results

```bash
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic output-sales-aggregated \
  --property print.key=true \
  --property key.separator=" => " \
  --property value.deserializer=org.apache.kafka.common.serialization.DoubleDeserializer \
  --from-beginning
```

## 🎯 Key Design Principles

### 1. Separation of Concerns
Each package has a single, well-defined responsibility:
- **Models**: Data structures only
- **Processors**: Business logic only
- **Stores**: State management only
- **Topology**: Stream wiring only
- **Config**: Configuration only

### 2. Testability
- Pure functions in processors (easy to unit test)
- Dependency injection ready
- No static dependencies
- Clear interfaces

### 3. Maintainability
- Self-documenting code with clear naming
- Comprehensive logging
- Error handling at each layer
- Configuration externalized

### 4. Extensibility
- Easy to add new aggregation types
- Pluggable parsers
- Configurable window sizes
- Multiple state store strategies

## 📝 Example Usage Scenarios

### Scenario 1: Different Window Sizes

```bash
# 30-second windows
java -jar target/stateful-streams.jar 0.5

# 5-minute windows
java -jar target/stateful-streams.jar 5

# 1-hour windows
java -jar target/stateful-streams.jar 60
```

### Scenario 2: Custom Configuration

```java
Properties config = new StreamsConfigBuilder()
    .applicationId("sales-aggregation-prod")
    .bootstrapServers("kafka-prod:9092")
    .stateDir("/var/lib/kafka-streams")
    .commitIntervalMs(5000)
    .build();

SalesAggregationApp app = new SalesAggregationApp(config);
app.start();
```

### Scenario 3: Adding New Aggregations

To add count aggregation alongside sum:

1. Extend `SalesAggregate` model with count field
2. Update `SalesAggregator` to increment count
3. Modify `SalesTopology` to use enhanced aggregator
4. No changes needed in other layers!

## 🔍 Monitoring

### Application State
The application logs state transitions:
```
State transition: CREATED -> REBALANCING
State transition: REBALANCING -> RUNNING
```

### Processing Metrics
Each sale is logged:
```
Parsed sale: Sale{product='laptop', amount=1299.99, timestamp=1699564800000}
Product: laptop, Window: [1699564800000 - 1699564860000], Total: $1299.99
```

## 🐛 Troubleshooting

### Issue: No output appears

**Solution**: Check that:
1. Kafka is running: `kafka-broker-api-versions --bootstrap-server localhost:9092`
2. Topics exist: `kafka-topics --list --bootstrap-server localhost:9092`
3. Input data is valid CSV format: `product,amount`

### Issue: Invalid CSV format warnings

**Solution**: Ensure data format is: `product,amount`
- ✅ Valid: `laptop,1299.99`
- ❌ Invalid: `laptop 1299.99`
- ❌ Invalid: `1299.99`

### Issue: State store errors

**Solution**: Clear state directory:
```bash
rm -rf /tmp/kafka-streams-state/sales-aggregation-app
```

### Issue: Rebalancing loops

**Solution**:
1. Check that only one instance is running
2. Verify consumer group: `kafka-consumer-groups --bootstrap-server localhost:9092 --group sales-aggregation-app --describe`

## 🧪 Testing Strategy

### Unit Tests (Recommended)
```java
// Test SaleParser
@Test
void testParsing() {
    Optional<Sale> sale = SaleParser.parse("laptop,1299.99");
    assertTrue(sale.isPresent());
    assertEquals("laptop", sale.get().getProduct());
    assertEquals(1299.99, sale.get().getAmount());
}

// Test SalesAggregator
@Test
void testAggregation() {
    SalesAggregate aggregate = new SalesAggregate("laptop", 0.0, 0);
    SalesAggregate result = aggregate.add(1299.99);
    assertEquals(1299.99, result.getTotalAmount());
    assertEquals(1, result.getCount());
}
```

### Integration Tests
Use `TopologyTestDriver` to test the complete topology without Kafka:

```java
TopologyTestDriver testDriver = new TopologyTestDriver(
    builder.build(), 
    config
);
```

## 📚 Further Enhancements

### Possible Extensions:
1. **Multiple Aggregations**: Add min, max, average alongside sum
2. **Sliding Windows**: For moving averages
3. **Session Windows**: Detect bursts of activity
4. **Global Stores**: For product lookup/enrichment
5. **Interactive Queries**: Query state stores via REST API
6. **Metrics Export**: Prometheus/Grafana integration
7. **Schema Registry**: Use Avro for type safety
8. **Error Handling**: Dead letter queue for invalid records

## 🎓 Learning Outcomes

By studying this refactored architecture, you'll learn:
- ✅ Clean architecture in Kafka Streams
- ✅ Separation of concerns
- ✅ State store management
- ✅ Window-based aggregations
- ✅ Error handling patterns
- ✅ Testing strategies
- ✅ Production-ready application structure