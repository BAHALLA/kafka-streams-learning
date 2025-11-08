# Learn Kafka Streams - Advanced Concepts & Best Practices

A comprehensive, hands-on repository for learning **advanced Kafka Streams** concepts through practical examples with clean architecture and production-ready patterns.

## 🎯 What You'll Learn

This repository goes beyond basic Kafka Streams tutorials to teach you:

✅ **Stateless Processing** - Transformations, filtering, branching
✅ **Stateful Aggregations** - Windowed aggregations, state stores
✅ **Clean Architecture** - Multi-module Maven projects with proper separation of concerns
✅ **Production Patterns** - Error handling, logging, graceful shutdown
✅ **Testing Strategies** - Test data producers and validation
✅ **Design Patterns** - Builder, Factory, Strategy patterns in stream processing

## 📚 Project Structure

```
kafka-streams-learning/
├── pom.xml                      # Parent POM with dependency management
├── common/                      # Shared utilities and models
│   └── pom.xml
├── stateless-streams/           # Stateless processing examples
│   ├── pom.xml
│   └── src/main/java/
│       └── com/bahalla/stateless/
│           └── WordCountAggregation.java
└── stateful-streams/            # Stateful processing examples (⭐ Main focus)
    ├── pom.xml
    └── src/main/java/
        └── com/bahalla/stateful/
            ├── SalesAggregationApp.java      # Main application
            ├── models/                        # Data models
            │   ├── Sale.java
            │   └── SalesAggregate.java
            ├── processors/                    # Business logic
            │   ├── SaleParser.java
            │   └── SalesAggregator.java
            ├── stores/                        # State store config
            │   └── SalesStateStores.java
            ├── topology/                      # Stream topology
            │   └── SalesTopology.java
            ├── config/                        # Configuration
            │   └── StreamsConfigBuilder.java
            └── TestDataProducer.java          # Test data generator
```

## 🏗️ Building the Project

### Prerequisites

- **Java 17+** (OpenJDK or Oracle JDK)
- **Apache Maven 3.6+**
- **Apache Kafka 3.6+** (or Docker with Kafka)

### Build Commands

**Build entire project:**
```bash
# From project root
mvn clean install
```

**Build specific module:**
```bash
# Build only stateful-streams
cd stateful-streams
mvn clean package
```

**Skip tests (faster build):**
```bash
mvn clean install -DskipTests
```

**Verify build:**
```bash
mvn verify
```

## 🚀 Quick Start

### 1. Setup Kafka

**Using Docker Compose**
```bash
# Start Kafka and Zookeeper
docker-compose up -d

# Verify Kafka is running
docker ps | grep kafka
```

### 2. Create Topics

```bash
# Create input topic
kafka-topics --create --topic input-sales \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1

# Create output topic
kafka-topics --create --topic output-sales-aggregated \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1

# Verify topics
kafka-topics --list --bootstrap-server localhost:9092
```

### 3. Run the Sales Aggregation Example

**Terminal 1 - Start the Streams Application:**
```bash
cd stateful-streams
mvn exec:java -Dexec.mainClass="com.bahalla.stateful.SalesAggregationApp"
```

**Terminal 2 - Produce Test Data:**
```bash
# Produce 100 sales transactions
mvn exec:java -Dexec.mainClass="com.bahalla.stateful.TestDataProducer"

# Or continuous mode
mvn exec:java -Dexec.mainClass="com.bahalla.stateful.TestDataProducer" \
  -Dexec.args="continuous"
```

**Terminal 3 - Consume Results:**
```bash
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic output-sales-aggregated \
  --property print.key=true \
  --property key.separator=" => " \
  --property value.deserializer=org.apache.kafka.common.serialization.DoubleDeserializer \
  --from-beginning
```

### 4. Expected Output

```
laptop_1699564800000_1699564860000 => 3456.78
phone_1699564800000_1699564860000 => 2199.98
tablet_1699564800000_1699564860000 => 1567.45
monitor_1699564800000_1699564860000 => 889.99
```

## 📖 Module Documentation

### Stateful Streams (⭐ Featured Module)

The `stateful-streams` module demonstrates production-ready stateful stream processing with:

- **Time-windowed aggregations** (1-minute tumbling windows)
- **Clean architecture** (models, processors, stores, topology, config)
- **CSV parsing** with validation
- **State management** with RocksDB
- **Error handling** and logging
- **Graceful shutdown**

### Stateless Streams
Basic stateless transformations including:
- Word count example
- Filtering and mapping
- Branch operations

## 🔧 Configuration

### Maven Properties

Configured in parent `pom.xml`:
```xml
<properties>
    <kafka.version>3.6.0</kafka.version>
    <confluent.version>7.5.0</confluent.version>
    <avro.version>1.11.4</avro.version>
    <maven.compiler.source>17</maven.compiler.source>
    <maven.compiler.target>17</maven.compiler.target>
</properties>
```

### Kafka Streams Configuration

Default configuration (can be customized):
```java
Properties config = new StreamsConfigBuilder()
    .applicationId("sales-aggregation-app")
    .bootstrapServers("localhost:9092")
    .stateDir("/tmp/kafka-streams-state")
    .build();
```

## 🧪 Testing

### Manual Testing with Console Tools

**Produce manual data:**
```bash
kafka-console-producer --bootstrap-server localhost:9092 --topic input-sales
> laptop,1299.99
> phone,899.50
> tablet,599.99
```

**Consume and verify:**
```bash
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic output-sales-aggregated \
  --from-beginning \
  --property print.key=true
```

### Using Test Data Producer

**Quick test (20 messages):**
```bash
mvn exec:java -Dexec.mainClass="com.bahalla.stateful.TestDataProducer" \
  -Dexec.args="20"
```

**Load test (1000 messages):**
```bash
mvn exec:java -Dexec.mainClass="com.bahalla.stateful.TestDataProducer" \
  -Dexec.args="1000"
```

## 📚 Learning Path

**Recommended order for learning:**

1. **Start with theory** - Understand Kafka Streams concepts
2. **Build the project** - `mvn clean install`
3. **Run basic example** - Word count (stateless-streams)
6. **Experiment** - Modify window sizes, add new aggregations
7. **Read code** - Study each package in order: models → processors → stores → topology
8. **Add features** - Implement your own aggregations

## 🎓 Advanced Topics Covered

### Architecture Patterns
- ✅ Clean architecture with separation of concerns
- ✅ Builder pattern for configuration
- ✅ Factory pattern for state stores
- ✅ Strategy pattern for aggregation logic

### Kafka Streams Concepts
- ✅ KStream vs KTable
- ✅ Stateful vs stateless operations
- ✅ Time windows (tumbling, hopping, sliding, session)
- ✅ State stores (RocksDB persistence)
- ✅ Serdes and serialization
- ✅ Topology building

### Production Considerations
- ✅ Error handling and validation
- ✅ Graceful shutdown
- ✅ Logging and monitoring
- ✅ Configuration management
- ✅ Performance optimization


## 🔗 Resources

**Official Documentation:**
- [Kafka Streams Documentation](https://kafka.apache.org/documentation/streams/)
- [Confluent Kafka Streams Guide](https://docs.confluent.io/platform/current/streams/index.html)

**Additional Learning:**
- [Kafka: The Definitive Guide](https://www.confluent.io/resources/kafka-the-definitive-guide/)
- [Mastering Kafka Streams](https://www.confluent.io/blog/crossing-streams-joins-apache-kafka/)

## 🤝 Contributing

This is a learning repository. Feel free to:
- Add new examples
- Improve documentation
- Fix bugs
- Suggest enhancements

## 📝 License

This project is created for educational purposes.