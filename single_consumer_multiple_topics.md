# Single Consumer Reading Multiple Topics

## Answer: YES - Individual Consumers Can Read Multiple Topics

A single consumer within a consumer group can be assigned partitions from multiple topics and read from all of them simultaneously.

## Architecture Diagram

```mermaid
graph TB
    subgraph "Kafka Cluster"
        subgraph "Topic A (3 Partitions)"
            TA0[Partition 0]
            TA1[Partition 1]
            TA2[Partition 2]
        end
        
        subgraph "Topic B (2 Partitions)"
            TB0[Partition 0]
            TB1[Partition 1]
        end
        
        subgraph "Topic C (4 Partitions)"
            TC0[Partition 0]
            TC1[Partition 1]
            TC2[Partition 2]
            TC3[Partition 3]
        end
    end
    
    subgraph "Consumer Group: my-app-group"
        C1[Consumer 1<br/>Assigned Partitions:<br/>• Topic A: Partition 0<br/>• Topic B: Partition 0<br/>• Topic C: Partition 0, 1]
        C2[Consumer 2<br/>Assigned Partitions:<br/>• Topic A: Partition 1<br/>• Topic B: Partition 1<br/>• Topic C: Partition 2]
        C3[Consumer 3<br/>Assigned Partitions:<br/>• Topic A: Partition 2<br/>• Topic C: Partition 3]
    end
    
    TA0 --> C1
    TB0 --> C1
    TC0 --> C1
    TC1 --> C1
    
    TA1 --> C2
    TB1 --> C2
    TC2 --> C2
    
    TA2 --> C3
    TC3 --> C3
```

## How Single Consumer Handles Multiple Topics

```mermaid
flowchart TD
    Start([Consumer Starts]) --> Subscribe[Subscribe to Multiple Topics<br/>• Topic A<br/>• Topic B<br/>• Topic C]
    
    Subscribe --> Rebalance[Group Rebalancing]
    
    Rebalance --> Assign[Get Assigned Partitions<br/>from Multiple Topics]
    
    Assign --> Poll[Start Polling Loop]
    
    Poll --> Fetch[Fetch Messages from<br/>ALL Assigned Partitions]
    
    Fetch --> Process[Process Messages<br/>from Different Topics]
    
    Process --> TopicCheck{Which Topic<br/>is this message from?}
    
    TopicCheck -->|Topic A| ProcessA[Process Topic A Message<br/>• User events<br/>• Authentication logs]
    
    TopicCheck -->|Topic B| ProcessB[Process Topic B Message<br/>• Order events<br/>• Payment logs]
    
    TopicCheck -->|Topic C| ProcessC[Process Topic C Message<br/>• Inventory events<br/>• Stock updates]
    
    ProcessA --> Commit[Commit Offsets for<br/>All Processed Messages]
    ProcessB --> Commit
    ProcessC --> Commit
    
    Commit --> Poll
```

## Consumer Code Example

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("group.id", "my-app-group");
props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

// Single consumer subscribes to multiple topics
consumer.subscribe(Arrays.asList("user-events", "order-events", "payment-events"));

while (true) {
    // Poll returns messages from ALL assigned partitions across ALL topics
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    
    for (ConsumerRecord<String, String> record) {
        String topic = record.topic();
        int partition = record.partition();
        long offset = record.offset();
        String key = record.key();
        String value = record.value();
        
        System.out.println("Received message from Topic: " + topic + 
                          ", Partition: " + partition + 
                          ", Offset: " + offset);
        
        // Process based on topic
        switch (topic) {
            case "user-events":
                processUserEvent(key, value);
                break;
            case "order-events":
                processOrderEvent(key, value);
                break;
            case "payment-events":
                processPaymentEvent(key, value);
                break;
        }
    }
    
    // Commit offsets for all processed messages from all topics
    consumer.commitSync();
}
```

## Message Processing Flow

```mermaid
sequenceDiagram
    participant C as Consumer
    participant K as Kafka Cluster
    participant App as Application Logic
    
    Note over C: Consumer polls for messages
    
    C->>K: poll() - Fetch from all assigned partitions
    K-->>C: ConsumerRecords (mixed topics)
    
    Note over C: Consumer receives messages from multiple topics
    
    loop For each message
        C->>C: Check record.topic()
        
        alt Topic: user-events
            C->>App: processUserEvent()
        else Topic: order-events
            C->>App: processOrderEvent()
        else Topic: payment-events
            C->>App: processPaymentEvent()
        end
        
        App-->>C: Processing complete
    end
    
    C->>K: commitSync() - Commit offsets for all topics
```

## Partition Assignment Examples

### Example 1: Consumer with Multiple Topic Partitions

```mermaid
graph LR
    subgraph "Consumer 1 Assignment"
        C1[Consumer 1]
    end
    
    subgraph "Assigned Partitions"
        TA0[Topic A, Partition 0]
        TA1[Topic A, Partition 1]
        TB0[Topic B, Partition 0]
        TC0[Topic C, Partition 0]
    end
    
    TA0 --> C1
    TA1 --> C1
    TB0 --> C1
    TC0 --> C1
    
    Note1[Consumer 1 reads from 4 partitions<br/>across 3 different topics]
```

### Example 2: Load Distribution Across Consumers

```mermaid
graph TB
    subgraph "Consumer Group (3 consumers)"
        C1[Consumer 1<br/>Topics: A, B, C<br/>Partitions: 4 total]
        C2[Consumer 2<br/>Topics: A, B, C<br/>Partitions: 3 total]
        C3[Consumer 3<br/>Topics: A, B, C<br/>Partitions: 2 total]
    end
    
    subgraph "Topic A (3 partitions)"
        A0[Partition 0] --> C1
        A1[Partition 1] --> C2
        A2[Partition 2] --> C3
    end
    
    subgraph "Topic B (2 partitions)"
        B0[Partition 0] --> C1
        B1[Partition 1] --> C2
    end
    
    subgraph "Topic C (4 partitions)"
        C0[Partition 0] --> C1
        C1_P[Partition 1] --> C1
        C2_P[Partition 2] --> C2
        C3_P[Partition 3] --> C3
    end
```

## Advanced Processing Patterns

### 1. Topic-Specific Processing with Shared State

```java
public class MultiTopicConsumer {
    private Map<String, Integer> userOrderCounts = new HashMap<>();
    private Map<String, BigDecimal> userPaymentTotals = new HashMap<>();
    
    public void processMessage(ConsumerRecord<String, String> record) {
        String topic = record.topic();
        String userId = extractUserId(record);
        
        switch (topic) {
            case "user-events":
                handleUserEvent(record, userId);
                break;
            case "order-events":
                handleOrderEvent(record, userId);
                break;
            case "payment-events":
                handlePaymentEvent(record, userId);
                break;
        }
        
        // Cross-topic analytics
        updateUserAnalytics(userId);
    }
    
    private void handleOrderEvent(ConsumerRecord<String, String> record, String userId) {
        // Process order
        userOrderCounts.merge(userId, 1, Integer::sum);
    }
    
    private void handlePaymentEvent(ConsumerRecord<String, String> record, String userId) {
        // Process payment
        BigDecimal amount = extractAmount(record);
        userPaymentTotals.merge(userId, amount, BigDecimal::add);
    }
    
    private void updateUserAnalytics(String userId) {
        // Correlate data across topics
        int orders = userOrderCounts.getOrDefault(userId, 0);
        BigDecimal total = userPaymentTotals.getOrDefault(userId, BigDecimal.ZERO);
        
        if (orders > 0) {
            BigDecimal avgOrderValue = total.divide(BigDecimal.valueOf(orders), 2, RoundingMode.HALF_UP);
            // Update analytics
        }
    }
}
```

### 2. Error Handling Per Topic

```java
public void processWithTopicSpecificErrorHandling(ConsumerRecord<String, String> record) {
    String topic = record.topic();
    
    try {
        switch (topic) {
            case "user-events":
                processUserEvent(record);
                break;
            case "order-events":
                processOrderEvent(record);
                break;
            case "payment-events":
                processPaymentEvent(record);
                break;
        }
    } catch (UserEventProcessingException e) {
        // Topic-specific error handling
        log.error("Failed to process user event: {}", e.getMessage());
        sendToDeadLetterQueue("user-events-dlq", record);
    } catch (OrderEventProcessingException e) {
        log.error("Failed to process order event: {}", e.getMessage());
        sendToDeadLetterQueue("order-events-dlq", record);
    } catch (PaymentEventProcessingException e) {
        log.error("Failed to process payment event: {}", e.getMessage());
        sendToDeadLetterQueue("payment-events-dlq", record);
    }
}
```

## Performance Considerations

### 1. Polling Strategy

```mermaid
graph TD
    Poll[Consumer.poll()] --> Check{Any Messages?}
    
    Check -->|Yes| Process[Process Messages<br/>from All Topics]
    Check -->|No| Wait[Wait for Next Poll]
    
    Process --> Batch{Process in Batch?}
    
    Batch -->|Yes| BatchProcess[Process All Messages<br/>from All Topics Together]
    Batch -->|No| IndividualProcess[Process Each Message<br/>Individually]
    
    BatchProcess --> Commit[Commit All Offsets]
    IndividualProcess --> Commit
    
    Commit --> Poll
    Wait --> Poll
```

### 2. Memory Management

```java
// Configure consumer for multiple topics
props.put("max.poll.records", 500); // Max messages per poll
props.put("fetch.min.bytes", 1);    // Wait for at least 1 byte
props.put("fetch.max.wait.ms", 500); // Max wait time
props.put("max.partition.fetch.bytes", 1048576); // Max bytes per partition
```

## Benefits of Single Consumer Multiple Topics

### 1. **Unified Processing Logic**
```mermaid
graph LR
    subgraph "Single Consumer"
        C[Consumer]
    end
    
    subgraph "Multiple Topics"
        T1[User Events]
        T2[Order Events]
        T3[Payment Events]
    end
    
    subgraph "Unified State"
        S[Shared State<br/>• User profiles<br/>• Session data<br/>• Analytics]
    end
    
    T1 --> C
    T2 --> C
    T3 --> C
    
    C --> S
```

### 2. **Cross-Topic Data Correlation**
- Process related events from different topics together
- Maintain consistency across multiple data streams
- Enable complex business logic that spans topics

### 3. **Simplified Resource Management**
- Single consumer instance
- Shared memory and processing resources
- Unified monitoring and logging

## Best Practices

### 1. **Topic Selection**
- Choose topics that have related processing logic
- Ensure similar message sizes and processing complexity
- Consider error handling requirements

### 2. **Partition Assignment**
- Monitor partition distribution across consumers
- Ensure balanced workload
- Plan for consumer scaling

### 3. **Error Handling**
- Implement topic-specific error handling
- Use dead letter queues per topic
- Monitor processing rates per topic

## Summary

**YES** - A single consumer within a consumer group can read from multiple topics simultaneously. This provides:

- **Flexibility**: Process related data from multiple streams in one consumer
- **Efficiency**: Single consumer instance for multiple topics
- **Correlation**: Cross-topic data processing and analytics
- **Simplicity**: Unified processing logic and resource management

The key is ensuring that the topics you process together have similar requirements and are logically related to your business use case.
