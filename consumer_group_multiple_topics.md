# Consumer Groups Reading Multiple Topics

## Answer: YES - Consumer Groups Can Read Multiple Topics

A single consumer group can subscribe to and read from multiple topics at the same time. This is a common and powerful pattern in Kafka applications.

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
        C1[Consumer 1]
        C2[Consumer 2]
        C3[Consumer 3]
    end
    
    C1 --> TA0
    C1 --> TB0
    C1 --> TC0
    
    C2 --> TA1
    C2 --> TB1
    C2 --> TC1
    
    C3 --> TA2
    C3 --> TC2
    C3 --> TC3
```

## Partition Assignment Strategy

```mermaid
flowchart TD
    Start([Consumer Group Starts]) --> Subscribe[Subscribe to Multiple Topics<br/>• Topic A<br/>• Topic B<br/>• Topic C]
    
    Subscribe --> Rebalance[Group Rebalancing]
    
    Rebalance --> Strategy{Assignment Strategy}
    
    Strategy -->|Range| RangeAssign[Range Assignment<br/>Assign consecutive partitions<br/>to each consumer]
    Strategy -->|Round Robin| RoundRobin[Round Robin Assignment<br/>Distribute partitions evenly<br/>across consumers]
    Strategy -->|Sticky| StickyAssign[Sticky Assignment<br/>Minimize partition movement<br/>during rebalancing]
    
    RangeAssign --> Assign[Assign Partitions to Consumers]
    RoundRobin --> Assign
    StickyAssign --> Assign
    
    Assign --> Process[Consumers Process Messages<br/>from All Assigned Partitions]
```

## Example: Consumer Group with Multiple Topics

### Consumer Code Example (Java)

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("group.id", "my-app-group");
props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

// Subscribe to multiple topics
consumer.subscribe(Arrays.asList("user-events", "order-events", "payment-events"));

while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    
    for (ConsumerRecord<String, String> record) {
        String topic = record.topic();
        String key = record.key();
        String value = record.value();
        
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
}
```

## Partition Distribution Scenarios

### Scenario 1: Equal Number of Consumers and Total Partitions

```mermaid
graph LR
    subgraph "Topics"
        T1[Topic A: 2 partitions]
        T2[Topic B: 2 partitions]
        T3[Topic C: 2 partitions]
    end
    
    subgraph "Consumer Group (2 consumers)"
        C1[Consumer 1]
        C2[Consumer 2]
    end
    
    T1 --> C1
    T2 --> C1
    T3 --> C1
    
    T1 --> C2
    T2 --> C2
    T3 --> C2
    
    Note1[Consumer 1: 3 partitions<br/>Consumer 2: 3 partitions]
```

### Scenario 2: More Partitions Than Consumers

```mermaid
graph LR
    subgraph "Topics (9 total partitions)"
        T1[Topic A: 3 partitions]
        T2[Topic B: 3 partitions]
        T3[Topic C: 3 partitions]
    end
    
    subgraph "Consumer Group (2 consumers)"
        C1[Consumer 1]
        C2[Consumer 2]
    end
    
    T1 --> C1
    T2 --> C1
    T3 --> C1
    
    T1 --> C2
    T2 --> C2
    T3 --> C2
    
    Note2[Consumer 1: 4-5 partitions<br/>Consumer 2: 4-5 partitions<br/>Load balancing across consumers]
```

### Scenario 3: More Consumers Than Partitions

```mermaid
graph LR
    subgraph "Topics (4 total partitions)"
        T1[Topic A: 2 partitions]
        T2[Topic B: 2 partitions]
    end
    
    subgraph "Consumer Group (6 consumers)"
        C1[Consumer 1]
        C2[Consumer 2]
        C3[Consumer 3]
        C4[Consumer 4]
        C5[Consumer 5]
        C6[Consumer 6]
    end
    
    T1 --> C1
    T1 --> C2
    T2 --> C3
    T2 --> C4
    
    Note3[Consumer 1-4: Active (1 partition each)<br/>Consumer 5-6: Idle<br/>Only 4 consumers will be active]
```

## Consumer Group Coordination with Multiple Topics

```mermaid
sequenceDiagram
    participant C1 as Consumer 1
    participant C2 as Consumer 2
    participant C3 as Consumer 3
    participant GC as Group Coordinator
    participant K as Kafka Cluster
    
    Note over C1,C3: Consumer Group: my-app-group
    
    C1->>GC: Join Group (subscribe to topics A, B, C)
    C2->>GC: Join Group (subscribe to topics A, B, C)
    C3->>GC: Join Group (subscribe to topics A, B, C)
    
    GC->>K: Get Topic Metadata
    K-->>GC: Topic A: 3 partitions<br/>Topic B: 2 partitions<br/>Topic C: 4 partitions
    
    GC->>C1: Assign: A-0, B-0, C-0, C-1
    GC->>C2: Assign: A-1, B-1, C-2
    GC->>C3: Assign: A-2, C-3
    
    Note over C1,C3: Consumers start processing from assigned partitions
    
    C1->>K: Poll Topic A, Partition 0
    C1->>K: Poll Topic B, Partition 0
    C1->>K: Poll Topic C, Partition 0
    C1->>K: Poll Topic C, Partition 1
    
    C2->>K: Poll Topic A, Partition 1
    C2->>K: Poll Topic B, Partition 1
    C2->>K: Poll Topic C, Partition 2
    
    C3->>K: Poll Topic A, Partition 2
    C3->>K: Poll Topic C, Partition 3
```

## Key Benefits of Multiple Topic Consumption

### 1. **Unified Processing Logic**
```mermaid
graph TD
    subgraph "Single Consumer Group"
        C[Consumer]
    end
    
    subgraph "Multiple Topics"
        T1[User Events]
        T2[Order Events]
        T3[Payment Events]
    end
    
    subgraph "Unified Processing"
        P[Business Logic<br/>• Data correlation<br/>• Cross-topic analytics<br/>• Unified state management]
    end
    
    T1 --> C
    T2 --> C
    T3 --> C
    
    C --> P
```

### 2. **Simplified Architecture**
- Single consumer group instead of multiple groups
- Unified monitoring and management
- Shared configuration and resources

### 3. **Cross-Topic Data Correlation**
- Process related events from different topics together
- Maintain consistency across multiple data streams
- Enable complex business logic that spans topics

## Best Practices

### 1. **Topic Selection Strategy**
```mermaid
flowchart TD
    Select[Select Topics for Consumer Group]
    
    Select --> Related{Are Topics Related?}
    Related -->|Yes| Good[Good Choice<br/>• Similar processing logic<br/>• Related business domain<br/>• Shared data models]
    
    Related -->|No| Consider[Consider Separate Groups<br/>• Different processing needs<br/>• Independent scaling<br/>• Different error handling]
    
    Good --> Process[Process Together]
    Consider --> Separate[Use Separate Groups]
```

### 2. **Partition Assignment Considerations**
- **Load Balancing**: Ensure even distribution of partitions
- **Consumer Capacity**: Match consumer count to processing needs
- **Topic Growth**: Plan for future partition additions

### 3. **Error Handling**
```java
// Handle errors per topic
for (ConsumerRecord<String, String> record : records) {
    try {
        switch (record.topic()) {
            case "user-events":
                processUserEvent(record);
                break;
            case "order-events":
                processOrderEvent(record);
                break;
        }
    } catch (Exception e) {
        // Topic-specific error handling
        handleError(record.topic(), record, e);
    }
}
```

## Summary

**YES** - Consumer groups can absolutely read from multiple topics simultaneously. This capability provides:

- **Flexibility**: Process related data from multiple streams
- **Efficiency**: Single consumer group for related topics
- **Scalability**: Distribute partitions across consumers
- **Simplicity**: Unified processing logic and management

The key is to ensure that the topics you group together have similar processing requirements and are logically related to your business use case.
