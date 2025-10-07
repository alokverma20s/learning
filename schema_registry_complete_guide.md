# Apache Kafka Schema Registry: Complete Guide

## Table of Contents
1. [What is Schema Registry?](#what-is-schema-registry)
2. [Schema Registry Architecture](#schema-registry-architecture)
3. [Schema Evolution](#schema-evolution)
4. [Schema Registry Workflows](#schema-registry-workflows)
5. [Configuration and Setup](#configuration-and-setup)
6. [API Reference](#api-reference)
7. [Best Practices](#best-practices)
8. [Troubleshooting](#troubleshooting)

---

## What is Schema Registry?

Schema Registry is a centralized service for storing and retrieving Avro, JSON Schema, and Protobuf schemas. It provides:

- **Schema Storage**: Centralized repository for all schemas
- **Schema Evolution**: Support for backward and forward compatible changes
- **Schema Validation**: Ensures data consistency across producers and consumers
- **Version Management**: Tracks schema versions and their relationships
- **Compatibility Checking**: Validates schema changes against compatibility rules

### Key Benefits

```mermaid
graph TB
    subgraph "Schema Registry Benefits"
        A[Data Consistency<br/>• Validates message format<br/>• Prevents schema mismatches]
        B[Schema Evolution<br/>• Backward compatibility<br/>• Forward compatibility<br/>• Breaking changes handling]
        C[Centralized Management<br/>• Single source of truth<br/>• Version control<br/>• Access control]
        D[Performance<br/>• Schema caching<br/>• Reduced payload size<br/>• Efficient serialization]
    end
```

---

## Schema Registry Architecture

### High-Level Architecture

```mermaid
graph TB
    subgraph "Schema Registry Cluster"
        SR1[Schema Registry 1<br/>Primary]
        SR2[Schema Registry 2<br/>Secondary]
        SR3[Schema Registry 3<br/>Secondary]
    end
    
    subgraph "Storage Layer"
        DB[(Backend Storage<br/>Kafka Topic or Database)]
    end
    
    subgraph "Client Applications"
        P1[Producer 1]
        P2[Producer 2]
        C1[Consumer 1]
        C2[Consumer 2]
    end
    
    subgraph "Schema Operations"
        Reg[Register Schema]
        Get[Get Schema]
        Val[Validate Schema]
        Evo[Schema Evolution]
    end
    
    P1 --> Reg
    P2 --> Reg
    C1 --> Get
    C2 --> Get
    
    Reg --> SR1
    Get --> SR1
    Val --> SR1
    Evo --> SR1
    
    SR1 --> DB
    SR2 --> DB
    SR3 --> DB
    
    SR1 -.-> SR2
    SR1 -.-> SR3
```

### Internal Architecture

```mermaid
graph TB
    subgraph "Schema Registry Internal Components"
        subgraph "API Layer"
            REST[REST API<br/>• Schema registration<br/>• Schema retrieval<br/>• Compatibility checks]
            Admin[Admin API<br/>• Subject management<br/>• Configuration]
        end
        
        subgraph "Core Services"
            Validator[Schema Validator<br/>• Format validation<br/>• Compatibility validation]
            Cache[Schema Cache<br/>• In-memory storage<br/>• Fast retrieval]
            Serializer[Schema Serializer<br/>• Avro/JSON/Protobuf<br/>• Binary encoding]
        end
        
        subgraph "Storage Layer"
            Topic[Kafka Topic<br/>_schemas]
            Config[Configuration<br/>• Compatibility rules<br/>• Subject settings]
        end
    end
    
    REST --> Validator
    Admin --> Validator
    Validator --> Cache
    Validator --> Serializer
    Cache --> Topic
    Serializer --> Topic
```

---

## Schema Evolution

### Evolution Types

```mermaid
graph TB
    subgraph "Schema Evolution Types"
        subgraph "Backward Compatible"
            BC[New schema can read<br/>data written with old schema<br/>✅ Add optional fields<br/>✅ Remove required fields<br/>❌ Add required fields<br/>❌ Remove optional fields]
        end
        
        subgraph "Forward Compatible"
            FC[Old schema can read<br/>data written with new schema<br/>✅ Add required fields<br/>✅ Remove optional fields<br/>❌ Add optional fields<br/>❌ Remove required fields]
        end
        
        subgraph "Full Compatible"
            FULL[Both backward and<br/>forward compatible<br/>✅ Add optional fields<br/>✅ Remove optional fields<br/>❌ Add required fields<br/>❌ Remove required fields]
        end
        
        subgraph "Breaking Change"
            BREAK[Incompatible changes<br/>❌ Change field types<br/>❌ Rename fields<br/>❌ Change field order<br/>❌ Add/remove required fields]
        end
    end
```

### Evolution Examples

#### Avro Schema Evolution

**Version 1: User Schema**
```json
{
  "type": "record",
  "name": "User",
  "namespace": "com.example",
  "fields": [
    {"name": "id", "type": "int"},
    {"name": "name", "type": "string"},
    {"name": "email", "type": "string"}
  ]
}
```

**Version 2: Backward Compatible (Add Optional Field)**
```json
{
  "type": "record",
  "name": "User",
  "namespace": "com.example",
  "fields": [
    {"name": "id", "type": "int"},
    {"name": "name", "type": "string"},
    {"name": "email", "type": "string"},
    {"name": "phone", "type": ["null", "string"], "default": null}
  ]
}
```

**Version 3: Forward Compatible (Add Required Field)**
```json
{
  "type": "record",
  "name": "User",
  "namespace": "com.example",
  "fields": [
    {"name": "id", "type": "int"},
    {"name": "name", "type": "string"},
    {"name": "email", "type": "string"},
    {"name": "phone", "type": ["null", "string"], "default": null},
    {"name": "created_at", "type": "long"}
  ]
}
```

---

## Schema Registry Workflows

### 1. Schema Registration Workflow

```mermaid
sequenceDiagram
    participant P as Producer
    participant SR as Schema Registry
    participant K as Kafka Topic
    participant DB as Storage
    
    Note over P,DB: Schema Registration Process
    
    P->>SR: POST /subjects/{subject}/versions
    Note right of P: Send schema definition
    
    SR->>SR: Validate schema format
    SR->>SR: Check compatibility rules
    
    alt Schema is compatible
        SR->>DB: Store schema with new version
        DB-->>SR: Schema stored successfully
        SR-->>P: Return schema ID and version
        P->>K: Send message with schema ID
    else Schema is incompatible
        SR-->>P: Return compatibility error
        Note over P: Handle error or update schema
    end
```

### 2. Schema Retrieval Workflow

```mermaid
sequenceDiagram
    participant C as Consumer
    participant K as Kafka
    participant SR as Schema Registry
    participant Cache as Schema Cache
    participant DB as Storage
    
    Note over C,DB: Schema Retrieval Process
    
    C->>K: Consume message with schema ID
    C->>SR: GET /schemas/ids/{id}
    
    SR->>Cache: Check cache for schema
    
    alt Schema in cache
        Cache-->>SR: Return cached schema
    else Schema not in cache
        SR->>DB: Fetch schema from storage
        DB-->>SR: Return schema definition
        SR->>Cache: Store in cache
    end
    
    SR-->>C: Return schema definition
    C->>C: Deserialize message using schema
```

### 3. Schema Evolution Workflow

```mermaid
flowchart TD
    Start([New Schema Version]) --> Validate[Validate Schema Format]
    
    Validate --> Check{Valid Format?}
    Check -->|No| Error[Return Format Error]
    Check -->|Yes| Compat[Check Compatibility]
    
    Compat --> CompatCheck{Compatible with<br/>Previous Version?}
    
    CompatCheck -->|Yes| Store[Store New Version]
    CompatCheck -->|No| Policy{Compatibility<br/>Policy?}
    
    Policy -->|NONE| Store
    Policy -->|BACKWARD| BackwardCheck{Backward<br/>Compatible?}
    Policy -->|FORWARD| ForwardCheck{Forward<br/>Compatible?}
    Policy -->|FULL| FullCheck{Full<br/>Compatible?}
    
    BackwardCheck -->|Yes| Store
    BackwardCheck -->|No| Reject[Reject Schema]
    
    ForwardCheck -->|Yes| Store
    ForwardCheck -->|No| Reject
    
    FullCheck -->|Yes| Store
    FullCheck -->|No| Reject
    
    Store --> Success[Schema Registered Successfully]
    Reject --> Error
    Error --> End([End])
    Success --> End
```

### 4. Producer-Schema Registry Integration

```mermaid
sequenceDiagram
    participant App as Application
    participant P as Producer
    participant SR as Schema Registry
    participant K as Kafka
    
    Note over App,K: Producer with Schema Registry
    
    App->>P: Create message object
    P->>SR: Get schema by subject/version
    SR-->>P: Return schema definition
    
    P->>P: Serialize message with schema
    P->>K: Send message (schema ID + data)
    
    Note over K: Message stored with schema ID
    
    alt Schema not found
        P->>SR: Register new schema
        SR-->>P: Return schema ID
        P->>K: Retry send with schema ID
    end
```

### 5. Consumer-Schema Registry Integration

```mermaid
sequenceDiagram
    participant App as Application
    participant C as Consumer
    participant SR as Schema Registry
    participant K as Kafka
    
    Note over App,K: Consumer with Schema Registry
    
    C->>K: Poll for messages
    K-->>C: Return messages with schema IDs
    
    loop For each message
        C->>SR: Get schema by ID
        SR-->>C: Return schema definition
        
        C->>C: Deserialize message using schema
        C->>App: Pass deserialized object
        App->>App: Process business logic
    end
    
    C->>K: Commit offsets
```

---

## Configuration and Setup

### Schema Registry Configuration

```properties
# Schema Registry Configuration
listeners=http://0.0.0.0:8081
kafkastore.bootstrap.servers=PLAINTEXT://localhost:9092
kafkastore.topic=_schemas
kafkastore.connection.url=localhost:2181
kafkastore.connection.url=localhost:2181

# Schema Registry specific settings
schema.registry.url=http://localhost:8081
compatibility.level=BACKWARD
schema.registry.inter.instance.protocol=http

# Security settings
ssl.keystore.location=/path/to/keystore
ssl.keystore.password=password
ssl.key.password=password
ssl.truststore.location=/path/to/truststore
ssl.truststore.password=password

# Performance settings
schema.registry.cache.size=1000
schema.registry.cache.expiry.secs=3600
```

### Producer Configuration with Schema Registry

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "io.confluent.kafka.serializers.KafkaAvroSerializer");
props.put("schema.registry.url", "http://localhost:8081");

// Schema Registry specific properties
props.put("auto.register.schemas", "true");
props.put("use.latest.version", "false");
props.put("normalize.schemas", "true");

KafkaProducer<String, GenericRecord> producer = new KafkaProducer<>(props);
```

### Consumer Configuration with Schema Registry

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("value.deserializer", "io.confluent.kafka.serializers.KafkaAvroDeserializer");
props.put("schema.registry.url", "http://localhost:8081");

// Schema Registry specific properties
props.put("specific.avro.reader", "true");
props.put("use.latest.version", "true");
props.put("auto.register.schemas", "false");

KafkaConsumer<String, User> consumer = new KafkaConsumer<>(props);
```

---

## API Reference

### Core REST API Endpoints

#### 1. Register Schema
```http
POST /subjects/{subject}/versions
Content-Type: application/vnd.schemaregistry.v1+json

{
  "schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}"
}
```

**Response:**
```json
{
  "id": 1,
  "version": 1,
  "schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}"
}
```

#### 2. Get Schema by ID
```http
GET /schemas/ids/{id}
```

**Response:**
```json
{
  "schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}"
}
```

#### 3. Get Schema by Subject and Version
```http
GET /subjects/{subject}/versions/{version}
```

**Response:**
```json
{
  "subject": "user-value",
  "version": 1,
  "id": 1,
  "schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}"
}
```

#### 4. Check Compatibility
```http
POST /compatibility/subjects/{subject}/versions/{version}
Content-Type: application/vnd.schemaregistry.v1+json

{
  "schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"name\",\"type\":\"string\"}]}"
}
```

**Response:**
```json
{
  "is_compatible": true
}
```

#### 5. List All Subjects
```http
GET /subjects
```

**Response:**
```json
[
  "user-value",
  "order-value",
  "payment-value"
}
```

### Subject Naming Conventions

```mermaid
graph TB
    subgraph "Subject Naming Patterns"
        A[Topic-Key<br/>user-key<br/>order-key]
        B[Topic-Value<br/>user-value<br/>order-value]
        C[Topic-{MessageType}<br/>user-avro<br/>order-json]
    end
    
    subgraph "Naming Best Practices"
        D[Use lowercase<br/>• user-value<br/>• order-value]
        E[Use hyphens<br/>• user-events-value<br/>• order-events-value]
        F[Be descriptive<br/>• user-profile-value<br/>• order-status-value]
    end
```

---

## Best Practices

### 1. Schema Design

```mermaid
graph TB
    subgraph "Schema Design Principles"
        A[Use Optional Fields<br/>• Default values<br/>• Backward compatibility]
        B[Consistent Naming<br/>• camelCase for fields<br/>• Descriptive names]
        C[Version Management<br/>• Semantic versioning<br/>• Clear evolution path]
        D[Documentation<br/>• Field descriptions<br/>• Usage examples]
    end
```

### 2. Compatibility Strategy

```java
// Good: Backward compatible evolution
// Version 1
{
  "name": "User",
  "fields": [
    {"name": "id", "type": "int"},
    {"name": "name", "type": "string"}
  ]
}

// Version 2 - Add optional field
{
  "name": "User", 
  "fields": [
    {"name": "id", "type": "int"},
    {"name": "name", "type": "string"},
    {"name": "email", "type": ["null", "string"], "default": null}
  ]
}
```

### 3. Error Handling

```java
public class SchemaRegistryClient {
    
    public void registerSchema(String subject, String schema) {
        try {
            SchemaRegistryClient client = new CachedSchemaRegistryClient(
                schemaRegistryUrl, 1000);
            
            int schemaId = client.register(subject, new AvroSchema(schema));
            logger.info("Schema registered with ID: {}", schemaId);
            
        } catch (SchemaRegistryException e) {
            if (e.getErrorCode() == 40901) { // Schema already exists
                logger.info("Schema already exists for subject: {}", subject);
            } else {
                logger.error("Failed to register schema", e);
                throw new RuntimeException("Schema registration failed", e);
            }
        }
    }
    
    public String getSchema(int schemaId) {
        try {
            SchemaRegistryClient client = new CachedSchemaRegistryClient(
                schemaRegistryUrl, 1000);
            
            return client.getByID(schemaId).toString();
            
        } catch (SchemaRegistryException e) {
            logger.error("Failed to get schema with ID: {}", schemaId, e);
            throw new RuntimeException("Schema retrieval failed", e);
        }
    }
}
```

### 4. Performance Optimization

```java
// Use schema caching
Properties props = new Properties();
props.put("schema.registry.url", "http://localhost:8081");
props.put("schema.registry.cache.size", 1000);
props.put("schema.registry.cache.expiry.secs", 3600);

// Use connection pooling
props.put("schema.registry.max.connections", 10);
props.put("schema.registry.connection.timeout.ms", 30000);
```

---

## Troubleshooting

### Common Issues and Solutions

| Issue | Symptoms | Solution |
|-------|----------|----------|
| **Schema Not Found** | `Schema not found` error | Check schema ID, register schema first |
| **Compatibility Error** | `Incompatible schema` error | Review compatibility rules, update schema |
| **Connection Timeout** | `Connection timeout` error | Check network, increase timeout values |
| **Serialization Error** | `Serialization failed` error | Verify schema matches data structure |
| **Cache Miss** | Slow schema retrieval | Increase cache size, check cache expiry |

### Monitoring and Metrics

```mermaid
graph TB
    subgraph "Key Metrics to Monitor"
        A[Schema Registry Metrics<br/>• Request rate<br/>• Response time<br/>• Error rate]
        B[Schema Metrics<br/>• Schema count<br/>• Version count<br/>• Compatibility checks]
        C[Cache Metrics<br/>• Hit rate<br/>• Miss rate<br/>• Eviction rate]
        D[Storage Metrics<br/>• Topic size<br/>• Replication lag<br/>• Disk usage]
    end
```

### Health Checks

```bash
# Check Schema Registry health
curl -X GET http://localhost:8081/subjects

# Check specific schema
curl -X GET http://localhost:8081/schemas/ids/1

# Test compatibility
curl -X POST http://localhost:8081/compatibility/subjects/user-value/versions/latest \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}"}'
```

### Logging Configuration

```properties
# Schema Registry logging
log4j.logger.io.confluent.kafka.schemaregistry=INFO
log4j.logger.io.confluent.kafka.serializers=INFO

# Producer/Consumer logging
log4j.logger.org.apache.kafka.clients.producer=INFO
log4j.logger.org.apache.kafka.clients.consumer=INFO
```

---

## Summary

Schema Registry provides:

1. **Centralized Schema Management**: Single source of truth for all schemas
2. **Schema Evolution**: Support for backward and forward compatible changes
3. **Data Validation**: Ensures message format consistency
4. **Performance Optimization**: Schema caching and efficient serialization
5. **Version Control**: Track schema changes over time

### Key Takeaways:

- Use appropriate compatibility levels (BACKWARD, FORWARD, FULL, NONE)
- Design schemas with evolution in mind
- Implement proper error handling and monitoring
- Cache schemas for better performance
- Follow naming conventions for subjects
- Monitor schema registry health and metrics

Schema Registry is essential for maintaining data quality and enabling schema evolution in Kafka-based streaming applications.
