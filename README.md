<div align="center">

# Product Event Pipeline

### Real-time event-driven microservice — Redis Streams · Elasticsearch · MongoDB

[![Java](https://img.shields.io/badge/Java-17+-ED8B00?style=flat-square&logo=openjdk&logoColor=white)](https://openjdk.org/)
[![Spring Boot](https://img.shields.io/badge/Spring_Boot-3.x-6DB33F?style=flat-square&logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Redis](https://img.shields.io/badge/Redis_Streams-FF4438?style=flat-square&logo=redis&logoColor=white)](https://redis.io/docs/data-types/streams/)
[![Elasticsearch](https://img.shields.io/badge/Elasticsearch-8.x-005571?style=flat-square&logo=elasticsearch&logoColor=white)](https://www.elastic.co/)
[![MongoDB](https://img.shields.io/badge/MongoDB-Reactive-47A248?style=flat-square&logo=mongodb&logoColor=white)](https://www.mongodb.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue?style=flat-square)](LICENSE)

</div>

---

## Overview

A production-grade, fully non-blocking microservice that demonstrates a complete **event-driven data pipeline**. Product mutations are persisted to MongoDB, published as typed events onto a Redis Stream, consumed reactively, and indexed into Elasticsearch — where 9 distinct query types are exposed through a clean REST API.

Every layer — from HTTP to database — runs on **Project Reactor** with zero blocking threads.

---

## Architecture

```
  ┌──────────────────────────────────────────────────┐
  │                  REST API (WebFlux)              │
  │        POST · PUT · DELETE  /api/products        │
  └──────────────────────┬───────────────────────────┘
                         │
                 ┌───────▼────────┐
                 │  ProductService│  ← Business logic
                 └───┬────────┬───┘
                     │        │
          ┌──────────▼─┐  ┌───▼────────────── ┐
          │  MongoDB   │  │  Redis Producer   │
          │  (persist) │  │  (publish event)  │
          └────────────┘  └───────┬───────────┘
                                  │
                          ┌───────▼──────────┐
                          │  product-stream  │  ← Redis Stream
                          └───────┬──────────┘
                                  │  Consumer Group
                          ┌───────▼──────────┐
                          │  Redis Consumer  │  ← Scheduled · ACK · DLQ
                          └───────┬──────────┘
                                  │
                          ┌───────▼──────────┐
                          │  Elasticsearch   │  ← Index / Delete
                          └───────┬──────────┘
                                  │
  ┌───────────────────────────────▼────────────────── ┐
  │              GET /api/search/*                    │
  │   match · term · range · wildcard · bool · ...    │
  └───────────────────────────────────────────────────┘
```

---

## Key Design Decisions

| Decision | Approach | Why |
|---|---|---|
| **Non-blocking I/O** | Spring WebFlux + Project Reactor | Handles high concurrency without thread-per-request overhead |
| **Event sourcing** | Redis Streams with Consumer Groups | At-least-once delivery, replay capability, natural audit log |
| **Fault tolerance** | Dead Letter Queue (`product-dlq`) | Failed events are captured for inspection and reprocessing |
| **Dual data models** | `Product` (Mongo) · `ProductDocument` (ES) | Each store optimized independently for its query patterns |
| **Field typing in ES** | `Text` for name · `Keyword` for category · `Double` for price | Enables full-text, exact-match, and range queries respectively |

---

## Tech Stack

| Concern | Technology |
|---|---|
| Language | Java 17 |
| Runtime | Spring Boot 3.x — WebFlux (Netty) |
| Persistence | MongoDB via `ReactiveMongoRepository` |
| Event Stream | Redis Streams via Lettuce (reactive) |
| Search | Elasticsearch 8.x via `ReactiveElasticsearchOperations` |
| Serialization | Jackson with type-safe event envelopes |
| API Docs | SpringDoc OpenAPI · Swagger UI |
| Observability | Spring Boot Actuator |
| Build | Maven |

---

## Project Structure

```
src/main/java/com/sheemab/RedisElasticSearch/
│
├── config/
│   └── RedisConfig.java                # Templates, serializers, consumer group bootstrap
│
├── controller/
│   ├── ProductController.java          # CRUD — persists to Mongo, fires Redis event
│   └── ElasticsearchController.java    # 9 search endpoints backed by ES query DSL
│
├── service/
│   ├── ProductService.java             # Orchestrates DB write + event publish
│   ├── ProductSearchService.java       # Converts domain Product → ES document
│   └── ElasticQueryService.java        # All 9 query type implementations
│
├── producer/
│   └── RedisProducer.java              # Serializes and appends events to stream / DLQ
│
├── consumer/
│   └── RedisConsumer.java              # Polls stream, processes events, ACKs or DLQs
│
├── model/
│   ├── Product.java                    # MongoDB @Document
│   └── ProductDocument.java           # Elasticsearch @Document with field mappings
│
├── repository/
│   ├── ProductRepository.java          # ReactiveMongoRepository<Product>
│   └── ProductSearchRepository.java   # ReactiveElasticsearchRepository<ProductDocument>
│
├── event/
│   └── ProductEvent.java              # Typed event envelope {EventType, Product}
│
├── dto/
│   └── ProductDto.java                # API request/response shape
│
├── enums/
│   └── EventType.java                 # CREATE | UPDATE | DELETE
│
└── exception/
    └── GlobalExceptionHandler.java    # RFC-7807 style error responses
```

---

## Getting Started

### Prerequisites

- Java 17+
- Docker & Docker Compose

### Infrastructure

Spin up MongoDB, Redis, and Elasticsearch with a single command:

```bash
docker-compose up -d
```

### Environment Variables

| Variable | Description | Default |
|---|---|---|
| `MONGOHOST` | MongoDB hostname | `localhost` |
| `MONGOPORT` | MongoDB port | `27017` |
| `DATABASE` | Database name | `productsdb` |
| `REDISHOST` | Redis hostname | `localhost` |
| `REDISPORT` | Redis port | `6379` |
| `ESPORT` | Elasticsearch endpoint | `localhost:9200` |

### Run

```bash
# Development
./mvnw spring-boot:run

# Production
./mvnw clean package -DskipTests
java -jar target/RedisElasticSearch-*.jar
```

---

## API Reference

### Product Management &nbsp;`/api/products`

| Method | Endpoint | Status | Description |
|---|---|---|---|
| `POST` | `/api/products` | `201` | Create product → persists to Mongo + publishes `CREATE` event |
| `PUT` | `/api/products/{id}` | `200` | Update product → persists to Mongo + publishes `UPDATE` event |
| `DELETE` | `/api/products/{id}` | `204` | Delete product → removes from Mongo + publishes `DELETE` event |

**Request body:**
```json
{
  "name": "Wireless Headphones",
  "price": 149.99,
  "category": "Electronics"
}
```

---

### Search &nbsp;`/api/search`

| Endpoint | Query Type | Params | Description |
|---|---|---|---|
| `GET /api/search/all` | Match All | — | Return every indexed document |
| `GET /api/search/match` | Match | `field`, `value` | Full-text search on one field |
| `GET /api/search/multi-match` | Multi-Match | `text`, `fields[]` | Full-text across multiple fields |
| `GET /api/search/term` | Term | `field`, `value` | Exact keyword match |
| `GET /api/search/range` | Range | `field`, `min`, `max` | Numeric bounds filter |
| `GET /api/search/wildcard` | Wildcard | `field`, `pattern` | Glob-style pattern (`wire*`, `head?hones`) |
| `GET /api/search/prefix` | Prefix | `field`, `prefix` | Starts-with match |
| `GET /api/search/exists` | Exists | `field` | Documents where field is present |
| `GET /api/search/bool` | Bool | `mustField`, `mustValue`, `shouldField`, `shouldValue` | Compound `must` + `should` + `filter` |

**Examples:**
```bash
GET /api/search/match?field=name&value=headphones
GET /api/search/range?field=price&min=50&max=200
GET /api/search/wildcard?field=name&pattern=wire*
GET /api/search/bool?mustField=name&mustValue=headphones&shouldField=category&shouldValue=Electronics
```

---

## Event Pipeline — Deep Dive

**Producer** — `RedisProducer` serializes a `ProductEvent` (a typed envelope containing an `EventType` enum and the full `Product` payload) to JSON via Jackson, then appends it to `product-stream` as a Redis Stream entry keyed under `"data"`.

**Consumer** — `RedisConsumer` runs on a 5-second `@Scheduled` poll, reading up to 10 messages per cycle from consumer group `product-group` / consumer `consumer-1`. Successful events are ACKed immediately. Any processing failure routes the raw event to `product-dlq` — the message is intentionally **not ACKed**, preserving it for redelivery.

**Indexing** — On `CREATE` or `UPDATE`, the consumer calls `ProductSearchService.indexProduct()`, mapping the domain `Product` → `ProductDocument` and upserting it into Elasticsearch. On `DELETE`, it calls `deleteById()`. Both paths are fully reactive.

---

## Data Models

**MongoDB — `Product`**
```java
@Document(collection = "products")
public class Product {
    @Id     private String id;
            private String name;
            private Double price;
            private String category;
}
```

**Elasticsearch — `ProductDocument`**
```java
@Document(indexName = "products")
public class ProductDocument {
    @Id                               private String id;
    @Field(type = FieldType.Text)     private String name;      // full-text search
    @Field(type = FieldType.Double)   private Double price;     // range queries
    @Field(type = FieldType.Keyword)  private String category;  // exact match
}
```

---

## Observability

| URL | Purpose |
|---|---|
| `http://localhost:8080/swagger-ui` | Interactive API explorer |
| `http://localhost:8080/api-docs` | OpenAPI 3.0 JSON spec |
| `http://localhost:8080/actuator/health` | Liveness + component health |
| `http://localhost:8080/actuator/metrics` | JVM, HTTP, and custom metrics |

---

## Configuration

```yaml
spring:
  data:
    mongodb:
      host: ${MONGOHOST}
      port: ${MONGOPORT}
      database: ${DATABASE}
    elasticsearch:
      client:
        reactive:
          endpoints: ${ESPORT}
  redis:
    host: ${REDISHOST}
    port: ${REDISPORT}

management:
  endpoints:
    web:
      exposure:
        include: "*"
  endpoint:
    health:
      show-details: always

springdoc:
  api-docs:
    path: /api-docs
  swagger-ui:
    path: /swagger-ui
    display-request-duration: true
```

---

## License

Distributed under the [MIT License](LICENSE).

---

<div align="center">
  <sub>Spring WebFlux &nbsp;·&nbsp; Redis Streams &nbsp;·&nbsp; MongoDB &nbsp;·&nbsp; Elasticsearch</sub>
</div>
