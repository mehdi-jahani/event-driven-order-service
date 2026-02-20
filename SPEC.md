# Portfolio Project 1: Event-Driven Order Processing Service

## Executive Summary
A scalable backend service for processing orders using an event-driven architecture: API for creating and viewing orders, publishing events to Kafka, a separate consumer service for updating inventory and sending notifications, using Redis for caching and distributed locking, and deployment with Docker and Kubernetes. Suitable for demonstrating skills in Python/Go, REST API, Kafka, PostgreSQL, Redis, and DevOps.

---

## 1. Objectives and Deliverables

| Deliverable | Description |
|-------------|-------------|
| Order API | REST API (Create order, Get order by ID, List orders with filters) with OpenAPI documentation |
| Kafka Producer | Publishing OrderCreated and OrderStatusChanged events to specified topics |
| Order Consumer | Separate service that reads from Kafka and updates inventory and simulates notifications |
| Database | PostgreSQL with tables orders, order_items, products (inventory); migrations using tools (e.g., Alembic or Flyway) |
| Cache and Lock | Redis for caching recent orders and distributed lock for inventory updates |
| Container and Orchestration | Dockerfile for each service; docker-compose for local execution; Kubernetes manifests (Deployment, Service) for API and Consumer |
| Infrastructure as Code | Terraform (optional) for creating Kafka and database resources in cloud or local setup scripts |
| CI/CD | Sample pipeline (GitHub Actions or GitLab CI) for build, test, and deploy |

---

## 2. Overall Architecture

```
[Client]
    |
    v
+------------------+
| Order API        |  REST; Store in DB; publish to Kafka
+--------+---------+
    |         |
    |         v
    |   +----------+
    |   | Kafka    |  topics: orders.created, orders.updated
    |   +-----+----+
    |         |
    v         v
+--------+  +------------------+
| Redis  |  | Order Consumer   |  consume -> update inventory, send notification
+--------+  +--------+---------+
    ^                |
    |                v
    |         +------------------+
    +---------| PostgreSQL       |  orders, order_items, products
              +------------------+
```

---

## 3. Technical Prerequisites

- **Language:** Python 3.11+ (FastAPI) or Go 1.21+
- **Database:** PostgreSQL 14+
- **Message Broker:** Apache Kafka 2.8+
- **Cache:** Redis 7+
- **Container:** Docker, Docker Compose
- **Orchestration:** Kubernetes (minikube/kind for local)
- **IaC:** Terraform (optional)

---

## 4. Suggested Project Structure

```
project-root/
├── README.md
├── docker-compose.yml
├── .github/
│   └── workflows/
│       └── ci.yml
├── api/                          # or order-service/
│   ├── Dockerfile
│   ├── requirements.txt          # or go.mod
│   ├── app/
│   │   ├── main.py
│   │   ├── config.py
│   │   ├── api/
│   │   │   ├── routes/
│   │   │   │   └── orders.py
│   │   │   └── deps.py
│   │   ├── core/
│   │   │   ├── kafka_producer.py
│   │   │   └── redis_client.py
│   │   ├── db/
│   │   │   ├── models.py
│   │   │   └── repository.py
│   │   └── schemas/
│   │       └── order.py
│   ├── migrations/               # Alembic
│   └── tests/
├── consumer/
│   ├── Dockerfile
│   ├── app/
│   │   ├── main.py
│   │   ├── handlers/
│   │   │   └── order_events.py
│   │   └── services/
│   │       └── inventory.py
│   └── tests/
├── k8s/
│   ├── api-deployment.yaml
│   ├── api-service.yaml
│   ├── consumer-deployment.yaml
│   └── configmap.yaml
└── terraform/                    # optional
    └── main.tf
```

---

## 5. API Specification

### 5.1 Endpoints
- `POST /orders` — Create order. Body: `{ "user_id": "uuid", "items": [ { "product_id": "uuid", "quantity": 2 } ] }`. Response: order with `id`, `status` (e.g. CREATED), `total`, `created_at`.
- `GET /orders/{order_id}` — Get order details. If cache exists in Redis, return from cache first.
- `GET /orders` — List orders with query params: `user_id`, `status`, `limit`, `offset`.

### 5.2 Business Rules
- Before saving order, check product inventory (from DB or inventory service). If insufficient, return 400 with appropriate message.
- After saving to DB, publish `OrderCreated` event with payload (order_id, user_id, items, total) to topic `orders.created`.
- Order status: CREATED -> PROCESSING -> COMPLETED or FAILED.

### 5.3 Documentation
- OpenAPI (Swagger) automatically via FastAPI or manually in Go; README should mention link to `/docs` or openapi.json file.

---

## 6. Data Model (PostgreSQL)

**Exact table schemas:**

**orders:**
- `id` (UUID PRIMARY KEY DEFAULT gen_random_uuid())
- `user_id` (UUID NOT NULL)
- `status` (VARCHAR(20) NOT NULL CHECK (status IN ('CREATED', 'PROCESSING', 'COMPLETED', 'FAILED')))
- `total` (DECIMAL(10,2) NOT NULL CHECK (total >= 0))
- `created_at` (TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)
- `updated_at` (TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)
- INDEX idx_user_id (user_id)
- INDEX idx_status (status)
- INDEX idx_created_at (created_at)

**order_items:**
- `id` (UUID PRIMARY KEY DEFAULT gen_random_uuid())
- `order_id` (UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE)
- `product_id` (UUID NOT NULL)
- `quantity` (INT NOT NULL CHECK (quantity > 0))
- `unit_price` (DECIMAL(10,2) NOT NULL CHECK (unit_price >= 0))
- INDEX idx_order_id (order_id)
- INDEX idx_product_id (product_id)

**products:**
- `id` (UUID PRIMARY KEY DEFAULT gen_random_uuid())
- `name` (VARCHAR(255) NOT NULL)
- `sku` (VARCHAR(100) UNIQUE NOT NULL)
- `stock_quantity` (INT NOT NULL CHECK (stock_quantity >= 0))
- `updated_at` (TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)
- INDEX idx_sku (sku)

**Migrations:** Using Alembic (Python) or Flyway (Java) or raw SQL migrations. Migration file must include CREATE TABLE and CREATE INDEX statements.

---

## 7. Kafka

- **Topics:**  
  - `orders.created` — Once per new order.  
  - `orders.updated` — On status change (optional).

**Exact JSON message format:**

**orders.created:**
```json
{
  "event_type": "OrderCreated",
  "order_id": "550e8400-e29b-41d4-a716-446655440000",
  "user_id": "660e8400-e29b-41d4-a716-446655440001",
  "items": [
    {"product_id": "770e8400-e29b-41d4-a716-446655440002", "quantity": 2, "unit_price": 19.99}
  ],
  "total": 39.98,
  "status": "CREATED",
  "timestamp": "2024-01-15T10:30:00Z"
}
```

**orders.updated (optional):**
```json
{
  "event_type": "OrderStatusChanged",
  "order_id": "550e8400-e29b-41d4-a716-446655440000",
  "old_status": "CREATED",
  "new_status": "PROCESSING",
  "timestamp": "2024-01-15T10:31:00Z"
}
```

**Consumer group:** `order-processor`  
**Idempotency:** Consumer must have a `processed_events` table (or use Redis set) to store processed `order_id`s to prevent reprocessing.

---

## 8. Order Consumer

- **Responsibilities:**
  - Read from `orders.created` (and `orders.updated` if exists).
  - Update inventory in `products` table (decrease stock_quantity for each item).
  - Use distributed lock (Redis) for concurrent product updates to prevent race conditions.
  - Log or call notification service (e.g., a mock function that only logs).
- **Error Handling:** On failure, retry with backoff; after N failures, send message to DLQ or log for manual review.

**Language:** Python (with `kafka-python` or `confluent-kafka`) or Go (with `confluent-kafka-go`)

**Consumer Algorithm:**
1. Connect to Kafka with consumer group `order-processor`
2. Read from topic `orders.created`
3. For each message:
   - Parse JSON
   - Check idempotency: if `order_id` exists in Redis set `processed:orders`, skip
   - For each item in `items`:
     - Attempt to acquire distributed lock: `lock:product:{product_id}` with TTL 30 seconds
     - If lock acquired:
       - Read `stock_quantity` from DB
       - Check: if `stock_quantity < quantity`, error and skip this order
       - Update: `UPDATE products SET stock_quantity = stock_quantity - {quantity} WHERE id = {product_id}`
       - Release lock
     - If lock not acquired, retry with backoff (max 3 times)
4. On success: add `order_id` to Redis set `processed:orders` with TTL 24 hours
5. Log or call mock notification service: `send_notification(order_id, "Order processed")`
6. Commit offset

**Retry and DLQ:**
- On error (e.g., DB error), retry with exponential backoff (1s, 2s, 4s)
- After 3 unsuccessful retries, send message to topic `orders.failed` (DLQ) or log with ERROR level

---

## 9. Redis

- **Cache:** Key `order:{order_id}` with TTL e.g., 5 minutes; value is order details (JSON or hash).
- **Lock:** Key `lock:product:{product_id}` with TTL for inventory updates in consumer.

---

## 10. Docker and Docker Compose

- **Services:** api, consumer, postgres, redis, zookeeper, kafka.
- **Dependencies:** api and consumer start after postgres and kafka are ready (healthcheck or depends_on).
- **Ports:** API on 8000, Postgres 5432, Redis 6379, Kafka 9092.

**Sample docker-compose.yml:**
```yaml
services:
  postgres:
    image: postgres:14
    environment:
      POSTGRES_DB: orders_db
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"

  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

  api:
    build: ./api
    ports:
      - "8000:8000"
    environment:
      DATABASE_URL: postgresql://postgres:postgres@postgres:5432/orders_db
      REDIS_URL: redis://redis:6379
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092
    depends_on:
      - postgres
      - redis
      - kafka

  consumer:
    build: ./consumer
    environment:
      DATABASE_URL: postgresql://postgres:postgres@postgres:5432/orders_db
      REDIS_URL: redis://redis:6379
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092
      KAFKA_CONSUMER_GROUP: order-processor
    depends_on:
      - postgres
      - redis
      - kafka

volumes:
  postgres_data:
```

**Commands:**
```bash
# Startup
docker compose up -d

# Create Kafka topics
docker compose exec kafka kafka-topics --create --topic orders.created --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# Test API
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -d '{"user_id": "660e8400-e29b-41d4-a716-446655440001", "items": [{"product_id": "770e8400-e29b-41d4-a716-446655440002", "quantity": 2}]}'

curl http://localhost:8000/orders/{order_id}
```

---

## 11. Kubernetes

- **Deployment for API:** One or more replicas; env from ConfigMap/Secret; readiness/liveness probes.
- **Deployment for Consumer:** Similar; env for Kafka bootstrap and DB.
- **Service:** ClusterIP or LoadBalancer for API; no need to expose consumer externally.
- **ConfigMap:** Kafka address, Redis, database connection string (without password). Secret for passwords.

Specify file names and resource types in the MD so the AI assistant can generate the manifests.

---

## 12. CI/CD

- **Stages:** Lint (ruff/black or golangci-lint), Unit tests, Build Docker image, (optional) Push to registry and Deploy to dev.
- **Sample file:** A workflow for GitHub Actions that runs on main branch.

---

## 13. Performance Optimization and Scalability

### 13.1 Database Optimization
- **Connection Pooling:** Use SQLAlchemy connection pool or pgBouncer for PostgreSQL
- **Query Optimization:**
  - Use prepared statements
  - Index optimization (covering indexes for frequent queries)
  - Query plan analysis and EXPLAIN ANALYZE
- **Read Replicas:** Use read replicas for GET /orders (load balancing)
- **Database Sharding:** If needed, sharding based on `user_id` or `order_id` hash

**Sample Connection Pool Config:**
```python
# SQLAlchemy
engine = create_engine(
    DATABASE_URL,
    pool_size=20,
    max_overflow=10,
    pool_pre_ping=True,
    pool_recycle=3600
)
```

### 13.2 Caching Strategy
- **Multi-Level Caching:**
  - L1: In-memory cache (for hot data)
  - L2: Redis (for distributed cache)
- **Cache Warming:** Pre-load popular orders on startup
- **Cache Invalidation:** TTL-based + event-based invalidation (on order update)

### 13.3 Kafka Optimization
- **Partitioning Strategy:** Partition based on `user_id` hash to ensure ordering per user
- **Batch Processing:** Consumer batch processing to reduce overhead
- **Compression:** Use compression (snappy or gzip) to reduce network overhead

### 13.4 API Performance
- **Rate Limiting:** Use slowapi or nginx rate limiting
- **Pagination:** Cursor-based pagination for GET /orders (better than offset-based)
- **Response Compression:** Gzip compression for responses
- **Async Processing:** Use async/await in FastAPI for I/O-bound operations

---

## 14. Monitoring and Observability

### 14.1 Metrics Collection
- **Prometheus Metrics:**
  - HTTP request duration (histogram)
  - Request count (counter)
  - Active connections (gauge)
  - Kafka consumer lag (gauge)
  - Database connection pool size (gauge)
  - Redis hit/miss ratio (counter)

**Sample Metrics:**
```python
from prometheus_client import Counter, Histogram, Gauge

http_requests_total = Counter('http_requests_total', 'Total HTTP requests', ['method', 'endpoint', 'status'])
http_request_duration = Histogram('http_request_duration_seconds', 'HTTP request duration')
kafka_consumer_lag = Gauge('kafka_consumer_lag', 'Kafka consumer lag', ['topic', 'partition'])
```

### 14.2 Distributed Tracing
- **OpenTelemetry:** Use OpenTelemetry for distributed tracing
- **Trace Context:** Propagate trace context from API -> Kafka -> Consumer
- **Span Attributes:** Add business context (order_id, user_id) to spans

**Sample Tracing:**
```python
from opentelemetry import trace
tracer = trace.get_tracer(__name__)

with tracer.start_as_current_span("create_order") as span:
    span.set_attribute("order.id", order_id)
    span.set_attribute("user.id", user_id)
    # ... create order logic
```

### 14.3 Structured Logging
- **JSON Logging:** Structured logging with correlation IDs
- **Log Levels:** Appropriate log levels (DEBUG, INFO, WARNING, ERROR)
- **Log Aggregation:** Send to ELK Stack or CloudWatch

**Sample Logging:**
```python
import structlog
logger = structlog.get_logger()
logger.info("order_created",
            order_id=order_id,
            user_id=user_id,
            total=total,
            correlation_id=correlation_id)
```

### 14.4 Health Checks and Readiness Probes
- **Health Endpoint:** `/health` for liveness probe
- **Readiness Endpoint:** `/ready` for readiness probe (check DB and Kafka connectivity)
- **Startup Probe:** For K8s startup probe

**Sample Health Check:**
```python
@app.get("/health")
async def health():
    return {"status": "healthy"}

@app.get("/ready")
async def readiness():
    # Check DB
    db_status = await check_db_connection()
    kafka_status = await check_kafka_connection()
    if db_status and kafka_status:
        return {"status": "ready"}
    return Response(status_code=503)
```

### 14.5 Alerting
- **Alert Rules:** Prometheus alert rules for:
  - High error rate (> 5%)
  - High latency (p95 > 1s)
  - Kafka consumer lag > 1000
  - Database connection pool exhaustion
- **Alert Channels:** Slack/PagerDuty integration

---

## 15. Security

### 15.1 Authentication and Authorization
- **JWT Authentication:** Use JWT tokens for API authentication
- **RBAC:** Role-based access control (e.g., admin vs regular user)
- **API Keys:** For service-to-service communication

**Sample Auth:**
```python
from fastapi.security import HTTPBearer
security = HTTPBearer()

@app.post("/orders")
async def create_order(order: OrderCreate, token: str = Depends(security)):
    user = verify_jwt_token(token)
    # ... create order
```

### 15.2 Input Validation and Sanitization
- **Pydantic Validation:** Use Pydantic models for input validation
- **SQL Injection Prevention:** Use parameterized queries
- **XSS Prevention:** Sanitize user inputs
- **Rate Limiting:** Prevent abuse

### 15.3 Encryption
- **TLS:** HTTPS for all API calls
- **Encryption at Rest:** Database encryption
- **Secrets Management:** Use AWS Secrets Manager or HashiCorp Vault

### 15.4 Security Headers
- **CORS:** Configure CORS policy
- **Security Headers:** CSP, X-Frame-Options, X-Content-Type-Options

---

## 16. Resilience and Fault Tolerance

### 16.1 Circuit Breaker
- **Circuit Breaker Pattern:** For external service calls (e.g., notification service)
- **Fallback:** Fallback mechanism on failure

**Sample Circuit Breaker:**
```python
from circuitbreaker import circuit

@circuit(failure_threshold=5, recovery_timeout=60)
async def send_notification(order_id: str):
    # ... send notification
```

### 16.2 Retry Strategy
- **Exponential Backoff:** For transient failures
- **Retry Limits:** Maximum retry attempts
- **Dead Letter Queue:** For messages that fail after max retries

### 16.3 Graceful Shutdown
- **Signal Handling:** Handle SIGTERM for graceful shutdown
- **Drain Connections:** Wait for in-flight requests to complete
- **Kafka Consumer:** Commit offsets before shutdown

### 16.4 Database Resilience
- **Transaction Management:** Proper transaction boundaries
- **Retry Logic:** Retry for deadlocks and transient errors
- **Connection Retry:** Retry connection on disconnect

---

## 17. Advanced Features

### 17.1 Event Sourcing (Optional)
- **Event Store:** Store all events (OrderCreated, OrderStatusChanged) in event store
- **Event Replay:** Ability to replay events to rebuild state

### 17.2 Saga Pattern
- **Distributed Transactions:** Use Saga pattern for distributed transactions
- **Compensation:** Compensation logic for rollback on failure

### 17.3 API Versioning
- **URL Versioning:** `/api/v1/orders`, `/api/v2/orders`
- **Header Versioning:** Use Accept header
- **Backward Compatibility:** Maintain backward compatibility

---

## 18. Delivery Checklist for AI Assistant

- [ ] Folder structure matches section 4.
- [ ] API with three endpoints and validation and connection to DB and Kafka.
- [ ] DB models and migrations.
- [ ] Kafka producer in API and topic definitions.
- [ ] Consumer with inventory updates and Redis lock and mock notification.
- [ ] Use Redis for caching in GET /orders/{id}.
- [ ] Dockerfile for api and consumer.
- [ ] docker-compose.yml with all services.
- [ ] K8s manifests for API and Consumer.
- [ ] One CI pipeline (e.g., GitHub Actions).
- [ ] README with execution and architecture.
- [ ] **Performance:** Connection pooling, query optimization, caching strategy, rate limiting
- [ ] **Monitoring:** Prometheus metrics, distributed tracing, structured logging, health checks
- [ ] **Security:** JWT authentication, input validation, encryption, secrets management
- [ ] **Resilience:** Circuit breaker, retry strategy, graceful shutdown, error handling

With these details, an AI assistant can implement the entire service operationally and ready for portfolio display, demonstrating the level of a Senior Software Engineer with 10+ years of experience.
