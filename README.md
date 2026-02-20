# Event-Driven Order Processing Service

A scalable, production-ready backend service for processing orders using an event-driven architecture. This service demonstrates expertise in Python/FastAPI, REST APIs, Apache Kafka, PostgreSQL, Redis, Docker, Kubernetes, and DevOps practices.

## Overview

This service provides:
- REST API for creating and retrieving orders
- Event-driven architecture with Kafka for order processing
- Inventory management with distributed locking
- Caching layer with Redis
- Full containerization with Docker and Kubernetes
- Comprehensive monitoring and observability

## Architecture

```
[Client]
    |
    v
+------------------+
| Order API        |  REST; Store in DB; Publish to Kafka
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

## Prerequisites

- Python 3.11+
- Docker and Docker Compose
- PostgreSQL 14+
- Apache Kafka 2.8+
- Redis 7+
- Kubernetes (minikube/kind for local development)

## Quick Start

### Using Docker Compose

1. Clone the repository:
```bash
git clone <repository-url>
cd 01-event-driven-order-service
```

2. Start all services:
```bash
docker-compose up -d
```

3. Create Kafka topics:
```bash
docker-compose exec kafka kafka-topics --create --topic orders.created --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker-compose exec kafka kafka-topics --create --topic orders.updated --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

4. Run database migrations:
```bash
docker-compose exec api alembic upgrade head
```

5. Seed sample products:
```bash
docker-compose exec api python scripts/seed_products.py
```

6. Test the API:
```bash
# Create an order
curl -X POST http://localhost:8000/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "660e8400-e29b-41d4-a716-446655440001",
    "items": [
      {"product_id": "770e8400-e29b-41d4-a716-446655440002", "quantity": 2}
    ]
  }'

# Get order by ID
curl http://localhost:8000/api/v1/orders/{order_id}

# List orders
curl "http://localhost:8000/api/v1/orders?user_id=660e8400-e29b-41d4-a716-446655440001&limit=10"
```

### Local Development

1. Install dependencies:
```bash
cd api
pip install -r requirements.txt
```

2. Set up environment variables:
```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/orders_db
export REDIS_URL=redis://localhost:6379
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

3. Run migrations:
```bash
alembic upgrade head
```

4. Start the API:
```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

5. Start the consumer (in a separate terminal):
```bash
cd consumer
python -m app.main
```

## Project Structure

```
project-root/
├── README.md
├── docker-compose.yml
├── .github/
│   └── workflows/
│       └── ci.yml
├── api/                          # Order API service
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── alembic.ini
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
│   ├── migrations/               # Alembic migrations
│   ├── scripts/
│   │   └── seed_products.py
│   └── tests/
├── consumer/
│   ├── Dockerfile
│   ├── requirements.txt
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
└── terraform/                    # Optional
    └── main.tf
```

## API Documentation

Once the service is running, access the interactive API documentation at:
- Swagger UI: http://localhost:8000/docs
- ReDoc: http://localhost:8000/redoc
- OpenAPI JSON: http://localhost:8000/openapi.json

### Endpoints

#### POST /api/v1/orders
Create a new order.

**Request Body:**
```json
{
  "user_id": "660e8400-e29b-41d4-a716-446655440001",
  "items": [
    {
      "product_id": "770e8400-e29b-41d4-a716-446655440002",
      "quantity": 2
    }
  ]
}
```

**Response:**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "user_id": "660e8400-e29b-41d4-a716-446655440001",
  "status": "CREATED",
  "total": 39.98,
  "items": [
    {
      "product_id": "770e8400-e29b-41d4-a716-446655440002",
      "quantity": 2,
      "unit_price": 19.99
    }
  ],
  "created_at": "2024-01-15T10:30:00Z"
}
```

#### GET /api/v1/orders/{order_id}
Get order details by ID. Results are cached in Redis for 5 minutes.

#### GET /api/v1/orders
List orders with optional filters:
- `user_id`: Filter by user ID
- `status`: Filter by order status (CREATED, PROCESSING, COMPLETED, FAILED)
- `limit`: Number of results (default: 10, max: 100)
- `offset`: Pagination offset (default: 0)

## Configuration

Configuration is managed through environment variables:

### API Service
- `DATABASE_URL`: PostgreSQL connection string
- `REDIS_URL`: Redis connection string
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker addresses (comma-separated)
- `LOG_LEVEL`: Logging level (DEBUG, INFO, WARNING, ERROR)
- `API_PORT`: API server port (default: 8000)

### Consumer Service
- `DATABASE_URL`: PostgreSQL connection string
- `REDIS_URL`: Redis connection string
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker addresses
- `KAFKA_CONSUMER_GROUP`: Consumer group name (default: order-processor)
- `DLQ_TOPIC`: Dead letter queue topic (default: orders.failed)

## Testing

Run tests:
```bash
# API tests
cd api
pytest tests/ -v

# Consumer tests
cd consumer
pytest tests/ -v

# Integration tests
pytest tests/integration/ -v
```

## Monitoring and Observability

### Health Checks
- Health endpoint: `GET /health`
- Readiness endpoint: `GET /ready`

### Metrics
Prometheus metrics are exposed at `/metrics`:
- `http_requests_total`: Total HTTP requests by method, endpoint, and status
- `http_request_duration_seconds`: HTTP request duration histogram
- `kafka_producer_messages_total`: Total messages published to Kafka
- `kafka_consumer_messages_total`: Total messages consumed from Kafka
- `redis_cache_hits_total`: Redis cache hits
- `redis_cache_misses_total`: Redis cache misses

### Logging
Structured JSON logging with correlation IDs for distributed tracing.

## Performance Optimization

- **Connection Pooling**: SQLAlchemy connection pool configured for optimal performance
- **Query Optimization**: Indexes on frequently queried columns
- **Caching**: Multi-level caching strategy with Redis
- **Kafka Partitioning**: Orders partitioned by user_id hash for ordering guarantees
- **Rate Limiting**: API rate limiting to prevent abuse

## Security

- **Authentication**: JWT-based authentication (configured via middleware)
- **Input Validation**: Pydantic models for request validation
- **SQL Injection Prevention**: Parameterized queries
- **Secrets Management**: Environment variables for sensitive data

## Deployment

### Kubernetes

Deploy to Kubernetes:
```bash
kubectl apply -f k8s/
```

### CI/CD

The project includes a GitHub Actions workflow for:
- Linting (ruff, black)
- Unit tests
- Integration tests
- Docker image build
- Deployment to staging (optional)

## Troubleshooting

### Common Issues

1. **Kafka connection errors**: Ensure Kafka is running and accessible
2. **Database connection errors**: Check DATABASE_URL and PostgreSQL is running
3. **Redis connection errors**: Verify Redis is running and REDIS_URL is correct
4. **Consumer not processing**: Check consumer logs and Kafka topic configuration

## License

MIT License

## Author

**Mehdi Jahani**
