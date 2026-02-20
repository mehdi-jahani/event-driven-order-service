"""
Dependencies for API routes.
"""
from sqlalchemy.orm import Session

from app.db.database import get_db
from app.core.kafka_producer import get_kafka_producer, KafkaProducer
from app.core.redis_client import get_redis_client, RedisClient


def get_database() -> Session:
    """Dependency for database session."""
    return next(get_db())


def get_kafka() -> KafkaProducer:
    """Dependency for Kafka producer."""
    return get_kafka_producer()


def get_redis() -> RedisClient:
    """Dependency for Redis client."""
    return get_redis_client()
