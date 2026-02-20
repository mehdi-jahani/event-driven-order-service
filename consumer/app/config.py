"""
Consumer service configuration.
"""
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # Database Configuration
    DATABASE_URL: str = "postgresql://postgres:postgres@localhost:5432/orders_db"
    
    # Redis Configuration
    REDIS_URL: str = "redis://localhost:6379"
    REDIS_LOCK_TTL: int = 30  # 30 seconds
    
    # Kafka Configuration
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_CONSUMER_GROUP: str = "order-processor"
    KAFKA_TOPIC_ORDERS_CREATED: str = "orders.created"
    KAFKA_TOPIC_ORDERS_UPDATED: str = "orders.updated"
    KAFKA_TOPIC_ORDERS_FAILED: str = "orders.failed"
    
    # Consumer Configuration
    MAX_RETRIES: int = 3
    RETRY_BACKOFF_BASE: float = 1.0  # Base seconds for exponential backoff
    
    # Logging
    LOG_LEVEL: str = "INFO"
    
    class Config:
        env_file = ".env"
        case_sensitive = True


settings = Settings()
