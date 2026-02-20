"""
Redis client for consumer service.
"""
import logging
import redis
from redis.lock import Lock

from app.config import settings

logger = logging.getLogger(__name__)


class RedisClient:
    """Redis client wrapper."""
    
    def __init__(self):
        """Initialize Redis client."""
        self.client = redis.from_url(
            settings.REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
            retry_on_timeout=True
        )
        try:
            self.client.ping()
            logger.info("Redis connection established")
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise
    
    def acquire_lock(self, resource_id: str, ttl: int = None) -> Lock:
        """
        Acquire distributed lock.
        
        Args:
            resource_id: Resource identifier
            ttl: Lock time to live in seconds
            
        Returns:
            Lock object or None
        """
        try:
            lock_key = f"lock:product:{resource_id}"
            ttl = ttl or settings.REDIS_LOCK_TTL
            lock = self.client.lock(lock_key, timeout=ttl, sleep=0.1)
            return lock
        except Exception as e:
            logger.error(f"Error creating lock: {e}")
            return None
    
    def mark_order_processed(self, order_id: str, ttl: int = 86400):
        """
        Mark order as processed (for idempotency).
        
        Args:
            order_id: Order UUID string
            ttl: Time to live in seconds (default 24 hours)
        """
        try:
            key = "processed:orders"
            self.client.sadd(key, order_id)
            self.client.expire(key, ttl)
            logger.debug(f"Marked order {order_id} as processed")
        except Exception as e:
            logger.error(f"Error marking order as processed: {e}")
    
    def is_order_processed(self, order_id: str) -> bool:
        """
        Check if order has been processed.
        
        Args:
            order_id: Order UUID string
            
        Returns:
            True if processed, False otherwise
        """
        try:
            key = "processed:orders"
            return self.client.sismember(key, order_id)
        except Exception as e:
            logger.error(f"Error checking if order is processed: {e}")
            return False
    
    def close(self):
        """Close Redis connection."""
        if self.client:
            self.client.close()
