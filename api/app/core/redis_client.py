"""
Redis client for caching and distributed locking.
"""
import json
import logging
from typing import Optional, Any
from uuid import UUID

import redis
from redis.lock import Lock

from app.config import settings

logger = logging.getLogger(__name__)


class RedisClient:
    """Redis client wrapper for caching and distributed locking."""
    
    def __init__(self):
        """Initialize Redis client."""
        self.client = redis.from_url(
            settings.REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
            retry_on_timeout=True
        )
        # Test connection
        try:
            self.client.ping()
            logger.info("Redis connection established")
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise
    
    def get_order(self, order_id: UUID) -> Optional[dict]:
        """
        Get order from cache.
        
        Args:
            order_id: Order UUID
            
        Returns:
            Order data dictionary or None
        """
        try:
            key = f"order:{order_id}"
            cached = self.client.get(key)
            if cached:
                logger.debug(f"Cache hit for order {order_id}")
                return json.loads(cached)
            logger.debug(f"Cache miss for order {order_id}")
            return None
        except Exception as e:
            logger.error(f"Error getting order from cache: {e}")
            return None
    
    def set_order(self, order_id: UUID, order_data: dict, ttl: Optional[int] = None):
        """
        Cache order data.
        
        Args:
            order_id: Order UUID
            order_data: Order data dictionary
            ttl: Time to live in seconds (defaults to REDIS_CACHE_TTL)
        """
        try:
            key = f"order:{order_id}"
            ttl = ttl or settings.REDIS_CACHE_TTL
            self.client.setex(
                key,
                ttl,
                json.dumps(order_data, default=str)
            )
            logger.debug(f"Cached order {order_id} with TTL {ttl}s")
        except Exception as e:
            logger.error(f"Error caching order: {e}")
    
    def delete_order(self, order_id: UUID):
        """
        Delete order from cache.
        
        Args:
            order_id: Order UUID
        """
        try:
            key = f"order:{order_id}"
            self.client.delete(key)
            logger.debug(f"Deleted order {order_id} from cache")
        except Exception as e:
            logger.error(f"Error deleting order from cache: {e}")
    
    def acquire_lock(self, resource_id: str, ttl: Optional[int] = None) -> Optional[Lock]:
        """
        Acquire distributed lock for a resource.
        
        Args:
            resource_id: Resource identifier (e.g., product_id)
            ttl: Lock time to live in seconds
            
        Returns:
            Lock object or None if lock could not be acquired
        """
        try:
            lock_key = f"lock:product:{resource_id}"
            ttl = ttl or settings.REDIS_LOCK_TTL
            lock = self.client.lock(lock_key, timeout=ttl, sleep=0.1)
            if lock.acquire(blocking=False):
                logger.debug(f"Acquired lock for resource {resource_id}")
                return lock
            logger.debug(f"Could not acquire lock for resource {resource_id}")
            return None
        except Exception as e:
            logger.error(f"Error acquiring lock: {e}")
            return None
    
    def mark_order_processed(self, order_id: UUID, ttl: int = 86400):
        """
        Mark order as processed (for idempotency).
        
        Args:
            order_id: Order UUID
            ttl: Time to live in seconds (default 24 hours)
        """
        try:
            key = f"processed:orders"
            self.client.sadd(key, str(order_id))
            self.client.expire(key, ttl)
            logger.debug(f"Marked order {order_id} as processed")
        except Exception as e:
            logger.error(f"Error marking order as processed: {e}")
    
    def is_order_processed(self, order_id: UUID) -> bool:
        """
        Check if order has been processed.
        
        Args:
            order_id: Order UUID
            
        Returns:
            True if order has been processed, False otherwise
        """
        try:
            key = f"processed:orders"
            return self.client.sismember(key, str(order_id))
        except Exception as e:
            logger.error(f"Error checking if order is processed: {e}")
            return False
    
    def close(self):
        """Close Redis connection."""
        if self.client:
            self.client.close()


# Global Redis client instance
_redis_client: RedisClient = None


def get_redis_client() -> RedisClient:
    """Get or create Redis client instance."""
    global _redis_client
    if _redis_client is None:
        _redis_client = RedisClient()
    return _redis_client
