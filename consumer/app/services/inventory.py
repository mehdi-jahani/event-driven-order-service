"""
Inventory management service.
"""
import logging
import time
from typing import Optional
from uuid import UUID

from sqlalchemy.orm import Session
from sqlalchemy import text

from app.config import settings
from app.redis_client import RedisClient

logger = logging.getLogger(__name__)


class InventoryService:
    """Service for managing inventory updates."""
    
    def __init__(self, db: Session, redis_client: RedisClient):
        """
        Initialize inventory service.
        
        Args:
            db: Database session
            redis_client: Redis client for distributed locking
        """
        self.db = db
        self.redis_client = redis_client
    
    def update_inventory(
        self,
        product_id: UUID,
        quantity: int,
        max_retries: int = 3
    ) -> bool:
        """
        Update product inventory with distributed locking.
        
        Args:
            product_id: Product UUID
            quantity: Quantity to deduct (should be positive)
            max_retries: Maximum retry attempts for lock acquisition
            
        Returns:
            True if successful, False otherwise
        """
        lock = None
        retry_count = 0
        
        while retry_count < max_retries:
            # Try to acquire lock
            lock = self.redis_client.acquire_lock(
                str(product_id),
                ttl=settings.REDIS_LOCK_TTL
            )
            
            if lock:
                try:
                    # Read current stock
                    result = self.db.execute(
                        text("SELECT stock_quantity FROM products WHERE id = :product_id"),
                        {"product_id": str(product_id)}
                    )
                    row = result.fetchone()
                    
                    if not row:
                        logger.error(f"Product {product_id} not found")
                        return False
                    
                    current_stock = row[0]
                    
                    # Check if sufficient stock
                    if current_stock < quantity:
                        logger.warning(
                            f"Insufficient stock for product {product_id}. "
                            f"Available: {current_stock}, Required: {quantity}"
                        )
                        return False
                    
                    # Update stock
                    self.db.execute(
                        text("""
                            UPDATE products 
                            SET stock_quantity = stock_quantity - :quantity,
                                updated_at = CURRENT_TIMESTAMP
                            WHERE id = :product_id
                        """),
                        {
                            "product_id": str(product_id),
                            "quantity": quantity
                        }
                    )
                    self.db.commit()
                    
                    logger.info(
                        f"Updated inventory for product {product_id}. "
                        f"Deducted {quantity}, remaining stock: {current_stock - quantity}"
                    )
                    return True
                    
                except Exception as e:
                    self.db.rollback()
                    logger.error(f"Error updating inventory for product {product_id}: {e}")
                    return False
                finally:
                    # Release lock
                    if lock:
                        lock.release()
                        logger.debug(f"Released lock for product {product_id}")
            else:
                # Lock not acquired, retry with exponential backoff
                retry_count += 1
                if retry_count < max_retries:
                    backoff_time = settings.RETRY_BACKOFF_BASE * (2 ** (retry_count - 1))
                    logger.debug(
                        f"Could not acquire lock for product {product_id}, "
                        f"retrying in {backoff_time}s (attempt {retry_count}/{max_retries})"
                    )
                    time.sleep(backoff_time)
        
        logger.error(
            f"Failed to acquire lock for product {product_id} after {max_retries} attempts"
        )
        return False
