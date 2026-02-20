"""
Order event handlers for Kafka consumer.
"""
import json
import logging
import time
from typing import Dict, Any

from confluent_kafka import Consumer, KafkaError, KafkaException
from sqlalchemy.orm import Session

from app.config import settings
from app.database import get_db
from app.redis_client import RedisClient
from app.services.inventory import InventoryService

logger = logging.getLogger(__name__)


class OrderEventHandler:
    """Handler for order events from Kafka."""
    
    def __init__(self):
        """Initialize order event handler."""
        self.consumer = None
        self.redis_client = RedisClient()
        self._setup_consumer()
    
    def _setup_consumer(self):
        """Set up Kafka consumer."""
        self.consumer = Consumer({
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": settings.KAFKA_CONSUMER_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,  # Manual commit after processing
        })
        
        # Subscribe to topics
        topics = [
            settings.KAFKA_TOPIC_ORDERS_CREATED,
            settings.KAFKA_TOPIC_ORDERS_UPDATED
        ]
        self.consumer.subscribe(topics)
        logger.info(f"Subscribed to topics: {topics}")
    
    def _send_notification(self, order_id: str, message: str):
        """
        Send notification (mock implementation).
        
        Args:
            order_id: Order UUID
            message: Notification message
        """
        logger.info(f"Notification for order {order_id}: {message}")
        # In production, this would call a notification service
        # For now, just log it
    
    def _send_to_dlq(self, order_id: str, error: str, event_data: Dict[str, Any]):
        """
        Send failed message to dead letter queue.
        
        Args:
            order_id: Order UUID
            error: Error message
            event_data: Original event data
        """
        try:
            from confluent_kafka import Producer
            dlq_producer = Producer({
                "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS
            })
            
            dlq_message = {
                "order_id": order_id,
                "error": error,
                "original_event": event_data,
                "timestamp": time.time()
            }
            
            dlq_producer.produce(
                settings.KAFKA_TOPIC_ORDERS_FAILED,
                key=order_id,
                value=json.dumps(dlq_message).encode("utf-8")
            )
            dlq_producer.flush()
            logger.error(f"Sent order {order_id} to DLQ: {error}")
        except Exception as e:
            logger.error(f"Failed to send to DLQ: {e}")
    
    def _process_order_created(self, event_data: Dict[str, Any], db: Session) -> bool:
        """
        Process OrderCreated event.
        
        Args:
            event_data: Event data dictionary
            db: Database session
            
        Returns:
            True if successful, False otherwise
        """
        order_id = event_data.get("order_id")
        items = event_data.get("items", [])
        
        logger.info(f"Processing OrderCreated event for order {order_id}")
        
        # Check idempotency
        if self.redis_client.is_order_processed(order_id):
            logger.info(f"Order {order_id} already processed, skipping")
            return True
        
        # Update inventory for each item
        inventory_service = InventoryService(db, self.redis_client)
        all_successful = True
        
        for item in items:
            product_id = item.get("product_id")
            quantity = item.get("quantity")
            
            if not product_id or not quantity:
                logger.error(f"Invalid item data: {item}")
                all_successful = False
                continue
            
            try:
                from uuid import UUID
                product_uuid = UUID(product_id)
                success = inventory_service.update_inventory(product_uuid, quantity)
                
                if not success:
                    logger.error(
                        f"Failed to update inventory for product {product_id} "
                        f"in order {order_id}"
                    )
                    all_successful = False
            except Exception as e:
                logger.error(f"Error processing item {item}: {e}")
                all_successful = False
        
        if all_successful:
            # Mark order as processed
            self.redis_client.mark_order_processed(order_id)
            
            # Update order status to PROCESSING
            try:
                from sqlalchemy import text
                db.execute(
                    text("UPDATE orders SET status = 'PROCESSING' WHERE id = :order_id"),
                    {"order_id": order_id}
                )
                db.commit()
            except Exception as e:
                logger.error(f"Failed to update order status: {e}")
                db.rollback()
            
            # Send notification
            self._send_notification(order_id, "Order processed successfully")
            logger.info(f"Successfully processed order {order_id}")
            return True
        else:
            logger.error(f"Failed to process order {order_id}")
            return False
    
    def _process_order_status_changed(self, event_data: Dict[str, Any], db: Session):
        """
        Process OrderStatusChanged event.
        
        Args:
            event_data: Event data dictionary
            db: Database session
        """
        order_id = event_data.get("order_id")
        new_status = event_data.get("new_status")
        
        logger.info(f"Processing OrderStatusChanged event for order {order_id}: {new_status}")
        
        # Update order status in database
        try:
            from sqlalchemy import text
            db.execute(
                text("UPDATE orders SET status = :status WHERE id = :order_id"),
                {"order_id": order_id, "status": new_status}
            )
            db.commit()
            logger.info(f"Updated order {order_id} status to {new_status}")
        except Exception as e:
            logger.error(f"Failed to update order status: {e}")
            db.rollback()
    
    def process_message(self, msg) -> bool:
        """
        Process a single Kafka message.
        
        Args:
            msg: Kafka message object
            
        Returns:
            True if successful, False otherwise
        """
        try:
            # Parse message
            event_data = json.loads(msg.value().decode("utf-8"))
            event_type = event_data.get("event_type")
            
            logger.debug(f"Received event: {event_type} for order {event_data.get('order_id')}")
            
            # Get database session
            db = next(get_db())
            
            try:
                # Process based on event type
                if event_type == "OrderCreated":
                    success = self._process_order_created(event_data, db)
                    if not success:
                        # Retry logic would go here
                        # For now, send to DLQ
                        self._send_to_dlq(
                            event_data.get("order_id"),
                            "Failed to process order",
                            event_data
                        )
                    return success
                elif event_type == "OrderStatusChanged":
                    self._process_order_status_changed(event_data, db)
                    return True
                else:
                    logger.warning(f"Unknown event type: {event_type}")
                    return False
            finally:
                db.close()
                
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse message: {e}")
            return False
        except Exception as e:
            logger.error(f"Error processing message: {e}")
            return False
    
    def run(self):
        """Run the consumer loop."""
        logger.info("Starting order event consumer...")
        
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # End of partition event
                        logger.debug(f"Reached end of partition {msg.partition()}")
                        continue
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                        continue
                
                # Process message
                try:
                    success = self.process_message(msg)
                    if success:
                        # Commit offset only after successful processing
                        self.consumer.commit(msg)
                    else:
                        logger.warning(f"Message processing failed, not committing offset")
                except Exception as e:
                    logger.error(f"Error in message processing: {e}")
                    
        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            self.consumer.close()
            self.redis_client.close()
            logger.info("Consumer stopped")
    
    def close(self):
        """Close consumer and connections."""
        if self.consumer:
            self.consumer.close()
        self.redis_client.close()
