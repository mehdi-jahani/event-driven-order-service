"""
Kafka producer for publishing order events.
"""
import json
import logging
from datetime import datetime
from typing import Dict, Any
from uuid import UUID

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from app.config import settings

logger = logging.getLogger(__name__)


class KafkaProducer:
    """Kafka producer for order events."""
    
    def __init__(self):
        """Initialize Kafka producer."""
        self.producer = Producer({
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "order-api-producer",
            "acks": "all",  # Wait for all replicas
            "retries": 3,
            "max.in.flight.requests.per.connection": 1,  # Ensure ordering
            "compression.type": "snappy",
        })
        self._ensure_topics_exist()
    
    def _ensure_topics_exist(self):
        """Ensure Kafka topics exist."""
        admin_client = AdminClient({
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS
        })
        
        topics = [
            NewTopic(
                settings.KAFKA_TOPIC_ORDERS_CREATED,
                num_partitions=3,
                replication_factor=1
            ),
            NewTopic(
                settings.KAFKA_TOPIC_ORDERS_UPDATED,
                num_partitions=3,
                replication_factor=1
            ),
            NewTopic(
                settings.KAFKA_TOPIC_ORDERS_FAILED,
                num_partitions=3,
                replication_factor=1
            ),
        ]
        
        try:
            futures = admin_client.create_topics(topics)
            for topic, future in futures.items():
                try:
                    future.result()
                    logger.info(f"Topic {topic} created successfully")
                except Exception as e:
                    logger.warning(f"Topic {topic} may already exist: {e}")
        except Exception as e:
            logger.warning(f"Could not create topics (may already exist): {e}")
    
    def _delivery_callback(self, err, msg):
        """Callback for message delivery."""
        if err:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}]")
    
    def publish_order_created(self, order_data: Dict[str, Any]):
        """
        Publish OrderCreated event.
        
        Args:
            order_data: Order data dictionary
        """
        event = {
            "event_type": "OrderCreated",
            "order_id": str(order_data["id"]),
            "user_id": str(order_data["user_id"]),
            "items": [
                {
                    "product_id": str(item["product_id"]),
                    "quantity": item["quantity"],
                    "unit_price": float(item["unit_price"])
                }
                for item in order_data["items"]
            ],
            "total": float(order_data["total"]),
            "status": order_data["status"],
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }
        
        try:
            self.producer.produce(
                settings.KAFKA_TOPIC_ORDERS_CREATED,
                key=str(order_data["id"]),  # Partition by order_id
                value=json.dumps(event).encode("utf-8"),
                callback=self._delivery_callback
            )
            self.producer.poll(0)  # Trigger delivery callbacks
            logger.info(f"Published OrderCreated event for order {order_data['id']}")
        except Exception as e:
            logger.error(f"Failed to publish OrderCreated event: {e}")
            raise
    
    def publish_order_status_changed(
        self,
        order_id: UUID,
        old_status: str,
        new_status: str
    ):
        """
        Publish OrderStatusChanged event.
        
        Args:
            order_id: Order UUID
            old_status: Previous status
            new_status: New status
        """
        event = {
            "event_type": "OrderStatusChanged",
            "order_id": str(order_id),
            "old_status": old_status,
            "new_status": new_status,
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }
        
        try:
            self.producer.produce(
                settings.KAFKA_TOPIC_ORDERS_UPDATED,
                key=str(order_id),
                value=json.dumps(event).encode("utf-8"),
                callback=self._delivery_callback
            )
            self.producer.poll(0)
            logger.info(f"Published OrderStatusChanged event for order {order_id}")
        except Exception as e:
            logger.error(f"Failed to publish OrderStatusChanged event: {e}")
            raise
    
    def flush(self):
        """Flush pending messages."""
        self.producer.flush()
    
    def close(self):
        """Close producer."""
        self.flush()
        self.producer = None


# Global producer instance
_kafka_producer: KafkaProducer = None


def get_kafka_producer() -> KafkaProducer:
    """Get or create Kafka producer instance."""
    global _kafka_producer
    if _kafka_producer is None:
        _kafka_producer = KafkaProducer()
    return _kafka_producer
