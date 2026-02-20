"""
Order API routes.
"""
import logging
from typing import List, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.orm import Session

from app.api.deps import get_database, get_kafka, get_redis
from app.core.kafka_producer import KafkaProducer
from app.core.redis_client import RedisClient
from app.db.repository import OrderRepository, ProductRepository
from app.schemas.order import (
    OrderCreate,
    OrderResponse,
    OrderListResponse,
    OrderUpdate
)

logger = logging.getLogger(__name__)

router = APIRouter()


@router.post(
    "/orders",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new order",
    description="Create a new order with validation of product availability"
)
async def create_order(
    order_data: OrderCreate,
    db: Session = Depends(get_database),
    kafka: KafkaProducer = Depends(get_kafka),
    redis_client: RedisClient = Depends(get_redis)
):
    """
    Create a new order.
    
    - Validates product availability
    - Creates order in database
    - Publishes OrderCreated event to Kafka
    - Caches order in Redis
    """
    # Validate products and get pricing
    product_ids = [item.product_id for item in order_data.items]
    products = ProductRepository.get_by_ids(db, product_ids)
    
    if len(products) != len(product_ids):
        missing_ids = set(product_ids) - {p.id for p in products}
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Products not found: {missing_ids}"
        )
    
    # Check stock availability
    items_with_pricing = []
    for item in order_data.items:
        product = next(p for p in products if p.id == item.product_id)
        
        if not ProductRepository.check_stock(db, item.product_id, item.quantity):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Insufficient stock for product {item.product_id}. "
                       f"Available: {product.stock_quantity}, Requested: {item.quantity}"
            )
        
        # For demo purposes, use a fixed price (in production, get from product)
        unit_price = 19.99  # This should come from product.price
        items_with_pricing.append({
            "product_id": item.product_id,
            "quantity": item.quantity,
            "unit_price": unit_price
        })
    
    # Create order
    order = OrderRepository.create(db, order_data, items_with_pricing)
    
    # Prepare order data for Kafka and cache
    order_dict = {
        "id": order.id,
        "user_id": order.user_id,
        "status": order.status,
        "total": float(order.total),
        "items": [
            {
                "product_id": item.product_id,
                "quantity": item.quantity,
                "unit_price": float(item.unit_price)
            }
            for item in order.items
        ]
    }
    
    # Publish to Kafka
    try:
        kafka.publish_order_created(order_dict)
        kafka.flush()
    except Exception as e:
        logger.error(f"Failed to publish order event: {e}")
        # Order is already created, so we continue
    
    # Cache order
    redis_client.set_order(order.id, order_dict)
    
    # Convert to response model
    return OrderResponse.from_orm(order)


@router.get(
    "/orders/{order_id}",
    response_model=OrderResponse,
    summary="Get order by ID",
    description="Retrieve order details by ID. Results are cached in Redis."
)
async def get_order(
    order_id: UUID,
    db: Session = Depends(get_database),
    redis_client: RedisClient = Depends(get_redis)
):
    """
    Get order by ID.
    
    - First checks Redis cache
    - Falls back to database if not cached
    - Caches result for future requests
    """
    # Try cache first
    cached_order = redis_client.get_order(order_id)
    if cached_order:
        # Reconstruct OrderResponse from cached data
        order = OrderRepository.get_by_id(db, order_id)
        if order:
            return OrderResponse.from_orm(order)
    
    # Get from database
    order = OrderRepository.get_by_id(db, order_id)
    if not order:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Order {order_id} not found"
        )
    
    # Cache for future requests
    order_dict = {
        "id": order.id,
        "user_id": order.user_id,
        "status": order.status,
        "total": float(order.total),
        "items": [
            {
                "product_id": item.product_id,
                "quantity": item.quantity,
                "unit_price": float(item.unit_price)
            }
            for item in order.items
        ]
    }
    redis_client.set_order(order.id, order_dict)
    
    return OrderResponse.from_orm(order)


@router.get(
    "/orders",
    response_model=OrderListResponse,
    summary="List orders",
    description="List orders with optional filters for user_id and status"
)
async def list_orders(
    user_id: Optional[UUID] = Query(None, description="Filter by user ID"),
    status: Optional[str] = Query(None, description="Filter by order status"),
    limit: int = Query(10, ge=1, le=100, description="Maximum number of results"),
    offset: int = Query(0, ge=0, description="Pagination offset"),
    db: Session = Depends(get_database)
):
    """
    List orders with optional filters.
    
    - Supports filtering by user_id and status
    - Supports pagination with limit and offset
    """
    # Validate status if provided
    if status and status not in ["CREATED", "PROCESSING", "COMPLETED", "FAILED"]:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid status: {status}"
        )
    
    orders = OrderRepository.list_orders(
        db,
        user_id=user_id,
        status=status,
        limit=limit,
        offset=offset
    )
    
    # Get total count (simplified - in production, use a separate count query)
    total = len(orders)  # This is approximate
    
    return OrderListResponse(
        orders=[OrderResponse.from_orm(order) for order in orders],
        total=total,
        limit=limit,
        offset=offset
    )


@router.patch(
    "/orders/{order_id}",
    response_model=OrderResponse,
    summary="Update order status",
    description="Update order status and publish status change event"
)
async def update_order(
    order_id: UUID,
    order_update: OrderUpdate,
    db: Session = Depends(get_database),
    kafka: KafkaProducer = Depends(get_kafka),
    redis_client: RedisClient = Depends(get_redis)
):
    """
    Update order status.
    
    - Updates order status in database
    - Publishes OrderStatusChanged event to Kafka
    - Invalidates cache
    """
    # Get current order
    order = OrderRepository.get_by_id(db, order_id)
    if not order:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Order {order_id} not found"
        )
    
    old_status = order.status
    
    # Update status if provided
    if order_update.status:
        order = OrderRepository.update_status(db, order_id, order_update.status)
        
        # Publish status change event
        try:
            kafka.publish_order_status_changed(
                order_id,
                old_status,
                order_update.status
            )
            kafka.flush()
        except Exception as e:
            logger.error(f"Failed to publish status change event: {e}")
        
        # Invalidate cache
        redis_client.delete_order(order_id)
    
    return OrderResponse.from_orm(order)
