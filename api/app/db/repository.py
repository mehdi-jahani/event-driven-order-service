"""
Repository pattern for database operations.
"""
from typing import List, Optional
from uuid import UUID
from sqlalchemy.orm import Session
from sqlalchemy import and_, desc

from app.db.models import Order, OrderItem, Product
from app.schemas.order import OrderCreate, OrderUpdate


class OrderRepository:
    """Repository for order operations."""
    
    @staticmethod
    def create(db: Session, order_data: OrderCreate, items_data: List[dict]) -> Order:
        """
        Create a new order.
        
        Args:
            db: Database session
            order_data: Order creation data
            items_data: List of order items with product info
            
        Returns:
            Created Order object
        """
        # Calculate total
        total = sum(item["quantity"] * item["unit_price"] for item in items_data)
        
        # Create order
        order = Order(
            user_id=order_data.user_id,
            status="CREATED",
            total=total
        )
        db.add(order)
        db.flush()  # Get order.id
        
        # Create order items
        for item_data in items_data:
            order_item = OrderItem(
                order_id=order.id,
                product_id=item_data["product_id"],
                quantity=item_data["quantity"],
                unit_price=item_data["unit_price"]
            )
            db.add(order_item)
        
        db.commit()
        db.refresh(order)
        return order
    
    @staticmethod
    def get_by_id(db: Session, order_id: UUID) -> Optional[Order]:
        """
        Get order by ID.
        
        Args:
            db: Database session
            order_id: Order UUID
            
        Returns:
            Order object or None
        """
        return db.query(Order).filter(Order.id == order_id).first()
    
    @staticmethod
    def list_orders(
        db: Session,
        user_id: Optional[UUID] = None,
        status: Optional[str] = None,
        limit: int = 10,
        offset: int = 0
    ) -> List[Order]:
        """
        List orders with filters.
        
        Args:
            db: Database session
            user_id: Filter by user ID
            status: Filter by status
            limit: Maximum number of results
            offset: Pagination offset
            
        Returns:
            List of Order objects
        """
        query = db.query(Order)
        
        if user_id:
            query = query.filter(Order.user_id == user_id)
        if status:
            query = query.filter(Order.status == status)
        
        query = query.order_by(desc(Order.created_at))
        query = query.limit(limit).offset(offset)
        
        return query.all()
    
    @staticmethod
    def update_status(db: Session, order_id: UUID, new_status: str) -> Optional[Order]:
        """
        Update order status.
        
        Args:
            db: Database session
            order_id: Order UUID
            new_status: New status value
            
        Returns:
            Updated Order object or None
        """
        order = db.query(Order).filter(Order.id == order_id).first()
        if order:
            order.status = new_status
            db.commit()
            db.refresh(order)
        return order


class ProductRepository:
    """Repository for product operations."""
    
    @staticmethod
    def get_by_id(db: Session, product_id: UUID) -> Optional[Product]:
        """
        Get product by ID.
        
        Args:
            db: Database session
            product_id: Product UUID
            
        Returns:
            Product object or None
        """
        return db.query(Product).filter(Product.id == product_id).first()
    
    @staticmethod
    def get_by_ids(db: Session, product_ids: List[UUID]) -> List[Product]:
        """
        Get multiple products by IDs.
        
        Args:
            db: Database session
            product_ids: List of product UUIDs
            
        Returns:
            List of Product objects
        """
        return db.query(Product).filter(Product.id.in_(product_ids)).all()
    
    @staticmethod
    def check_stock(db: Session, product_id: UUID, quantity: int) -> bool:
        """
        Check if product has sufficient stock.
        
        Args:
            db: Database session
            product_id: Product UUID
            quantity: Required quantity
            
        Returns:
            True if sufficient stock, False otherwise
        """
        product = db.query(Product).filter(Product.id == product_id).first()
        if not product:
            return False
        return product.stock_quantity >= quantity
    
    @staticmethod
    def update_stock(db: Session, product_id: UUID, quantity_change: int) -> Optional[Product]:
        """
        Update product stock quantity.
        
        Args:
            db: Database session
            product_id: Product UUID
            quantity_change: Change in quantity (can be negative)
            
        Returns:
            Updated Product object or None
        """
        product = db.query(Product).filter(Product.id == product_id).first()
        if product:
            product.stock_quantity += quantity_change
            if product.stock_quantity < 0:
                product.stock_quantity = 0
            db.commit()
            db.refresh(product)
        return product
