"""
Pydantic schemas for order API.
"""
from datetime import datetime
from decimal import Decimal
from typing import List, Optional
from uuid import UUID

from pydantic import BaseModel, Field, validator


class OrderItemCreate(BaseModel):
    """Schema for creating an order item."""
    
    product_id: UUID = Field(..., description="Product UUID")
    quantity: int = Field(..., gt=0, description="Quantity (must be positive)")
    
    class Config:
        json_schema_extra = {
            "example": {
                "product_id": "770e8400-e29b-41d4-a716-446655440002",
                "quantity": 2
            }
        }


class OrderCreate(BaseModel):
    """Schema for creating an order."""
    
    user_id: UUID = Field(..., description="User UUID")
    items: List[OrderItemCreate] = Field(..., min_items=1, description="List of order items")
    
    class Config:
        json_schema_extra = {
            "example": {
                "user_id": "660e8400-e29b-41d4-a716-446655440001",
                "items": [
                    {
                        "product_id": "770e8400-e29b-41d4-a716-446655440002",
                        "quantity": 2
                    }
                ]
            }
        }


class OrderItemResponse(BaseModel):
    """Schema for order item response."""
    
    id: UUID
    product_id: UUID
    quantity: int
    unit_price: Decimal
    
    class Config:
        from_attributes = True


class OrderResponse(BaseModel):
    """Schema for order response."""
    
    id: UUID
    user_id: UUID
    status: str
    total: Decimal
    items: List[OrderItemResponse]
    created_at: datetime
    updated_at: datetime
    
    class Config:
        from_attributes = True


class OrderUpdate(BaseModel):
    """Schema for updating an order."""
    
    status: Optional[str] = Field(None, description="Order status")
    
    @validator("status")
    def validate_status(cls, v):
        """Validate status value."""
        if v and v not in ["CREATED", "PROCESSING", "COMPLETED", "FAILED"]:
            raise ValueError("Invalid status")
        return v


class OrderListResponse(BaseModel):
    """Schema for order list response."""
    
    orders: List[OrderResponse]
    total: int
    limit: int
    offset: int
