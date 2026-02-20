"""
Script to seed sample products for testing.
"""
import sys
import uuid
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from sqlalchemy.orm import Session
from app.db.database import SessionLocal
from app.db.models import Product


def seed_products():
    """Seed sample products."""
    db: Session = SessionLocal()
    
    try:
        # Sample products
        products = [
            {
                "id": uuid.UUID("770e8400-e29b-41d4-a716-446655440002"),
                "name": "Sample Product 1",
                "sku": "PROD-001",
                "stock_quantity": 100
            },
            {
                "id": uuid.UUID("770e8400-e29b-41d4-a716-446655440003"),
                "name": "Sample Product 2",
                "sku": "PROD-002",
                "stock_quantity": 50
            },
            {
                "id": uuid.UUID("770e8400-e29b-41d4-a716-446655440004"),
                "name": "Sample Product 3",
                "sku": "PROD-003",
                "stock_quantity": 200
            },
        ]
        
        for product_data in products:
            # Check if product exists
            existing = db.query(Product).filter(Product.id == product_data["id"]).first()
            if existing:
                print(f"Product {product_data['sku']} already exists, skipping")
                continue
            
            # Create product
            product = Product(**product_data)
            db.add(product)
            print(f"Created product: {product_data['name']} (SKU: {product_data['sku']})")
        
        db.commit()
        print("Products seeded successfully!")
        
    except Exception as e:
        db.rollback()
        print(f"Error seeding products: {e}")
        raise
    finally:
        db.close()


if __name__ == "__main__":
    seed_products()
