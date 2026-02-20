"""
Tests for API endpoints.
"""
import pytest
from fastapi.testclient import TestClient
from unittest.mock import patch, MagicMock
from uuid import uuid4

from app.main import app
from app.api.deps import get_kafka, get_redis


@pytest.fixture
def client():
    """Create test client."""
    return TestClient(app)


@pytest.fixture
def mock_order_data():
    """Sample order data for testing."""
    product_id = uuid4()
    return {
        "user_id": str(uuid4()),
        "items": [
            {
                "product_id": str(product_id),
                "quantity": 2
            }
        ],
        "_product_id": product_id,
    }


@patch('app.api.routes.orders.ProductRepository.get_by_ids')
@patch('app.api.routes.orders.ProductRepository.check_stock')
@patch('app.api.routes.orders.OrderRepository.create')
def test_create_order_success(
    mock_create,
    mock_check_stock,
    mock_get_products,
    client,
    mock_order_data
):
    """Test successful order creation."""
    product_id = mock_order_data["_product_id"]
    order_payload = {k: v for k, v in mock_order_data.items() if k != "_product_id"}
    mock_get_products.return_value = [
        MagicMock(id=product_id, stock_quantity=100)
    ]
    mock_check_stock.return_value = True
    
    order = MagicMock()
    order.id = uuid4()
    order.user_id = uuid4()
    order.status = "CREATED"
    order.total = 39.98
    order.items = []
    order.created_at = "2024-01-15T10:30:00Z"
    order.updated_at = "2024-01-15T10:30:00Z"
    mock_create.return_value = order
    
    mock_kafka_instance = MagicMock()
    mock_redis_instance = MagicMock()
    app.dependency_overrides[get_kafka] = lambda: mock_kafka_instance
    app.dependency_overrides[get_redis] = lambda: mock_redis_instance
    try:
        response = client.post("/api/v1/orders", json=order_payload)
        assert response.status_code == 201
        assert "id" in response.json()
        mock_create.assert_called_once()
        mock_kafka_instance.publish_order_created.assert_called_once()
    finally:
        app.dependency_overrides.pop(get_kafka, None)
        app.dependency_overrides.pop(get_redis, None)


def test_get_order_not_found(client):
    """Test getting non-existent order."""
    order_id = uuid4()
    response = client.get(f"/api/v1/orders/{order_id}")
    assert response.status_code == 404


def test_health_endpoint(client):
    """Test health check endpoint."""
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "healthy"}
