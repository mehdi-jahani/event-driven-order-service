"""
Main FastAPI application.
"""
import logging
from contextlib import asynccontextmanager

from sqlalchemy import text
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import make_asgi_app

from app.config import settings
from app.api.routes import orders
from app.core.kafka_producer import get_kafka_producer
from app.core.redis_client import get_redis_client
from app.db.database import init_db

# Configure logging
logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Lifespan context manager for startup and shutdown events.
    """
    # Startup
    logger.info("Starting Order Processing Service...")
    
    # Initialize database tables (in production, use migrations)
    try:
        init_db()
        logger.info("Database initialized")
    except Exception as e:
        logger.warning(f"Database initialization warning: {e}")
    
    # Initialize Kafka producer
    try:
        kafka_producer = get_kafka_producer()
        logger.info("Kafka producer initialized")
    except Exception as e:
        logger.error(f"Failed to initialize Kafka producer: {e}")
    
    # Initialize Redis client
    try:
        redis_client = get_redis_client()
        logger.info("Redis client initialized")
    except Exception as e:
        logger.error(f"Failed to initialize Redis client: {e}")
    
    yield
    
    # Shutdown
    logger.info("Shutting down Order Processing Service...")
    
    # Close Kafka producer
    try:
        kafka_producer = get_kafka_producer()
        kafka_producer.close()
        logger.info("Kafka producer closed")
    except Exception as e:
        logger.error(f"Error closing Kafka producer: {e}")
    
    # Close Redis client
    try:
        redis_client = get_redis_client()
        redis_client.close()
        logger.info("Redis client closed")
    except Exception as e:
        logger.error(f"Error closing Redis client: {e}")


# Create FastAPI app
app = FastAPI(
    title=settings.PROJECT_NAME,
    version=settings.VERSION,
    description="Event-driven order processing service with Kafka, PostgreSQL, and Redis",
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    lifespan=lifespan
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure appropriately for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include routers
app.include_router(
    orders.router,
    prefix=settings.API_V1_STR,
    tags=["orders"]
)

# Health check endpoints
@app.get("/health", tags=["health"])
async def health():
    """
    Health check endpoint for liveness probe.
    """
    return {"status": "healthy"}


@app.get("/ready", tags=["health"])
async def readiness():
    """
    Readiness check endpoint.
    Checks connectivity to database, Kafka, and Redis.
    """
    checks = {
        "database": False,
        "kafka": False,
        "redis": False
    }
    
    # Check database
    try:
        from app.db.database import sync_engine
        with sync_engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        checks["database"] = True
    except Exception as e:
        logger.error(f"Database check failed: {e}")
    
    # Check Kafka
    try:
        kafka_producer = get_kafka_producer()
        checks["kafka"] = True
    except Exception as e:
        logger.error(f"Kafka check failed: {e}")
    
    # Check Redis
    try:
        redis_client = get_redis_client()
        redis_client.client.ping()
        checks["redis"] = True
    except Exception as e:
        logger.error(f"Redis check failed: {e}")
    
    if all(checks.values()):
        return {"status": "ready", "checks": checks}
    else:
        from fastapi import Response
        return Response(
            content=f'{{"status": "not ready", "checks": {checks}}}',
            status_code=503,
            media_type="application/json"
        )


# Metrics endpoint
if settings.ENABLE_METRICS:
    metrics_app = make_asgi_app()
    app.mount("/metrics", metrics_app)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "app.main:app",
        host=settings.API_HOST,
        port=settings.API_PORT,
        reload=True
    )
