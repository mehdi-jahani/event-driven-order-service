"""
Main entry point for order consumer service.
"""
import logging
import signal
import sys

from app.config import settings
from app.handlers.order_events import OrderEventHandler

# Configure logging
logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Global handler instance
handler: OrderEventHandler = None


def signal_handler(sig, frame):
    """Handle shutdown signals."""
    logger.info("Received shutdown signal, stopping consumer...")
    if handler:
        handler.close()
    sys.exit(0)


def main():
    """Main function."""
    global handler
    
    # Register signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        handler = OrderEventHandler()
        handler.run()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
