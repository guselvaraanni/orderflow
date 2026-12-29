import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.api.orders import router as orders_router
from app.config import get_settings
from app.database import get_db
from app.kafka.health import check_kafka
from app.kafka.outbox import OutboxPublisher
from app.kafka.publisher import OrderPublishError, close_publisher
from app.kafka.worker import OrderWorker
from app.services.order_service import OrderNotFoundError
from shared.logging.setup import configure_logging

configure_logging("order-service", get_settings().log_level)
logger = logging.getLogger(__name__)

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    worker: OrderWorker | None = None
    outbox: OutboxPublisher | None = None
    if settings.consumer_enabled:
        worker = OrderWorker(settings.kafka_bootstrap_servers)
        worker.start()
    if settings.outbox_publisher_enabled:
        outbox = OutboxPublisher()
        outbox.start()
    app.state.worker = worker
    app.state.outbox = outbox
    try:
        yield
    finally:
        if outbox is not None:
            outbox.stop()
        if worker is not None:
            worker.stop()
        close_publisher()


app = FastAPI(
    title="OrderFlow Order Service",
    version="0.1.0",
    description="Creates orders and exposes their details and status.",
    lifespan=lifespan,
)
app.include_router(orders_router)


@app.exception_handler(OrderPublishError)
def handle_publish_error(_: Request, exc: OrderPublishError) -> JSONResponse:
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={"detail": str(exc), "order_id": exc.order_id},
    )


@app.exception_handler(OrderNotFoundError)
def handle_order_not_found(_: Request, exc: OrderNotFoundError) -> JSONResponse:
    return JSONResponse(
        status_code=status.HTTP_404_NOT_FOUND,
        content={"detail": str(exc)},
    )


@app.exception_handler(OperationalError)
def handle_database_unavailable(_: Request, exc: OperationalError) -> JSONResponse:
    logger.error("Database unavailable: %s", exc.__class__.__name__)
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={"detail": "Database unavailable"},
    )


@app.get("/health", tags=["health"])
def health(request: Request, db: Session = Depends(get_db)) -> JSONResponse:
    worker: OrderWorker | None = getattr(request.app.state, "worker", None)
    outbox: OutboxPublisher | None = getattr(request.app.state, "outbox", None)
    if worker is None:
        consumer = "disabled"
    else:
        consumer = "running" if worker.running else "stopped"
    if outbox is None:
        outbox_status = "disabled"
    else:
        outbox_status = "running" if outbox.running else "stopped"

    try:
        db.execute(text("SELECT 1"))
        healthy = consumer != "stopped" and outbox_status != "stopped"
    except SQLAlchemyError:
        healthy = False

    if not healthy:
        logger.error(
            "Health check failed: consumer=%s outbox=%s", consumer, outbox_status
        )
    return JSONResponse(
        status_code=200 if healthy else status.HTTP_503_SERVICE_UNAVAILABLE,
        content={
            "status": "ok" if healthy else "unhealthy",
            "service": "order-service",
            "consumer": consumer,
            "outbox": outbox_status,
        },
    )


@app.get("/health/kafka", tags=["health"])
def kafka_health() -> JSONResponse:
    bootstrap_servers = get_settings().kafka_bootstrap_servers
    result = check_kafka(bootstrap_servers)
    if not result.reachable:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "status": "unavailable",
                "bootstrap_servers": bootstrap_servers,
                "brokers": [],
            },
        )
    return JSONResponse(
        content={
            "status": "ok",
            "bootstrap_servers": bootstrap_servers,
            "brokers": result.brokers,
        }
    )
