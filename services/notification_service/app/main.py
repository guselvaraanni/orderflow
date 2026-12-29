import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.api.notifications import router
from app.config import get_settings
from app.database import get_db
from app.kafka.worker import NotificationWorker
from shared.logging.setup import configure_logging

configure_logging("notification-service", get_settings().log_level)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    worker: NotificationWorker | None = None
    if settings.consumer_enabled:
        worker = NotificationWorker(settings.kafka_bootstrap_servers)
        worker.start()
    app.state.worker = worker
    try:
        yield
    finally:
        if worker is not None:
            worker.stop()


app = FastAPI(
    title="OrderFlow Notification Service",
    version="0.1.0",
    description="Records notifications for confirmed and cancelled orders.",
    lifespan=lifespan,
)
app.include_router(router)


@app.exception_handler(OperationalError)
def handle_database_unavailable(_: Request, exc: OperationalError) -> JSONResponse:
    logger.error("Database unavailable: %s", exc.__class__.__name__)
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={"detail": "Database unavailable"},
    )


@app.get("/health", tags=["health"])
def health(request: Request, db: Session = Depends(get_db)) -> JSONResponse:
    worker: NotificationWorker | None = getattr(request.app.state, "worker", None)
    if worker is None:
        consumer = "disabled"
    else:
        consumer = "running" if worker.running else "stopped"

    try:
        db.execute(text("SELECT 1"))
        healthy = consumer != "stopped"
    except SQLAlchemyError:
        healthy = False

    if not healthy:
        logger.error("Health check failed: consumer=%s", consumer)
    return JSONResponse(
        status_code=200 if healthy else status.HTTP_503_SERVICE_UNAVAILABLE,
        content={
            "status": "ok" if healthy else "unhealthy",
            "service": "notification-service",
            "consumer": consumer,
        },
    )
