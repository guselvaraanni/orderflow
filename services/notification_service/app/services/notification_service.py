import logging
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import Notification, ProcessedEvent

logger = logging.getLogger(__name__)


def list_notifications(
    db: Session,
    order_id: int | None = None,
    limit: int = 20,
    offset: int = 0,
) -> tuple[list[Notification], int]:
    query = select(Notification)
    count_query = select(func.count()).select_from(Notification)
    if order_id is not None:
        query = query.where(Notification.order_id == order_id)
        count_query = count_query.where(Notification.order_id == order_id)

    rows = db.scalars(
        query.order_by(Notification.id.desc()).limit(limit).offset(offset)
    )
    total = db.scalar(count_query) or 0
    return list(rows), total


def record_notification(
    db: Session,
    *,
    event_id: UUID,
    order_id: int,
    customer_id: int,
    event_type: str,
    order_status: str,
    reason: str | None,
) -> Notification:
    if db.get(ProcessedEvent, event_id) is not None:
        existing = db.scalar(
            select(Notification).where(Notification.event_id == event_id)
        )
        logger.info("Notification for event_id=%s already recorded", event_id)
        if existing is None:
            raise RuntimeError(f"Processed event {event_id} has no notification")
        return existing

    existing = db.scalar(select(Notification).where(Notification.event_id == event_id))
    if existing is not None:
        db.add(ProcessedEvent(event_id=event_id, event_type=event_type))
        db.commit()
        logger.info("Notification for event_id=%s already recorded", event_id)
        return existing

    notification = Notification(
        event_id=event_id,
        order_id=order_id,
        customer_id=customer_id,
        event_type=event_type,
        order_status=order_status,
        reason=reason,
        status="RECORDED",
    )
    try:
        db.add(notification)
        db.add(ProcessedEvent(event_id=event_id, event_type=event_type))
        db.commit()
    except IntegrityError:
        db.rollback()
        existing = db.scalar(
            select(Notification).where(Notification.event_id == event_id)
        )
        if existing is None:
            raise
        if db.get(ProcessedEvent, event_id) is None:
            db.add(ProcessedEvent(event_id=event_id, event_type=event_type))
            db.commit()
        return existing

    logger.info(
        "Recorded notification id=%s order_id=%s status=%s",
        notification.id,
        notification.order_id,
        notification.order_status,
    )
    return notification
