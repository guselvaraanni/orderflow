from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from app.database import get_db
from app.schemas.notification import (
    MAX_BIGINT,
    NotificationListResponse,
    NotificationResponse,
)
from app.services import notification_service

router = APIRouter(prefix="/api/v1/notifications", tags=["notifications"])

DbSession = Annotated[Session, Depends(get_db)]


@router.get("", response_model=NotificationListResponse)
def list_notifications(
    db: DbSession,
    order_id: Annotated[int | None, Query(gt=0, le=MAX_BIGINT)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0, le=MAX_BIGINT)] = 0,
) -> NotificationListResponse:
    rows, total = notification_service.list_notifications(db, order_id, limit, offset)
    return NotificationListResponse(
        items=[NotificationResponse.model_validate(row) for row in rows],
        total=total,
        limit=limit,
        offset=offset,
    )
