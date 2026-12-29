from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict

MAX_BIGINT = 2**63 - 1


class NotificationResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    event_id: UUID
    order_id: int
    customer_id: int
    event_type: str
    order_status: str
    reason: str | None
    status: str
    created_at: datetime


class NotificationListResponse(BaseModel):
    items: list[NotificationResponse]
    total: int
    limit: int
    offset: int
