from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Identity,
    String,
    Uuid,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class Notification(Base):
    """A recorded order outcome. No email or SMS is sent."""

    __tablename__ = "notifications"
    __table_args__ = (
        CheckConstraint("order_id > 0", name="order_id_positive"),
        CheckConstraint("customer_id > 0", name="customer_id_positive"),
        CheckConstraint(
            "order_status IN ('CONFIRMED', 'CANCELLED')", name="order_status_valid"
        ),
        CheckConstraint("status = 'RECORDED'", name="status_recorded"),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    # Unique so a redelivered final event creates only one notification.
    event_id: Mapped[UUID] = mapped_column(Uuid, unique=True)
    order_id: Mapped[int] = mapped_column(BigInteger, index=True)
    customer_id: Mapped[int] = mapped_column(BigInteger)
    event_type: Mapped[str] = mapped_column(String(32))
    order_status: Mapped[str] = mapped_column(String(16))
    reason: Mapped[str | None] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(
        String(16), default="RECORDED", server_default="RECORDED"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
