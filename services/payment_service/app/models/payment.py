from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Identity,
    Numeric,
    String,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class PaymentStatus(StrEnum):
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class Payment(Base):
    """Result of a simulated payment. Holds no card or bank information."""

    __tablename__ = "payments"
    __table_args__ = (
        CheckConstraint("order_id > 0", name="order_id_positive"),
        CheckConstraint("customer_id > 0", name="customer_id_positive"),
        CheckConstraint("amount > 0", name="amount_positive"),
        CheckConstraint("status IN ('COMPLETED', 'FAILED')", name="status_valid"),
        CheckConstraint(
            "(status = 'FAILED') = (failure_reason IS NOT NULL)",
            name="failure_reason_matches_status",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    # Logical reference to an Order Service order. Unique so each order is
    # paid at most once.
    order_id: Mapped[int] = mapped_column(BigInteger, unique=True)
    customer_id: Mapped[int] = mapped_column(BigInteger, index=True)
    amount: Mapped[Decimal] = mapped_column(Numeric(12, 2))
    status: Mapped[str] = mapped_column(String(16), index=True)
    failure_reason: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
