import logging
from decimal import Decimal
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import Payment, PaymentStatus, ProcessedEvent
from app.services.simulator import PaymentSimulator
from shared.events.envelope import EventEnvelope
from shared.events.payloads import (
    InventoryReservedPayload,
    PaymentCompletedPayload,
    PaymentFailedPayload,
    build_event,
)
from shared.events.topics import PAYMENTS_COMPLETED, PAYMENTS_FAILED

logger = logging.getLogger(__name__)


class PaymentNotFoundError(Exception):
    def __init__(self, order_id: int) -> None:
        super().__init__(f"Payment for order {order_id} not found")


def _find_payment(db: Session, order_id: int) -> Payment | None:
    return db.scalar(select(Payment).where(Payment.order_id == order_id))


def get_payment(db: Session, order_id: int) -> Payment:
    payment = _find_payment(db, order_id)
    if payment is None:
        raise PaymentNotFoundError(order_id)
    return payment


def list_payments(
    db: Session,
    status: PaymentStatus | None = None,
    limit: int = 20,
    offset: int = 0,
) -> tuple[list[Payment], int]:
    query = select(Payment)
    count_query = select(func.count()).select_from(Payment)
    if status is not None:
        query = query.where(Payment.status == status.value)
        count_query = count_query.where(Payment.status == status.value)

    payments = db.scalars(
        query.order_by(Payment.id.desc()).limit(limit).offset(offset)
    )
    total = db.scalar(count_query) or 0
    return list(payments), total


def process_payment(
    db: Session,
    reservation: InventoryReservedPayload,
    simulator: PaymentSimulator,
    event_id: UUID,
    event_type: str,
) -> EventEnvelope:
    """Record one simulated payment per order and return its result event."""
    try:
        if _already_processed(db, event_id):
            existing = get_payment(db, reservation.order_id)
            logger.info(
                "Order id=%s ignoring redelivered event_id=%s",
                reservation.order_id,
                event_id,
            )
            return build_result(existing)

        existing = _find_payment(db, reservation.order_id)
        if existing is not None:
            _record_processed(db, event_id, event_type)
            db.commit()
            logger.info(
                "Order id=%s already has a payment; reusing it", reservation.order_id
            )
            return build_result(existing)

        reason = simulator.failure_reason(reservation.total_amount)
        status = PaymentStatus.COMPLETED if reason is None else PaymentStatus.FAILED
        payment = Payment(
            order_id=reservation.order_id,
            customer_id=reservation.customer_id,
            amount=reservation.total_amount.quantize(Decimal("0.01")),
            status=status.value,
            failure_reason=reason,
        )
        db.add(payment)
        _record_processed(db, event_id, event_type)
        db.commit()
    except IntegrityError:
        db.rollback()
        existing = _find_payment(db, reservation.order_id)
        if existing is None:
            raise
        if not _already_processed(db, event_id):
            _record_processed(db, event_id, event_type)
            db.commit()
        logger.info("Concurrent payment found for order id=%s", reservation.order_id)
        return build_result(existing)
    except Exception:
        db.rollback()
        raise

    logger.info(
        "Recorded simulated payment id=%s order_id=%s status=%s",
        payment.id,
        payment.order_id,
        payment.status,
    )
    return build_result(payment)


def _already_processed(db: Session, event_id: UUID) -> bool:
    return db.get(ProcessedEvent, event_id) is not None


def _record_processed(db: Session, event_id: UUID, event_type: str) -> None:
    db.add(ProcessedEvent(event_id=event_id, event_type=event_type))


def build_result(payment: Payment) -> EventEnvelope:
    fields = {
        "order_id": payment.order_id,
        "customer_id": payment.customer_id,
        "payment_id": payment.id,
        "amount": payment.amount,
    }
    if payment.status == PaymentStatus.COMPLETED.value:
        return build_event(PAYMENTS_COMPLETED, PaymentCompletedPayload(**fields))
    return build_event(
        PAYMENTS_FAILED,
        PaymentFailedPayload(**fields, reason=payment.failure_reason or ""),
    )
