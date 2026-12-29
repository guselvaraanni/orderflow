import logging
from decimal import Decimal
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.kafka.publisher import build_order_created
from app.models import Order, OrderItem, OrderStatus, OutboxEvent, ProcessedEvent
from app.schemas.order import OrderCreate
from shared.events.envelope import EventEnvelope
from shared.events.payloads import (
    InventoryReleasePayload,
    OrderCancelledPayload,
    OrderConfirmedPayload,
    build_event,
)
from shared.events.topics import (
    INVENTORY_RELEASE,
    ORDERS_CANCELLED,
    ORDERS_CONFIRMED,
    ORDERS_CREATED,
)

logger = logging.getLogger(__name__)


class OrderNotFoundError(Exception):
    def __init__(self, order_id: int) -> None:
        super().__init__(f"Order {order_id} not found")
        self.order_id = order_id


def create_order(db: Session, data: OrderCreate) -> Order:
    total_amount = sum(
        (item.unit_price * item.quantity for item in data.items), Decimal("0.00")
    ).quantize(Decimal("0.01"))

    order = Order(
        customer_id=data.customer_id,
        status=OrderStatus.PENDING.value,
        total_amount=total_amount,
        items=[
            OrderItem(
                product_id=item.product_id,
                quantity=item.quantity,
                unit_price=item.unit_price.quantize(Decimal("0.01")),
            )
            for item in data.items
        ],
    )

    # The order, its items, and the outbox event are written in one transaction.
    # A crash after this commit still leaves the event in the database.
    try:
        db.add(order)
        db.flush()
        event = build_order_created(order)
        db.add(_outbox_row(event, order.id))
        db.commit()
    except SQLAlchemyError:
        db.rollback()
        logger.exception("Failed to create order for customer_id=%s", data.customer_id)
        raise

    db.refresh(order)
    logger.info(
        "Created order id=%s customer_id=%s status=%s total_amount=%s",
        order.id,
        order.customer_id,
        order.status,
        order.total_amount,
    )
    return order


def get_order(db: Session, order_id: int) -> Order:
    order = db.get(Order, order_id)
    if order is None:
        raise OrderNotFoundError(order_id)
    return order


def list_orders(
    db: Session,
    customer_id: int | None = None,
    limit: int = 20,
    offset: int = 0,
) -> tuple[list[Order], int]:
    query = select(Order)
    count_query = select(func.count()).select_from(Order)

    if customer_id is not None:
        query = query.where(Order.customer_id == customer_id)
        count_query = count_query.where(Order.customer_id == customer_id)

    orders = db.scalars(query.order_by(Order.id.desc()).limit(limit).offset(offset))
    total = db.scalar(count_query) or 0
    return list(orders), total


def mark_inventory_reserved(
    db: Session, order_id: int, event_id: UUID, event_type: str
) -> Order:
    if _already_processed(db, event_id):
        return _duplicate_event(db, order_id, event_id)

    order = _lock_order(db, order_id)
    if _already_processed(db, event_id):
        db.commit()
        return order
    if order.status == OrderStatus.PENDING.value:
        order.status = OrderStatus.INVENTORY_RESERVED.value
        logger.info("Order id=%s status=INVENTORY_RESERVED", order_id)
    else:
        logger.info(
            "Order id=%s already %s; ignoring inventory.reserved",
            order_id,
            order.status,
        )
    return _commit_processed(db, order, event_id, event_type)


def mark_inventory_rejected(
    db: Session, order_id: int, reason: str, event_id: UUID, event_type: str
) -> Order:
    if _already_processed(db, event_id):
        return _duplicate_event(db, order_id, event_id)

    order = _lock_order(db, order_id)
    if _already_processed(db, event_id):
        db.commit()
        return order
    # Only a still-pending order can be cancelled by an inventory rejection.
    events: list[EventEnvelope] = []
    if order.status == OrderStatus.PENDING.value:
        order.status = OrderStatus.CANCELLED.value
        events.append(_cancelled_event(order, reason))
        logger.info(
            "Order id=%s cancelled after inventory rejection: %s", order_id, reason
        )
    else:
        logger.info(
            "Order id=%s already %s; ignoring inventory.rejected",
            order_id,
            order.status,
        )
    return _commit_processed(db, order, event_id, event_type, events)


def mark_payment_completed(
    db: Session, order_id: int, event_id: UUID, event_type: str
) -> Order:
    if _already_processed(db, event_id):
        return _duplicate_event(db, order_id, event_id)

    order = _lock_order(db, order_id)
    if _already_processed(db, event_id):
        db.commit()
        return order
    # Payment starts only after inventory reserved the stock. The payment
    # event can still arrive before this service processes inventory.reserved.
    events: list[EventEnvelope] = []
    if order.status in {
        OrderStatus.PENDING.value,
        OrderStatus.INVENTORY_RESERVED.value,
    }:
        order.status = OrderStatus.CONFIRMED.value
        events.append(_confirmed_event(order))
        logger.info("Order id=%s status=CONFIRMED", order_id)
    else:
        logger.info(
            "Order id=%s already %s; ignoring payments.completed",
            order_id,
            order.status,
        )
    return _commit_processed(db, order, event_id, event_type, events)


def mark_payment_failed(
    db: Session, order_id: int, reason: str, event_id: UUID, event_type: str
) -> Order:
    if _already_processed(db, event_id):
        return _duplicate_event(db, order_id, event_id)

    order = _lock_order(db, order_id)
    if _already_processed(db, event_id):
        db.commit()
        return order
    events: list[EventEnvelope] = []
    if order.status in {
        OrderStatus.PENDING.value,
        OrderStatus.INVENTORY_RESERVED.value,
    }:
        order.status = OrderStatus.CANCELLED.value
        # Stock was reserved for this order, so the same transaction also
        # stores the release event for Inventory.
        events.append(_release_event(order.id, reason))
        events.append(_cancelled_event(order, reason))
        logger.info(
            "Order id=%s cancelled after payment failure: %s", order_id, reason
        )
    else:
        logger.info(
            "Order id=%s already %s; ignoring payments.failed",
            order_id,
            order.status,
        )
    return _commit_processed(db, order, event_id, event_type, events)


def _lock_order(db: Session, order_id: int) -> Order:
    order = db.scalar(select(Order).where(Order.id == order_id).with_for_update())
    if order is None:
        db.rollback()
        raise OrderNotFoundError(order_id)
    return order


def _already_processed(db: Session, event_id: UUID) -> bool:
    return db.get(ProcessedEvent, event_id) is not None


def _duplicate_event(db: Session, order_id: int, event_id: UUID) -> Order:
    order = get_order(db, order_id)
    logger.info(
        "Order id=%s ignoring redelivered event_id=%s status=%s",
        order_id,
        event_id,
        order.status,
    )
    return order


def _commit_processed(
    db: Session,
    order: Order,
    event_id: UUID,
    event_type: str,
    events: list[EventEnvelope] | None = None,
) -> Order:
    # Record the incoming event and any result events in the same transaction
    # as the status change. The outbox publisher sends the result events later.
    db.add(ProcessedEvent(event_id=event_id, event_type=event_type))
    for event in events or []:
        db.add(_outbox_row(event, order.id))
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        return get_order(db, order.id)
    return order


def _outbox_row(event: EventEnvelope, order_id: int) -> OutboxEvent:
    return OutboxEvent(
        event_id=event.event_id,
        event_type=event.event_type,
        message_key=str(order_id),
        payload=event.model_dump(mode="json"),
    )


def _confirmed_event(order: Order) -> EventEnvelope:
    return build_event(
        ORDERS_CONFIRMED,
        OrderConfirmedPayload(order_id=order.id, customer_id=order.customer_id),
    )


def _cancelled_event(order: Order, reason: str) -> EventEnvelope:
    return build_event(
        ORDERS_CANCELLED,
        OrderCancelledPayload(
            order_id=order.id, customer_id=order.customer_id, reason=reason
        ),
    )


def _release_event(order_id: int, reason: str) -> EventEnvelope:
    return build_event(
        INVENTORY_RELEASE,
        InventoryReleasePayload(order_id=order_id, reason=reason),
    )
