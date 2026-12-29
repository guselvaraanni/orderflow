import logging
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import (
    Inventory,
    InventoryReservation,
    ProcessedEvent,
    ReservationStatus,
)
from shared.events.envelope import EventEnvelope
from shared.events.payloads import (
    InventoryRejectedPayload,
    InventoryReservedPayload,
    OrderCreatedPayload,
    RejectedItemPayload,
    ReservedItemPayload,
    build_event,
)
from shared.events.topics import INVENTORY_REJECTED, INVENTORY_RESERVED

logger = logging.getLogger(__name__)

UNKNOWN_PRODUCT = "unknown_product"
INSUFFICIENT_STOCK = "insufficient_stock"


def release_for_order(
    db: Session, order_id: int, event_id: UUID, event_type: str
) -> None:
    """Return reserved stock for an order. Safe to call more than once."""
    try:
        if _already_processed(db, event_id):
            logger.info(
                "Order id=%s ignoring redelivered event_id=%s", order_id, event_id
            )
            return

        rows = get_reservations(db, order_id)
        reserved = [
            row for row in rows if row.status == ReservationStatus.RESERVED.value
        ]
        if not reserved:
            _record_processed(db, event_id, event_type)
            db.commit()
            logger.info("Order id=%s has no reserved stock to release", order_id)
            return

        product_ids = sorted(row.product_id for row in reserved)
        stock_rows = db.scalars(
            select(Inventory)
            .where(Inventory.product_id.in_(product_ids))
            .order_by(Inventory.product_id)
            .with_for_update()
        )
        stock = {row.product_id: row for row in stock_rows}

        # Lock the reservation rows after the stock rows, matching reserve order.
        rows = list(
            db.scalars(
                select(InventoryReservation)
                .where(InventoryReservation.order_id == order_id)
                .order_by(InventoryReservation.id)
                .with_for_update()
            )
        )
        for row in rows:
            if row.status != ReservationStatus.RESERVED.value:
                continue
            item = stock[row.product_id]
            item.available_quantity += row.quantity
            item.reserved_quantity -= row.quantity
            row.status = ReservationStatus.RELEASED.value

        _record_processed(db, event_id, event_type)
        db.commit()
    except IntegrityError:
        db.rollback()
        if _already_processed(db, event_id):
            return
        raise
    except Exception:
        db.rollback()
        raise

    logger.info("Released inventory for order id=%s", order_id)


def get_reservations(db: Session, order_id: int) -> list[InventoryReservation]:
    return list(
        db.scalars(
            select(InventoryReservation)
            .where(InventoryReservation.order_id == order_id)
            .order_by(InventoryReservation.id)
        )
    )


def reserve_for_order(
    db: Session, order: OrderCreatedPayload, event_id: UUID, event_type: str
) -> EventEnvelope | None:
    """Record the inventory decision for an order and return the result event.

    Returns None when the order's earlier reservation has since been released.
    """
    product_ids = sorted(item.product_id for item in order.items)

    try:
        if _already_processed(db, event_id):
            existing = get_reservations(db, order.order_id)
            logger.info(
                "Order id=%s ignoring redelivered event_id=%s",
                order.order_id,
                event_id,
            )
            return _redelivered_result(order, existing)

        # Locking in product_id order prevents deadlocks between orders that
        # contain overlapping products.
        rows = db.scalars(
            select(Inventory)
            .where(Inventory.product_id.in_(product_ids))
            .order_by(Inventory.product_id)
            .with_for_update()
        )
        stock = {row.product_id: row for row in rows}

        if _already_processed(db, event_id):
            existing = get_reservations(db, order.order_id)
            db.commit()
            return _redelivered_result(order, existing)

        # Checked after locking, so a concurrent duplicate has already finished.
        existing = get_reservations(db, order.order_id)
        if existing:
            _record_processed(db, event_id, event_type)
            db.commit()
            logger.info(
                "Order id=%s already processed; reusing decision", order.order_id
            )
            return _result_from_rows(order, existing)

        reason = _rejection_reason(order, stock)
        if reason is None:
            reservations = _reserve(order, stock)
        else:
            reservations = _reject(order, stock, reason)

        db.add_all(reservations)
        _record_processed(db, event_id, event_type)
        db.commit()
    except IntegrityError:
        db.rollback()
        existing = get_reservations(db, order.order_id)
        if _already_processed(db, event_id):
            return _redelivered_result(order, existing)
        if not existing:
            raise
        _record_processed(db, event_id, event_type)
        db.commit()
        return _result_from_rows(order, existing)
    except Exception:
        db.rollback()
        raise

    if reason is None:
        logger.info("Reserved inventory for order id=%s", order.order_id)
        return _result_from_rows(order, reservations)

    logger.info("Rejected order id=%s reason=%s", order.order_id, reason)
    return _rejected_event(order, reason, _available_by_product(order, stock))


def _rejection_reason(
    order: OrderCreatedPayload, stock: dict[int, Inventory]
) -> str | None:
    if any(item.product_id not in stock for item in order.items):
        return UNKNOWN_PRODUCT
    if any(
        stock[item.product_id].available_quantity < item.quantity
        for item in order.items
    ):
        return INSUFFICIENT_STOCK
    return None


def _available_by_product(
    order: OrderCreatedPayload, stock: dict[int, Inventory]
) -> dict[int, int]:
    return {
        item.product_id: (
            stock[item.product_id].available_quantity if item.product_id in stock else 0
        )
        for item in order.items
    }


def _reserve(
    order: OrderCreatedPayload, stock: dict[int, Inventory]
) -> list[InventoryReservation]:
    reservations = []
    for item in order.items:
        row = stock[item.product_id]
        row.available_quantity -= item.quantity
        row.reserved_quantity += item.quantity
        reservations.append(
            InventoryReservation(
                order_id=order.order_id,
                product_id=item.product_id,
                quantity=item.quantity,
                status=ReservationStatus.RESERVED.value,
            )
        )
    return reservations


def _reject(
    order: OrderCreatedPayload, stock: dict[int, Inventory], reason: str
) -> list[InventoryReservation]:
    return [
        InventoryReservation(
            order_id=order.order_id,
            product_id=item.product_id,
            quantity=item.quantity,
            status=ReservationStatus.REJECTED.value,
            rejection_reason=reason,
            observed_available=stock[item.product_id].available_quantity,
        )
        for item in order.items
        if item.product_id in stock
    ]


def _already_processed(db: Session, event_id: UUID) -> bool:
    return db.get(ProcessedEvent, event_id) is not None


def _record_processed(db: Session, event_id: UUID, event_type: str) -> None:
    db.add(ProcessedEvent(event_id=event_id, event_type=event_type))


def _redelivered_result(
    order: OrderCreatedPayload, rows: list[InventoryReservation]
) -> EventEnvelope | None:
    if rows:
        return _result_from_rows(order, rows)
    # A rejection of only unknown products stores no reservation rows.
    return _rejected_event(
        order,
        UNKNOWN_PRODUCT,
        {item.product_id: 0 for item in order.items},
    )


def _result_from_rows(
    order: OrderCreatedPayload, rows: list[InventoryReservation]
) -> EventEnvelope | None:
    statuses = {row.status for row in rows}

    if ReservationStatus.RELEASED.value in statuses:
        logger.info("Order id=%s was released; skipping", order.order_id)
        return None

    if ReservationStatus.REJECTED.value in statuses:
        available = {row.product_id: row.observed_available or 0 for row in rows}
        reason = rows[0].rejection_reason or INSUFFICIENT_STOCK
        return _rejected_event(order, reason, available)

    return build_event(
        INVENTORY_RESERVED,
        InventoryReservedPayload(
            order_id=order.order_id,
            customer_id=order.customer_id,
            total_amount=order.total_amount,
            reservation_ids=[row.id for row in rows],
            items=[
                ReservedItemPayload(product_id=row.product_id, quantity=row.quantity)
                for row in rows
            ],
        ),
    )


def _rejected_event(
    order: OrderCreatedPayload, reason: str, available: dict[int, int]
) -> EventEnvelope:
    return build_event(
        INVENTORY_REJECTED,
        InventoryRejectedPayload(
            order_id=order.order_id,
            customer_id=order.customer_id,
            reason=reason,
            items=[
                RejectedItemPayload(
                    product_id=item.product_id,
                    requested_quantity=item.quantity,
                    available_quantity=available.get(item.product_id, 0),
                )
                for item in order.items
            ],
        ),
    )
