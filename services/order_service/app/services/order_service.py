import logging
from decimal import Decimal

from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.models import Order, OrderItem, OrderStatus
from app.schemas.order import OrderCreate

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

    # The order and all of its items are written in one transaction.
    try:
        db.add(order)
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
