import logging

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.models import Inventory, Product
from app.schemas.inventory import MAX_STOCK, ProductCreate

logger = logging.getLogger(__name__)


class ProductNotFoundError(Exception):
    def __init__(self, product_id: int) -> None:
        super().__init__(f"Product {product_id} not found")


class DuplicateSkuError(Exception):
    def __init__(self, sku: str) -> None:
        super().__init__(f"Product with SKU {sku} already exists")


class StockLimitError(Exception):
    pass


def create_product(db: Session, data: ProductCreate) -> Product:
    if db.scalar(select(Product.id).where(Product.sku == data.sku)) is not None:
        raise DuplicateSkuError(data.sku)

    product = Product(
        sku=data.sku,
        name=data.name,
        inventory=Inventory(available_quantity=data.initial_quantity),
    )
    try:
        db.add(product)
        db.commit()
    except IntegrityError as exc:
        # Another request may have inserted the same SKU after our check.
        db.rollback()
        raise DuplicateSkuError(data.sku) from exc
    except SQLAlchemyError:
        db.rollback()
        raise

    logger.info("Created product id=%s sku=%s", product.id, product.sku)
    return product


def get_product(db: Session, product_id: int) -> Product:
    product = db.get(Product, product_id)
    if product is None:
        raise ProductNotFoundError(product_id)
    return product


def list_products(
    db: Session, limit: int = 20, offset: int = 0
) -> tuple[list[Product], int]:
    products = db.scalars(
        select(Product).order_by(Product.id).limit(limit).offset(offset)
    )
    total = db.scalar(select(func.count()).select_from(Product)) or 0
    return list(products), total


def get_inventory(db: Session, product_id: int) -> Inventory:
    inventory = db.get(Inventory, product_id)
    if inventory is None:
        raise ProductNotFoundError(product_id)
    return inventory


def add_stock(db: Session, product_id: int, quantity: int) -> Inventory:
    try:
        inventory = db.scalar(
            select(Inventory)
            .where(Inventory.product_id == product_id)
            .with_for_update()
        )
        if inventory is None:
            raise ProductNotFoundError(product_id)
        if inventory.available_quantity + quantity > MAX_STOCK:
            raise StockLimitError(f"Available stock cannot exceed {MAX_STOCK}")

        inventory.available_quantity += quantity
        db.commit()
    except Exception:
        db.rollback()
        raise

    logger.info("Added stock product_id=%s quantity=%s", product_id, quantity)
    return inventory
