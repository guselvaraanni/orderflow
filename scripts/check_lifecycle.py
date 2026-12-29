"""Check the order lifecycle across the four running services.

The default URLs use ports 8000 to 8003. Override them when those ports
are already used by another application:

    $env:ORDER_SERVICE_URL = "http://127.0.0.1:8100"
"""

import os
import sys
import time
from uuid import uuid4

import httpx

ORDER_URL = os.getenv("ORDER_SERVICE_URL", "http://127.0.0.1:8000")
INVENTORY_URL = os.getenv("INVENTORY_SERVICE_URL", "http://127.0.0.1:8001")
PAYMENT_URL = os.getenv("PAYMENT_SERVICE_URL", "http://127.0.0.1:8002")
NOTIFICATION_URL = os.getenv("NOTIFICATION_SERVICE_URL", "http://127.0.0.1:8003")
TIMEOUT_SECONDS = 20


class CheckFailed(Exception):
    pass


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise CheckFailed(message)


def wait_for(description: str, check):
    deadline = time.monotonic() + TIMEOUT_SECONDS
    last_error = "no response"
    while time.monotonic() < deadline:
        try:
            result = check()
            if result is not None:
                return result
        except (httpx.HTTPError, CheckFailed) as exc:
            last_error = str(exc)
        time.sleep(0.4)
    raise CheckFailed(f"Timed out waiting for {description}: {last_error}")


def get_json(client: httpx.Client, url: str) -> dict | list:
    response = client.get(url)
    response.raise_for_status()
    return response.json()


def check_health(client: httpx.Client) -> None:
    services = {
        "order-service": ORDER_URL,
        "inventory-service": INVENTORY_URL,
        "payment-service": PAYMENT_URL,
        "notification-service": NOTIFICATION_URL,
    }
    for name, base in services.items():
        body = get_json(client, f"{base}/health")
        expect(isinstance(body, dict), f"{name} health response was not an object")
        expect(body.get("service") == name, f"{base} is not {name}")
        expect(body.get("status") == "ok", f"{name} is unhealthy: {body}")
        expect(
            body.get("consumer") == "running",
            f"{name} consumer is not running: {body}",
        )
        if name == "order-service":
            expect(
                body.get("outbox") == "running",
                f"{name} outbox publisher is not running: {body}",
            )


def create_product(client: httpx.Client, quantity: int) -> int:
    response = client.post(
        f"{INVENTORY_URL}/api/v1/products",
        json={
            "sku": f"LIFE-{uuid4().hex[:8]}",
            "name": "Lifecycle item",
            "initial_quantity": quantity,
        },
    )
    expect(response.status_code == 201, f"Product create failed: {response.text}")
    return response.json()["id"]


def create_order(client: httpx.Client, product_id: int, quantity: int) -> int:
    response = client.post(
        f"{ORDER_URL}/api/v1/orders",
        json={
            "customer_id": 42,
            "items": [
                {"product_id": product_id, "quantity": quantity, "unit_price": "10.00"}
            ],
        },
    )
    expect(response.status_code == 201, f"Order create failed: {response.text}")
    expect(response.json()["status"] == "PENDING", "New order was not PENDING")
    return response.json()["id"]


def wait_for_status(client: httpx.Client, order_id: int, status: str) -> None:
    def ready():
        body = get_json(client, f"{ORDER_URL}/api/v1/orders/{order_id}/status")
        if body["status"] == status:
            return body
        if body["status"] in {"CONFIRMED", "CANCELLED"} and body["status"] != status:
            raise CheckFailed(f"Order {order_id} became {body['status']}, not {status}")
        return None

    wait_for(f"order {order_id} to become {status}", ready)


def wait_for_notification(client: httpx.Client, order_id: int, status: str) -> dict:
    def ready():
        body = get_json(
            client, f"{NOTIFICATION_URL}/api/v1/notifications?order_id={order_id}"
        )
        items = body["items"]
        if items and items[0]["order_status"] == status:
            return items[0]
        return None

    return wait_for(f"notification for order {order_id}", ready)


def check_success(client: httpx.Client) -> None:
    product_id = create_product(client, 5)
    order_id = create_order(client, product_id, 2)
    wait_for_status(client, order_id, "CONFIRMED")

    stock = get_json(client, f"{INVENTORY_URL}/api/v1/inventory/{product_id}")
    expect(stock["available_quantity"] == 3, f"Unexpected stock after success: {stock}")
    expect(stock["reserved_quantity"] == 2, f"Stock was not reserved: {stock}")

    payment = get_json(client, f"{PAYMENT_URL}/api/v1/payments/{order_id}")
    expect(payment["status"] == "COMPLETED", f"Payment was not completed: {payment}")

    notification = wait_for_notification(client, order_id, "CONFIRMED")
    expect(notification["status"] == "RECORDED", "Notification was not recorded")
    print(f"success: order {order_id} confirmed")


def check_inventory_rejection(client: httpx.Client) -> None:
    product_id = create_product(client, 1)
    order_id = create_order(client, product_id, 3)
    wait_for_status(client, order_id, "CANCELLED")

    stock = get_json(client, f"{INVENTORY_URL}/api/v1/inventory/{product_id}")
    expect(stock["available_quantity"] == 1, f"Rejected order changed stock: {stock}")
    expect(stock["reserved_quantity"] == 0, f"Rejected order reserved stock: {stock}")

    payment = client.get(f"{PAYMENT_URL}/api/v1/payments/{order_id}")
    expect(payment.status_code == 404, "Rejected order should not have a payment")

    notification = wait_for_notification(client, order_id, "CANCELLED")
    expect(
        notification["reason"] == "insufficient_stock",
        f"Unexpected cancellation reason: {notification}",
    )
    print(f"inventory rejection: order {order_id} cancelled")


def check_payment_failure(client: httpx.Client) -> None:
    product_id = create_product(client, 4)
    order_id = create_order(client, product_id, 2)

    def payment_failed():
        response = client.get(f"{PAYMENT_URL}/api/v1/payments/{order_id}")
        if response.status_code == 404:
            return None
        body = response.json()
        if body["status"] == "FAILED":
            return body
        raise CheckFailed(
            "Payment succeeded. Restart the Payment Service with "
            "PAYMENT_SIMULATION_MODE=failure before this check."
        )

    wait_for(f"failed payment for order {order_id}", payment_failed)
    wait_for_status(client, order_id, "CANCELLED")

    def stock_released():
        stock = get_json(client, f"{INVENTORY_URL}/api/v1/inventory/{product_id}")
        if stock["available_quantity"] == 4 and stock["reserved_quantity"] == 0:
            return stock
        return None

    wait_for(f"released stock for order {order_id}", stock_released)
    notification = wait_for_notification(client, order_id, "CANCELLED")
    expect(
        notification["reason"] == "simulated_decline",
        f"Unexpected cancellation reason: {notification}",
    )
    print(f"payment failure: order {order_id} cancelled and stock released")


def main() -> int:
    payment_failure_only = "--payment-failure" in sys.argv
    try:
        with httpx.Client(timeout=5.0) as client:
            check_health(client)
            if payment_failure_only:
                check_payment_failure(client)
            else:
                check_success(client)
                check_inventory_rejection(client)
    except (CheckFailed, httpx.HTTPError) as exc:
        print(exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
