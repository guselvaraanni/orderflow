import pytest

from tests.client import ApiClient


def create_product(client: ApiClient, sku: str = "SKU-1", quantity: int = 10) -> dict:
    response = client.post(
        "/api/v1/products",
        json={"sku": sku, "name": "Keyboard", "initial_quantity": quantity},
    )
    assert response.status_code == 201
    return response.json()


def test_create_product_with_inventory(client: ApiClient) -> None:
    body = create_product(client)

    assert body["sku"] == "SKU-1"
    assert body["created_at"]
    assert body["inventory"]["product_id"] == body["id"]
    assert body["inventory"]["available_quantity"] == 10
    assert body["inventory"]["reserved_quantity"] == 0


def test_duplicate_sku_returns_409(client: ApiClient) -> None:
    create_product(client)

    response = client.post(
        "/api/v1/products", json={"sku": "SKU-1", "name": "Other"}
    )

    assert response.status_code == 409


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"sku": " ", "name": "Keyboard"},
        {"sku": "A", "name": ""},
        {"sku": "A", "name": "Keyboard", "initial_quantity": -1},
        {"sku": "A", "name": "Keyboard", "price": 10},
    ],
)
def test_invalid_product_returns_422(client: ApiClient, payload: dict) -> None:
    assert client.post("/api/v1/products", json=payload).status_code == 422


def test_list_and_get_products(client: ApiClient) -> None:
    first = create_product(client, "A")
    second = create_product(client, "B")

    body = client.get("/api/v1/products", params={"limit": 1, "offset": 1}).json()

    assert body["total"] == 2
    assert body["items"] == [second]
    assert client.get(f"/api/v1/products/{first['id']}").json() == first


def test_get_inventory_and_add_stock(client: ApiClient) -> None:
    product_id = create_product(client)["id"]

    response = client.post(
        f"/api/v1/inventory/{product_id}/stock", json={"quantity": 5}
    )

    assert response.status_code == 200
    assert response.json()["available_quantity"] == 15
    assert client.get(f"/api/v1/inventory/{product_id}").json() == response.json()


def test_invalid_stock_addition(client: ApiClient) -> None:
    product_id = create_product(client)["id"]
    url = f"/api/v1/inventory/{product_id}/stock"

    assert client.post(url, json={"quantity": 0}).status_code == 422
    assert client.post(url, json={"quantity": 1_000_000}).status_code == 409


@pytest.mark.parametrize(
    "path",
    ["/api/v1/products/999", "/api/v1/inventory/999", "/api/v1/reservations/999"],
)
def test_missing_resources_return_404(client: ApiClient, path: str) -> None:
    assert client.get(path).status_code == 404


def test_add_stock_to_missing_product(client: ApiClient) -> None:
    response = client.post("/api/v1/inventory/999/stock", json={"quantity": 1})

    assert response.status_code == 404


def test_health(client: ApiClient) -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "service": "inventory-service",
        "consumer": "disabled",
    }
