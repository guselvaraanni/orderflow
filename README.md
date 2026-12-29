# OrderFlow - Distributed Order Management System

OrderFlow is a learning project for distributed backend engineering with FastAPI, PostgreSQL, and Apache Kafka.

**Current status:** Phase 1 complete. The Order Service can create and retrieve orders stored in PostgreSQL. Every order stays `PENDING` because Kafka processing is added in later phases.

## What this project teaches

When a customer places an order, inventory, payment, confirmation, and notification must all happen. Doing that work in one synchronous request couples every dependency to the HTTP call.

OrderFlow splits the work across four services:

- Order Service (implemented)
- Inventory Service (planned)
- Payment Service (planned)
- Notification Service (planned)

The services own their own data and will communicate asynchronously through Kafka.

## Design documents

- [Architecture and learning plan](docs/phase-0-architecture.md)
- [Kafka topics and event contracts](docs/kafka-topics.md)
- [Architecture diagram](docs/architecture.svg)

![OrderFlow architecture](docs/architecture.svg)

## Current layout

```text
orderflow/
    services/
        order_service/
            app/
                main.py          FastAPI app, health check, error handlers
                config.py        Settings loaded from .env
                database.py      SQLAlchemy engine and sessions
                api/             HTTP routes
                schemas/         Request and response models
                services/        Order business logic
                models/          orders and order_items tables
            alembic/             Database migrations
            alembic.ini
            tests/
            pytest.ini
            requirements.txt
    docs/
    .env.example
    .gitignore
    README.md
```

## Environment configuration

Copy `.env.example` to `.env` at the repository root. `.env` is ignored by Git.

| Variable | Purpose |
| --- | --- |
| `ORDER_DATABASE_URL` | PostgreSQL URL used by the Order Service and Alembic. |
| `TEST_DATABASE_URL` | Separate PostgreSQL database used only by pytest. |
| `LOG_LEVEL` | Python logging level. Defaults to `INFO`. |

## Setup

Requires Python 3.11 or newer and a running PostgreSQL server.

Create the runtime and test databases:

```sql
CREATE DATABASE orderflow;
CREATE DATABASE orderflow_test;
```

Then, from the repository root in PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r services\order_service\requirements.txt
Copy-Item .env.example .env
# Edit .env with your PostgreSQL username and password.
```

Apply migrations:

```powershell
cd services\order_service
alembic upgrade head
```

This creates the `order_service` schema, the `orders` and `order_items` tables, and an `alembic_version` table inside that same schema.

## Run the Order Service

From `services\order_service`:

```powershell
uvicorn app.main:app --reload --port 8000
```

Interactive API docs: http://127.0.0.1:8000/docs

## Order Service API

| Method | Path | Purpose | Status codes |
| --- | --- | --- | --- |
| `POST` | `/api/v1/orders` | Create an order with `PENDING` status. | 201, 422, 503 |
| `GET` | `/api/v1/orders` | List orders, newest first. Optional `customer_id`, `limit` (1-100, default 20), `offset`. | 200, 422, 503 |
| `GET` | `/api/v1/orders/{order_id}` | Retrieve one order and its items. | 200, 404, 422, 503 |
| `GET` | `/api/v1/orders/{order_id}/status` | Retrieve the current order status. | 200, 404, 422, 503 |
| `GET` | `/health` | Check that the service can reach PostgreSQL. | 200, 503 |

### Create an order

Request body for `POST /api/v1/orders`:

```json
{
  "customer_id": 42,
  "items": [
    {"product_id": 7, "quantity": 2, "unit_price": "19.99"}
  ]
}
```

Response `201 Created`:

```json
{
  "id": 1,
  "customer_id": 42,
  "status": "PENDING",
  "total_amount": "39.98",
  "items": [
    {"id": 1, "product_id": 7, "quantity": 2, "unit_price": "19.99"}
  ],
  "created_at": "2026-12-29T05:03:08.648660Z",
  "updated_at": "2026-12-29T05:03:08.648660Z"
}
```

Validation rules:

- `customer_id` and `product_id` must be positive integers.
- `items` must contain between 1 and 100 entries, and each `product_id` may appear once.
- `quantity` must be between 1 and 10000.
- `unit_price` must be positive with at most two decimal places.
- Unknown fields, including a client-supplied `status`, are rejected.

### Retrieve an order

`GET /api/v1/orders/1` returns `200 OK` with the same shape as the create response.

### List orders

`GET /api/v1/orders?customer_id=42&limit=20&offset=0` returns `200 OK`:

```json
{
  "items": [
    {
      "id": 1,
      "customer_id": 42,
      "status": "PENDING",
      "total_amount": "39.98",
      "items": [
        {"id": 1, "product_id": 7, "quantity": 2, "unit_price": "19.99"}
      ],
      "created_at": "2026-12-29T05:03:08.648660Z",
      "updated_at": "2026-12-29T05:03:08.648660Z"
    }
  ],
  "total": 1,
  "limit": 20,
  "offset": 0
}
```

### Order status

`GET /api/v1/orders/1/status` returns `200 OK`:

```json
{"order_id": 1, "status": "PENDING", "updated_at": "2026-12-29T05:03:08.648660Z"}
```

### Health

`GET /health` returns `200 OK`:

```json
{"status": "ok", "service": "order-service"}
```

### Errors

| Code | Meaning |
| --- | --- |
| 404 | The order does not exist: `{"detail": "Order 999 not found"}` |
| 422 | The request failed validation. The body lists each invalid field. |
| 503 | PostgreSQL is unavailable. |

## Order Service data model

Tables live in the `order_service` PostgreSQL schema.

- `orders`: identity primary key `id`, `customer_id`, `status`, `total_amount`, `created_at`, `updated_at`. Indexed on `(customer_id, id)` and `status`. A check constraint limits `status` to `PENDING`, `INVENTORY_RESERVED`, `CONFIRMED`, or `CANCELLED`.
- `order_items`: identity primary key `id`, foreign key `order_id` to `orders.id` with cascade delete, and a unique `(order_id, product_id)` pair. `product_id` is a plain value because products belong to the Inventory Service.

The order and its items are inserted in one database transaction.

## Tests

From `services\order_service`:

```powershell
pytest -v
```

The tests run against the PostgreSQL database in `TEST_DATABASE_URL`, apply the Alembic migrations there, and clear the order tables after each test. Pytest refuses to run if that database has the same name as the runtime database.

## Current limitations

- No Kafka events are published or consumed yet.
- The client supplies `unit_price`. In a production system the price would come from a trusted catalog.
- There is no authentication.

## Next step

Phase 2 connects to Kafka at `localhost:9092`, creates the topics, and adds basic producer and consumer modules.
