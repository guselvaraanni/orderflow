# OrderFlow - Distributed Order Management System

OrderFlow is a learning project for distributed backend engineering with FastAPI, PostgreSQL, and Apache Kafka.

**Current status:** Complete. The four services, Kafka workflow, tests, and diagrams are in place.

## Contents

- [What this project teaches](#what-this-project-teaches)
- [Design documents](#design-documents)
- [Current layout](#current-layout)
- [Environment configuration](#environment-configuration)
- [Setup](#setup)
- [Run Kafka locally](#run-kafka-locally)
- [Kafka topics and a test event](#kafka-topics-and-a-test-event)
- [Run the services](#run-the-services)
- [APIs and data models](#api-reference)
- [Check the full order lifecycle](#check-the-full-order-lifecycle)
- [Tests](#tests)
- [Current limitations](#current-limitations)

## What this project teaches

When a customer places an order, inventory, payment, confirmation, and notification must all happen. Doing that work in one synchronous request couples every dependency to the HTTP call.

OrderFlow splits the work across four services:

- Order Service
- Inventory Service
- Payment Service (local simulation)
- Notification Service

Each service owns its own PostgreSQL schema. The services communicate asynchronously through Kafka.

The implementation covers:

- REST APIs with FastAPI, Pydantic, SQLAlchemy 2.x, and Alembic
- Kafka producers, consumers, consumer groups, and per-order message keys
- A choreography saga: inventory reservation, simulated payment, confirmation or cancellation, and compensation
- A transactional outbox on the Order Service
- At-least-once delivery, retries, dead-letter topics, and idempotent consumers
- Row locks for concurrent reservation, release, restock, and order-status updates

The Payment Service is a local simulation. It does not connect to a payment provider, needs no API key, and does not accept or store card or bank details.

## Design documents

- [Architecture and learning plan](docs/phase-0-architecture.md)
- [Kafka topics and event contracts](docs/kafka-topics.md)
- [Locking review](docs/phase-8-locking.md)
- [Architecture diagram](docs/architecture.svg)
- [Database ER diagram](docs/database-er.svg)
- [Successful order sequence](docs/order-sequence.svg)
- [Inventory rejection sequence](docs/order-rejected-sequence.svg)
- [Payment failure sequence](docs/order-payment-failed-sequence.svg)

![OrderFlow architecture](docs/architecture.svg)

![OrderFlow database ER diagram](docs/database-er.svg)

![Successful order sequence](docs/order-sequence.svg)

![Inventory rejection sequence](docs/order-rejected-sequence.svg)

![Payment failure compensation sequence](docs/order-payment-failed-sequence.svg)

## Current layout

```text
orderflow/
    services/
        order_service/
            app/
                main.py          FastAPI app, health checks, error handlers
                config.py        Settings loaded from .env
                database.py      SQLAlchemy engine and sessions
                api/             HTTP routes
                schemas/         Request and response models
                services/        Order business logic
                models/          orders, order_items, processed_events, outbox_events
                kafka/           Consumer, result handlers, outbox publisher, Kafka health
            alembic/             Database migrations
            alembic.ini
            tests/
            pytest.ini
            requirements.txt
        inventory_service/       Products, stock, reservations, Kafka consumer
        payment_service/         Simulated payments and Kafka consumer
        notification_service/    Stored notifications and Kafka consumer
    shared/
        events/              Event envelope, payloads, topics, connection, producer, consumer, dead letter
        logging/             Logging setup
    scripts/
        check_kafka.py
        create_topics.py
        demo_events.py
        check_lifecycle.py
    tests/                   Kafka unit and integration tests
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
| `ORDER_CONSUMER_ENABLED` | Runs the Order Kafka consumer. Defaults to `true`. |
| `ORDER_OUTBOX_PUBLISHER_ENABLED` | Runs the Order outbox publisher. Defaults to `true`. |
| `INVENTORY_DATABASE_URL` | PostgreSQL URL used by the Inventory Service and its Alembic migrations. |
| `INVENTORY_CONSUMER_ENABLED` | Runs the Inventory Kafka consumer. Defaults to `true`. |
| `PAYMENT_DATABASE_URL` | PostgreSQL URL used by the Payment Service and its Alembic migrations. |
| `PAYMENT_CONSUMER_ENABLED` | Runs the Payment Kafka consumer. Defaults to `true`. |
| `PAYMENT_SIMULATION_MODE` | `success`, `failure`, `limit`, or `random`. Defaults to `success`. |
| `PAYMENT_SIMULATION_MAX_AMOUNT` | Highest amount that succeeds in `limit` mode. Defaults to `1000.00`. |
| `PAYMENT_SIMULATION_FAILURE_RATE` | Share of payments that fail in `random` mode, from 0 to 1. Defaults to `0.2`. |
| `TEST_DATABASE_URL` | Separate PostgreSQL database used only by pytest. |
| `NOTIFICATION_DATABASE_URL` | PostgreSQL URL used by the Notification Service and its Alembic migrations. |
| `NOTIFICATION_CONSUMER_ENABLED` | Runs the Notification Kafka consumer. Defaults to `true`. |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address. Defaults to `localhost:9092`. |
| `LOG_LEVEL` | Python logging level. Defaults to `INFO`. |

## Setup

Requires Python 3.11 or newer, a running PostgreSQL server, and Docker Desktop for local Kafka.

Create the runtime and test databases:

```sql
CREATE DATABASE orderflow;
CREATE DATABASE orderflow_test;
```

Then, from the repository root in PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -r services\order_service\requirements.txt
Copy-Item .env.example .env
# Edit .env with your PostgreSQL username and password.
```

The four services use the same Python packages. `requirements.txt` adds the shared Kafka scripts and the root test dependencies.

Apply each service's migrations from that service folder:

```powershell
cd services\order_service
alembic upgrade head
cd ..\inventory_service
alembic upgrade head
cd ..\payment_service
alembic upgrade head
cd ..\notification_service
alembic upgrade head
cd ..\..
```

Each command creates that service's schema and tables, plus an `alembic_version` table inside the same schema. `alembic upgrade head` is safe to run again.

## Run Kafka locally

Kafka runs in Docker using the official `apache/kafka` image. OrderFlow connects to that container and does not manage Docker itself.

1. Open Docker Desktop and wait until the bottom-left corner shows **Engine running**.
2. Open a terminal, such as the one in your editor or PowerShell, and start Kafka:

   ```powershell
   docker run -d --name orderflow-kafka -p 127.0.0.1:9092:9092 apache/kafka:latest
   ```

   Docker downloads the image the first time and prints the container ID.

   ![Kafka image downloaded and container started](docs/images/kafka-image-pulled.png)

   The `127.0.0.1` prefix keeps Kafka reachable only from this computer. On Windows, `localhost` also resolves to the IPv6 address `::1`, so OrderFlow connects to a local broker over IPv4.

3. Confirm that the container is running:

   ```powershell
   docker ps --filter name=orderflow-kafka
   ```

   ![Kafka container shown as running](docs/images/kafka-container-running.png)

4. Confirm that Kafka answers:

   ```powershell
   docker exec orderflow-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
   ```

   An empty result with no error means Kafka is up and has no topics yet. If the command fails right after startup, wait a few seconds and try again.

5. Confirm that the port is reachable from Windows:

   ```powershell
   Test-NetConnection 127.0.0.1 -Port 9092
   ```

   The check succeeds when `TcpTestSucceeded` is `True`.

   ![Successful connection test to Kafka on port 9092](docs/images/kafka-port-check.png)

Later, stop and restart the same container:

```powershell
docker stop orderflow-kafka
docker start orderflow-kafka
```

Inspect the broker logs with `docker logs orderflow-kafka`.

## Kafka topics and a test event

Run these commands from the repository root with the virtual environment active.

```powershell
python -m scripts.check_kafka
python -m scripts.create_topics
python -m scripts.demo_events
```

- `check_kafka` confirms that Python can reach the broker and exits with code 1 if it cannot.
- `create_topics` creates the eight business topics and their eight `.dlq` topics with 3 partitions and a replication factor of 1. Running it again leaves existing topics alone.
- `demo_events` publishes one `orders.created` test event and consumes it. It uses a temporary `orderflow.demo.*` topic and deletes that topic afterwards, so test data stays off the real topics.

Inspect topics and consumer groups from inside the container:

```powershell
docker exec orderflow-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec orderflow-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders.created
docker exec orderflow-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
```

### How events move

- `shared/events/envelope.py` defines the common event format and converts it to and from UTF-8 JSON bytes.
- `shared/events/producer.py` sends an event with a message key and waits for the broker to acknowledge it. It raises `PublishError` on failure.
- `shared/events/consumer.py` reads an event, calls a handler, and commits the offset only after the handler succeeds.

If the handler fails, the consumer retries it up to 3 times and waits longer after each failure: 0.5 seconds, then 1 second. The offset is committed only after a successful attempt.

If every attempt fails, or if the event is invalid, the consumer publishes a copy to `<topic>.dlq`, commits the original offset, and continues. The dead-letter payload records the consumer group, retry count, failure reason, and original message. If the dead-letter publish itself fails, the offset stays uncommitted and the consumer stops.

Inspect a dead-letter topic:

```powershell
docker exec -it orderflow-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.created.dlq --from-beginning
```

## Run the services

Start Kafka and create the topics first. Then open four terminals at the repository root, activate the virtual environment in each one, and start one service per terminal.

Order Service, from `services\order_service`:

```powershell
uvicorn app.main:app --reload --port 8000
```

Inventory Service, from `services\inventory_service`:

```powershell
uvicorn app.main:app --port 8001
```

Payment Service, from `services\payment_service`:

```powershell
uvicorn app.main:app --port 8002
```

Notification Service, from `services\notification_service`:

```powershell
uvicorn app.main:app --port 8003
```

Interactive API docs:

- Order Service: http://127.0.0.1:8000/docs
- Inventory Service: http://127.0.0.1:8001/docs
- Payment Service: http://127.0.0.1:8002/docs
- Notification Service: http://127.0.0.1:8003/docs

If another application already uses ports 8000 to 8003, start OrderFlow on free ports such as 8100 to 8103.

Each `/health` response should report `consumer` as `running`. The Order Service `/health` response should also report `outbox` as `running`.

### Order Service

The Order Service background consumer reads inventory and payment results and updates the order status. `payments.completed` moves the order to `CONFIRMED` and stores `orders.confirmed` in the outbox. `payments.failed` and `inventory.rejected` move it to `CANCELLED` and store `orders.cancelled`. A failed payment also stores `inventory.release`. Creating an order commits the order and its `orders.created` outbox row, then returns `201`. The outbox publisher polls every second and sends any row whose `published_at` is still empty.

### Inventory Service

The service starts a background consumer in the `inventory-service` group. When an `orders.created` event arrives:

1. It validates the event payload.
2. It locks the relevant `inventory` rows with `SELECT ... FOR UPDATE`, in `product_id` order. That order prevents deadlocks when two orders contain the same products in opposite item order.
3. If this order was already processed, it reuses the stored decision.
4. If every item is in stock, it moves the quantities from available to reserved. Otherwise it reserves nothing and records a rejection.
5. It commits the database transaction, publishes `inventory.reserved` or `inventory.rejected`, and then commits the Kafka offset.
6. An `inventory.release` event returns reserved stock to the available quantity. A repeated release does not return the stock twice.

To watch the result events:

```powershell
docker exec -it orderflow-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic inventory.reserved --from-beginning
docker exec orderflow-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group inventory-service
```

### Payment Service

The Payment Service is a local simulation. A payment record contains only IDs, the order amount, a status, and a simulated failure reason.

| Mode | Behavior |
| --- | --- |
| `success` | Every payment succeeds. |
| `failure` | Every payment fails with `simulated_decline`. |
| `limit` | Amounts above `PAYMENT_SIMULATION_MAX_AMOUNT` fail with `simulated_amount_limit_exceeded`. |
| `random` | Each payment fails with probability `PAYMENT_SIMULATION_FAILURE_RATE`. |

To try a failure for one session:

```powershell
$env:PAYMENT_SIMULATION_MODE = "failure"
uvicorn app.main:app --port 8002
```

The `payment-service` consumer reads `inventory.reserved`, stores one simulated payment for the order, and publishes `payments.completed` or `payments.failed`. A repeated event reuses the stored payment.

### Notification Service

The Notification Service records order outcomes in PostgreSQL. It does not send email or SMS.

The `notification-service` consumer reads `orders.confirmed` and `orders.cancelled`. Each event ID is stored once in `notifications` and in `processed_events`, so a repeated event does not create a second notification.

## API reference

Each service exposes its own HTTP API. The examples below use the default ports 8000 to 8003.

## Notification Service API

| Method | Path | Purpose | Status codes |
| --- | --- | --- | --- |
| `GET` | `/api/v1/notifications` | List notifications, newest first. Optional `order_id`, `limit`, `offset`. | 200, 422, 503 |
| `GET` | `/health` | Check PostgreSQL and whether the consumer is running. | 200, 503 |

`GET /api/v1/notifications` returns `{"items": [...], "total": 1, "limit": 20, "offset": 0}`. A recorded confirmation looks like this:

```json
{
  "id": 1,
  "event_id": "dddddddd-eeee-ffff-0000-111111111111",
  "order_id": 1,
  "customer_id": 42,
  "event_type": "orders.confirmed",
  "order_status": "CONFIRMED",
  "reason": null,
  "status": "RECORDED",
  "created_at": "2026-12-29T07:40:00.000000Z"
}
```

## Order Service API

| Method | Path | Purpose | Status codes |
| --- | --- | --- | --- |
| `POST` | `/api/v1/orders` | Create an order with `PENDING` status and store `orders.created` in the outbox. | 201, 422, 503 |
| `GET` | `/api/v1/orders` | List orders, newest first. Optional `customer_id`, `limit` (1-100, default 20), `offset`. | 200, 422, 503 |
| `GET` | `/api/v1/orders/{order_id}` | Retrieve one order and its items. | 200, 404, 422, 503 |
| `GET` | `/api/v1/orders/{order_id}/status` | Retrieve the current order status. | 200, 404, 422, 503 |
| `GET` | `/health` | Check PostgreSQL and whether the order consumer and outbox publisher are running. | 200, 503 |
| `GET` | `/health/kafka` | Check that the Kafka broker is reachable. | 200, 503 |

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

After inventory reserves stock, this status becomes `INVENTORY_RESERVED`. A successful simulated payment then makes it `CONFIRMED`. If inventory rejects the order, or the simulated payment fails, the status becomes `CANCELLED`.

### Health

`GET /health` returns `200 OK`:

```json
{"status": "ok", "service": "order-service", "consumer": "running", "outbox": "running"}
```

### Kafka health

`GET /health/kafka` asks Kafka for its cluster metadata and waits up to 3 seconds. It does not touch PostgreSQL.

When Kafka responds, it returns `200 OK`:

```json
{"status": "ok", "bootstrap_servers": "localhost:9092", "brokers": ["localhost:9092"]}
```

When Kafka cannot be reached, it returns `503 Service Unavailable`:

```json
{"status": "unavailable", "bootstrap_servers": "localhost:9092", "brokers": []}
```

### Errors

| Code | Meaning |
| --- | --- |
| 404 | The order does not exist: `{"detail": "Order 999 not found"}` |
| 422 | The request failed validation. The body lists each invalid field. |
| 503 | PostgreSQL is unavailable, or Kafka is unavailable for `/health/kafka`. Creating an order still returns `201` when Kafka is down, because the event waits in the outbox. |

## Inventory Service API

| Method | Path | Purpose | Status codes |
| --- | --- | --- | --- |
| `POST` | `/api/v1/products` | Create a product and its inventory row. | 201, 409, 422, 503 |
| `GET` | `/api/v1/products` | List products. Optional `limit` and `offset`. | 200, 422, 503 |
| `GET` | `/api/v1/products/{product_id}` | Retrieve one product. | 200, 404, 422, 503 |
| `GET` | `/api/v1/inventory/{product_id}` | Retrieve available and reserved stock. | 200, 404, 422, 503 |
| `POST` | `/api/v1/inventory/{product_id}/stock` | Add units to available stock. | 200, 404, 409, 422, 503 |
| `GET` | `/api/v1/reservations/{order_id}` | Retrieve the inventory decision for an order. | 200, 404, 422, 503 |
| `GET` | `/health` | Check PostgreSQL and whether the consumer is running. | 200, 503 |

`POST /api/v1/products` request:

```json
{"sku": "KB-01", "name": "Keyboard", "initial_quantity": 5}
```

Response `201 Created`:

```json
{
  "id": 1,
  "sku": "KB-01",
  "name": "Keyboard",
  "created_at": "2026-12-29T06:57:31.802140Z",
  "inventory": {
    "product_id": 1,
    "available_quantity": 5,
    "reserved_quantity": 0,
    "updated_at": "2026-12-29T06:57:31.802140Z"
  }
}
```

`GET /api/v1/products` returns `{"items": [...], "total": 1, "limit": 20, "offset": 0}`.

`GET /api/v1/inventory/1` after an order reserves 2 units:

```json
{"product_id": 1, "available_quantity": 3, "reserved_quantity": 2, "updated_at": "2026-12-29T06:57:32.031466Z"}
```

`POST /api/v1/inventory/1/stock` takes `{"quantity": 2}` and returns the updated inventory. A resulting total above 1,000,000 returns `409`.

`GET /api/v1/reservations/1`:

```json
[
  {
    "id": 1,
    "order_id": 1,
    "product_id": 1,
    "quantity": 2,
    "status": "RESERVED",
    "rejection_reason": null,
    "created_at": "2026-12-29T06:57:32.031466Z"
  }
]
```

`GET /health`:

```json
{"status": "ok", "service": "inventory-service", "consumer": "running"}
```

## Payment Service API

| Method | Path | Purpose | Status codes |
| --- | --- | --- | --- |
| `GET` | `/api/v1/payments/{order_id}` | Retrieve the simulated payment for an order. | 200, 404, 422, 503 |
| `GET` | `/api/v1/payments` | List payments, newest first. Optional `status`, `limit`, `offset`. | 200, 422, 503 |
| `GET` | `/health` | Check PostgreSQL and whether the consumer is running. | 200, 503 |

`GET /api/v1/payments/1`:

```json
{
  "id": 1,
  "order_id": 1,
  "customer_id": 42,
  "amount": "39.98",
  "status": "COMPLETED",
  "failure_reason": null,
  "created_at": "2026-12-29T07:10:00.000000Z"
}
```

`GET /api/v1/payments?status=FAILED` returns `{"items": [...], "total": 1, "limit": 20, "offset": 0}`.

## Sample requests

Create a product, place an order, and read the later status:

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8001/api/v1/products -ContentType "application/json" -Body '{"sku":"KB-01","name":"Keyboard","initial_quantity":5}'
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/api/v1/orders -ContentType "application/json" -Body '{"customer_id":42,"items":[{"product_id":1,"quantity":2,"unit_price":"19.99"}]}'
Invoke-RestMethod http://127.0.0.1:8000/api/v1/orders/1/status
Invoke-RestMethod http://127.0.0.1:8001/api/v1/inventory/1
Invoke-RestMethod http://127.0.0.1:8002/api/v1/payments/1
Invoke-RestMethod "http://127.0.0.1:8003/api/v1/notifications?order_id=1"
```

The create-order call returns `PENDING`. After the consumers catch up, the status should become `CONFIRMED` when payment simulation is in `success` mode.

## Order Service data model

Tables live in the `order_service` PostgreSQL schema.

- `orders`: identity primary key `id`, `customer_id`, `status`, `total_amount`, `created_at`, `updated_at`. Indexed on `(customer_id, id)` and `status`. A check constraint limits `status` to `PENDING`, `INVENTORY_RESERVED`, `CONFIRMED`, or `CANCELLED`.
- `order_items`: identity primary key `id`, foreign key `order_id` to `orders.id` with cascade delete, and a unique `(order_id, product_id)` pair. `product_id` is a plain value because products belong to the Inventory Service.
- `processed_events`: `event_id` primary key, `event_type`, and `processed_at`. The Order Service writes this row in the same transaction as the status change. A redelivery of that `event_id` does not update the order again and does not store a second result event.
- `outbox_events`: identity primary key `id`, unique `event_id`, `event_type`, `message_key`, JSON `payload`, `created_at`, and nullable `published_at`. Creating an order inserts `orders.created` here. Confirming or cancelling an order inserts the matching result events in the same transaction as the status change.

The background publisher is the only sender of Order Service events. If Kafka is unavailable, the unpublished rows stay in `outbox_events` and are sent on a later poll.

## Inventory Service data model

Tables live in the `inventory_service` PostgreSQL schema.

- `products`: identity primary key `id`, unique `sku`, `name`.
- `inventory`: `product_id` is both the primary key and a foreign key to `products`. Check constraints keep `available_quantity` and `reserved_quantity` from going negative.
- `inventory_reservations`: one row per product in an order's decision, with status `RESERVED`, `REJECTED`, or `RELEASED`. `(order_id, product_id)` is unique, so an order cannot reserve the same product twice. `product_id` references `products`; `order_id` is a plain value.
- `processed_events`: `event_id` primary key, `event_type`, and `processed_at`. The Inventory Service writes this row in the same transaction as the reservation or release. A redelivery of that `event_id` does not change stock again. It can still republish the stored decision if the first publish failed.

## Payment Service data model

`payment_service.payments` has an identity primary key `id`, a unique `order_id`, and indexes on `customer_id` and `status`. Check constraints require a positive amount, a `COMPLETED` or `FAILED` status, and a `failure_reason` only on failed payments.

`payment_service.processed_events` has `event_id` as the primary key, plus `event_type` and `processed_at`. The Payment Service writes this row in the same transaction as the simulated payment. A redelivery of that `event_id` does not create a second payment. It can still republish the stored result if the first publish failed.

## Notification Service data model

`notification_service.notifications` stores one row per final order event. `event_id` is unique.

`notification_service.processed_events` has `event_id` as the primary key, plus `event_type` and `processed_at`. The Notification Service writes this row in the same transaction as the notification. A redelivery of that `event_id` does not create a second notification.

## Check the full order lifecycle

Start Kafka, apply each service's migrations, and run the four services. Each `/health` response should report `consumer` as `running`. The Order Service `/health` response should also report `outbox` as `running`. Ports 8000 to 8003 are the defaults. If another application already uses those ports, start OrderFlow on free ports and point the check at them:

```powershell
$env:ORDER_SERVICE_URL = "http://127.0.0.1:8100"
$env:INVENTORY_SERVICE_URL = "http://127.0.0.1:8101"
$env:PAYMENT_SERVICE_URL = "http://127.0.0.1:8102"
$env:NOTIFICATION_SERVICE_URL = "http://127.0.0.1:8103"
```

With the Payment Service in `success` mode:

```powershell
python -m scripts.check_lifecycle
```

That check creates a product, places an order, and waits until the order is `CONFIRMED`, stock is reserved, payment is `COMPLETED`, and a confirmation notification is stored. It then places an order larger than the remaining stock and checks that the order is `CANCELLED` without a payment.

To check compensation, restart the Payment Service with `$env:PAYMENT_SIMULATION_MODE = "failure"` and run:

```powershell
python -m scripts.check_lifecycle --payment-failure
```

That order should become `CANCELLED`, the payment should be `FAILED`, the reserved stock should return, and the notification reason should be `simulated_decline`.

## Tests

Kafka tests, from the repository root:

```powershell
pytest -v
```

Integration tests create and delete a temporary topic. They are skipped if Kafka is not running. Use `pytest -m "not integration"` to run only the unit tests.

Service tests, from each service folder:

```powershell
cd services\order_service
pytest -v
cd ..\inventory_service
pytest -v
cd ..\payment_service
pytest -v
cd ..\notification_service
pytest -v
```

Each service's tests use the PostgreSQL database in `TEST_DATABASE_URL`, apply that service's migrations there, and clear its tables after each test. Pytest refuses to run if that database has the same name as the runtime database. The Order, Inventory, Payment, and Notification tests each include one Kafka flow test, which is skipped when Kafka is not running.

## Current limitations

- Inventory and Payment still publish their result events after committing their own database work. The transactional outbox is implemented on the Order Service.
- If a dead-letter publish fails, the consumer still stops and that service's `/health` returns `503`. The original offset stays uncommitted so the poison message is not lost.
- A redelivered Inventory or Payment event can still republish a stored result with a new `event_id`, so later consumers must tolerate duplicates.
- A rejection in which none of the products exists still leaves no reservation row. The Inventory Service records that `event_id`, so a later redelivery republishes `unknown_product` instead of evaluating the order again.
- Notifications are stored locally. No email or SMS provider is used.
- The client supplies `unit_price`. In a production system the price would come from a trusted catalog.
- There is no authentication.
