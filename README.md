# OrderFlow - Distributed Order Management System

OrderFlow is a learning project for distributed backend engineering with FastAPI, PostgreSQL, and Apache Kafka.

**Current status:** Phase 2 complete. The Order Service can create and retrieve orders stored in PostgreSQL. Shared Kafka producer and consumer modules are ready, and the OrderFlow topics can be created locally. The Order Service does not publish events yet, so every order stays `PENDING`.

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
                main.py          FastAPI app, health checks, error handlers
                config.py        Settings loaded from .env
                database.py      SQLAlchemy engine and sessions
                api/             HTTP routes
                schemas/         Request and response models
                services/        Order business logic
                models/          orders and order_items tables
                kafka/           Kafka connectivity check
            alembic/             Database migrations
            alembic.ini
            tests/
            pytest.ini
            requirements.txt
    shared/
        events/              Event envelope, topics, connection, producer, consumer
        logging/             Logging setup
    scripts/
        check_kafka.py
        create_topics.py
        demo_events.py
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
| `TEST_DATABASE_URL` | Separate PostgreSQL database used only by pytest. |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address. Defaults to `localhost:9092`. |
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

Run these commands from the repository root with the virtual environment active. If you have not installed the Order Service dependencies, run `pip install -r requirements.txt` first.

```powershell
python -m scripts.check_kafka
python -m scripts.create_topics
python -m scripts.demo_events
```

- `check_kafka` confirms that Python can reach the broker and exits with code 1 if it cannot.
- `create_topics` creates the eight business topics with 3 partitions and a replication factor of 1. Running it again leaves existing topics alone.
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

If an event is invalid or its handler fails, the consumer raises the error and leaves the offset uncommitted, so the event is delivered again after a restart. Retries and dead-letter topics are planned for Phase 6.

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

### Health

`GET /health` returns `200 OK`:

```json
{"status": "ok", "service": "order-service"}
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
| 503 | PostgreSQL is unavailable, or Kafka is unavailable for `/health/kafka`. |

## Order Service data model

Tables live in the `order_service` PostgreSQL schema.

- `orders`: identity primary key `id`, `customer_id`, `status`, `total_amount`, `created_at`, `updated_at`. Indexed on `(customer_id, id)` and `status`. A check constraint limits `status` to `PENDING`, `INVENTORY_RESERVED`, `CONFIRMED`, or `CANCELLED`.
- `order_items`: identity primary key `id`, foreign key `order_id` to `orders.id` with cascade delete, and a unique `(order_id, product_id)` pair. `product_id` is a plain value because products belong to the Inventory Service.

The order and its items are inserted in one database transaction.

## Tests

Kafka tests, from the repository root:

```powershell
pytest -v
```

Integration tests create and delete a temporary topic. They are skipped if Kafka is not running. Use `pytest -m "not integration"` to run only the unit tests.

Order Service tests, from `services\order_service`:

```powershell
pytest -v
```

The tests run against the PostgreSQL database in `TEST_DATABASE_URL`, apply the Alembic migrations there, and clear the order tables after each test. Pytest refuses to run if that database has the same name as the runtime database.

## Current limitations

- Kafka is exercised by the demo script and tests. Creating an order does not publish an event yet.
- Failed or invalid messages stop the consumer. Retries and dead-letter topics come in Phase 6.
- The client supplies `unit_price`. In a production system the price would come from a trusted catalog.
- There is no authentication.

## Next step

Phase 3 adds the Inventory Service and uses these Kafka modules to reserve stock when an order is created.
