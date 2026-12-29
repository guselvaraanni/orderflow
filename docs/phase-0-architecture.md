# Phase 0 - Architecture and Kafka learning plan

This document records the design agreed before any service code is written.

## Problem

A customer order needs inventory reservation, payment, confirmation or cancellation, and notification. A single synchronous request that calls every dependency in process makes one slow or failed dependency fail the whole checkout.

OrderFlow splits those responsibilities into services that own their data and communicate with Apache Kafka events.

## Why Kafka here

Kafka is a durable, partitioned log.

- The Order Service can accept an order and return `PENDING` without waiting for inventory, payment, and notification.
- Inventory, payment, and notification can fail, restart, and catch up from their last committed offset.
- The same event can be consumed independently by more than one service through separate consumer groups.
- Events for one `order_id` can be kept in order by using that id as the message key.
- Failed messages can be retried and then moved to a dead-letter topic without blocking every other order forever.

Kafka does not give end-to-end exactly-once business processing by itself. OrderFlow uses at-least-once delivery and idempotent consumers.

## Service responsibilities

### Order Service

Owns order records and public order status.

- Create orders and order items.
- Retrieve one order, a customer's orders, and current status.
- Publish `orders.created`.
- Consume inventory and payment results.
- Confirm or cancel the order.
- Publish `inventory.release` when payment fails after a reservation.
- Publish `orders.confirmed` or `orders.cancelled` for notifications.

### Inventory Service

Owns products, stock, and reservations.

- Create and list products.
- Report stock for a product.
- Consume `orders.created` and reserve stock inside a database transaction with row-level locks.
- Publish `inventory.reserved` or `inventory.rejected`.
- Consume `inventory.release` and return reserved units.
- Ignore duplicate reservation attempts for the same order.

### Payment Service

Owns payment transactions.

- Consume `inventory.reserved`.
- Simulate success or failure locally.
- Persist one payment per order.
- Publish `payments.completed` or `payments.failed`.

### Notification Service

Owns notification history.

- Consume `orders.confirmed` and `orders.cancelled`.
- Persist notification records and status.
- Expose notification history through the API.

## Order status model

| Status | Meaning |
| --- | --- |
| `PENDING` | Order stored. Inventory has not finished. |
| `INVENTORY_RESERVED` | Stock reserved. Waiting for payment. |
| `CONFIRMED` | Payment succeeded. Final success. |
| `CANCELLED` | Inventory rejected or payment failed. Final failure. |

The create API returns `PENDING`. The client reads later status from `GET /api/v1/orders/{order_id}/status`.

## Distributed processing flow

### Happy path

1. Client sends `POST /api/v1/orders`.
2. Order Service validates the request, stores the order as `PENDING`, and writes `orders.created` to the outbox.
3. The Order Service outbox publisher sends `orders.created`.
4. Inventory Service consumes the event and checks availability.
5. If stock is available, Inventory reserves it and publishes `inventory.reserved`.
6. Order Service may move the order to `INVENTORY_RESERVED`.
7. Payment Service consumes `inventory.reserved` and simulates payment.
8. On success, Payment publishes `payments.completed`.
9. Order Service marks the order `CONFIRMED` and stores `orders.confirmed` in the outbox.
10. Notification Service records the confirmation.

### Inventory rejection

1. Inventory cannot reserve stock.
2. Inventory publishes `inventory.rejected`.
3. Order Service marks the order `CANCELLED` and stores `orders.cancelled` in the outbox.
4. No stock was reserved, so Inventory does not release anything.
5. Notification Service records the cancellation.

### Payment failure after reservation

1. Inventory already reserved stock.
2. Payment fails and publishes `payments.failed`.
3. Order Service marks the order `CANCELLED`.
4. Order Service stores `inventory.release` in the outbox.
5. Inventory returns the reserved units.
6. Order Service stores `orders.cancelled` in the outbox.
7. Notification Service records the cancellation.

That release is compensation in a choreography saga. Each service undoes its own work after seeing the failure event.

## Architecture diagram

```mermaid
flowchart LR
    Client[Client]
    Order[Order Service]
    Inventory[Inventory Service]
    Payment[Payment Service]
    Notify[Notification Service]
    Kafka[(Kafka localhost:9092)]
    DB[(PostgreSQL)]

    Client -->|REST| Order
    Client -->|REST| Inventory
    Client -->|REST| Payment
    Client -->|REST| Notify

    Order -->|orders.created| Kafka
    Kafka -->|orders.created| Inventory
    Inventory -->|inventory.reserved / rejected| Kafka
    Kafka -->|inventory.reserved| Payment
    Kafka -->|inventory.reserved / rejected| Order
    Payment -->|payments.completed / failed| Kafka
    Kafka -->|payment results| Order
    Order -->|inventory.release| Kafka
    Kafka -->|inventory.release| Inventory
    Order -->|orders.confirmed / cancelled| Kafka
    Kafka -->|final order events| Notify

    Order --- DB
    Inventory --- DB
    Payment --- DB
    Notify --- DB
```

See [architecture.svg](architecture.svg) for the Phase 0 SVG.

See [order-sequence.svg](order-sequence.svg), [order-rejected-sequence.svg](order-rejected-sequence.svg), and [order-payment-failed-sequence.svg](order-payment-failed-sequence.svg) for the implemented sequences.

## Sequence: successful order

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Order Service
    participant K as Kafka
    participant I as Inventory Service
    participant P as Payment Service
    participant N as Notification Service

    C->>O: POST /api/v1/orders
    O->>O: Store PENDING order and orders.created outbox row
    O-->>C: 201 PENDING
    O->>K: Outbox publishes orders.created
    K->>I: orders.created
    I->>I: Lock rows, reserve stock
    I->>K: inventory.reserved
    K->>O: inventory.reserved
    O->>O: Status INVENTORY_RESERVED
    K->>P: inventory.reserved
    P->>P: Simulate payment success
    P->>K: payments.completed
    K->>O: payments.completed
    O->>O: Store CONFIRMED and orders.confirmed outbox row
    O->>K: Outbox publishes orders.confirmed
    K->>N: orders.confirmed
    N->>N: Store notification
    C->>O: GET /api/v1/orders/{id}/status
    O-->>C: CONFIRMED
```

## Sequence: inventory rejection

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Order Service
    participant K as Kafka
    participant I as Inventory Service
    participant N as Notification Service

    C->>O: POST /api/v1/orders
    O->>O: Store PENDING order and orders.created outbox row
    O-->>C: 201 PENDING
    O->>K: Outbox publishes orders.created
    K->>I: orders.created
    I->>I: Stock unavailable
    I->>K: inventory.rejected
    K->>O: inventory.rejected
    O->>O: Store CANCELLED and orders.cancelled outbox row
    O->>K: Outbox publishes orders.cancelled
    K->>N: orders.cancelled
    N->>N: Store notification
    C->>O: GET /api/v1/orders/{id}/status
    O-->>C: CANCELLED
```

## Sequence: payment failure compensation

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Order Service
    participant K as Kafka
    participant I as Inventory Service
    participant P as Payment Service
    participant N as Notification Service

    K->>I: orders.created
    I->>I: Lock rows, reserve stock
    I->>K: inventory.reserved
    K->>O: inventory.reserved
    O->>O: Status INVENTORY_RESERVED
    K->>P: inventory.reserved
    P->>P: Simulate payment failure
    P->>K: payments.failed
    K->>O: payments.failed
    O->>O: Store CANCELLED, inventory.release, and orders.cancelled
    O->>K: Outbox publishes inventory.release
    K->>I: inventory.release
    I->>I: Return reserved stock
    O->>K: Outbox publishes orders.cancelled
    K->>N: orders.cancelled
    N->>N: Store cancellation notification
    C->>O: GET /api/v1/orders/{id}/status
    O-->>C: CANCELLED
```

## Database ownership

One PostgreSQL server is used for local development. Each service uses its own schema and never writes another service's tables. There are no cross-service foreign keys. Product ids stored on order items are logical references only. See [database-er.svg](database-er.svg).

### `order_service`

| Table | Key design |
| --- | --- |
| `orders` | `id` PK. `customer_id` indexed. `status` indexed. |
| `order_items` | `id` PK. `order_id` FK to `orders`. |
| `processed_events` | `event_id` PK. Prevents duplicate event handling. |
| `outbox_events` | Added in Phase 7. |

### `inventory_service`

| Table | Key design |
| --- | --- |
| `products` | `id` PK. Unique SKU. |
| `inventory` | `product_id` PK and FK to `products`. `available_quantity`, `reserved_quantity`. |
| `inventory_reservations` | `id` PK. Unique `(order_id, product_id)` so one order cannot reserve the same product twice. Status `RESERVED`, `REJECTED`, or `RELEASED`. |
| `processed_events` | `event_id` PK. |

### `payment_service`

| Table | Key design |
| --- | --- |
| `payments` | `id` PK. Unique `order_id` so one order cannot be charged twice. |
| `processed_events` | `event_id` PK. |

### `notification_service`

| Table | Key design |
| --- | --- |
| `notifications` | `id` PK. Indexed `order_id`. Unique `event_id` so one event creates one notification. |
| `processed_events` | `event_id` PK. |

## Consistency model

OrderFlow is eventually consistent.

After `POST /orders` returns, the order row exists as `PENDING`. Inventory, payment, and notification rows appear later as consumers catch up. A client that reads immediately may see `PENDING` even though reservation is already in progress.

That is expected. The status endpoint is the source of truth for the order's public state.

## Dual-write problem (solved in Phase 7)

Until the transactional outbox exists, Order Service will:

1. Commit the order row.
2. Publish `orders.created` to Kafka.

If the process crashes between those steps, the order exists and no event is published. Inventory never starts. Phase 7 stores the event in `outbox_events` in the same database transaction as the order, then a publisher sends it later. Phase 7.1 adds that table and writes `orders.created` with the order. Phase 7.2 adds a background publisher for unpublished rows. Phase 7.3 stops publishing `orders.created` in the create-order request. Phase 7.4 stores `orders.confirmed`, `orders.cancelled`, and `inventory.release` in the same transaction as the status change.

Phase 0 through Phase 6 intentionally use the simpler publish-after-commit path so the Kafka workflow can be understood first.

## Delivery guarantees

| Layer | Guarantee |
| --- | --- |
| Kafka producer with acks | The broker accepted the message, subject to producer retry settings. |
| Kafka consumer | At-least-once if offsets are committed after successful processing. |
| Business processing | Effectively once only if consumers are idempotent. |

Duplicates happen when a consumer processes a message, commits the database work, and crashes before committing the offset. Kafka redelivers. `processed_events` and unique business keys make the second delivery a no-op.

## Planned folder structure

```text
orderflow/
    services/
        order_service/
        inventory_service/
        payment_service/
        notification_service/
    shared/
        events/
        logging/
    docs/
        architecture.svg
        database-er.svg
        order-sequence.svg
        order-rejected-sequence.svg
        order-payment-failed-sequence.svg
        kafka-topics.md
        phase-0-architecture.md
        phase-8-locking.md
    scripts/
        create_topics.py
    .env.example
    .gitignore
    README.md
```

Service code is not created in Phase 0.

## Roadmap

| Phase | Outcome |
| --- | --- |
| 0 | Architecture, topics, database ownership, diagrams. |
| 1 | Order Service REST API, PostgreSQL, Alembic, `PENDING` orders. |
| 2 | Kafka connectivity, topics, producer, consumer, JSON events. |
| 3 | Inventory reservation from `orders.created`. |
| 4 | Payment simulation from `inventory.reserved`. |
| 5 | Order confirmation, cancellation, compensation, notifications. |
| 6 | Retries, dead-letter topics, idempotent consumers. |
| 7 | Transactional outbox. |
| 8 | Concurrent reservation tests and locking review. |
| 9 | Full tests, README, remaining SVG diagrams. |

Phase 8 and Phase 9 are split into smaller steps:

| Step | Outcome |
| --- | --- |
| 8.1 | Locking review and concurrent overlapping-product reservation test. |
| 8.2 | Concurrent reservation and release tests. |
| 8.3 | Concurrent restock and reservation tests. |
| 8.4 | Concurrent order status update tests. |
| 9.1 | Full test run across services and remaining gaps. |
| 9.2 | Database ER SVG. |
| 9.3 | Order sequence SVGs. |
| 9.4 | Final README pass. |
