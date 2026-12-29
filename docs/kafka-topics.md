# Kafka topics and event contracts

This document is the Kafka contract for OrderFlow. The Notification Service records `orders.confirmed` and `orders.cancelled`. Payload models are in `shared/events/payloads.py`.

Bootstrap server: `localhost:9092`

Serialization: UTF-8 JSON

Message key: `order_id` as a string for every order-lifecycle event. Kafka hashes the key and sends all events for one order to the same partition. That preserves per-order ordering. Different orders can be processed in parallel on different partitions.

Starting partition count for local development: **3** per business topic. This is enough to observe consumer-group assignment without overcomplicating local inspection.

Replication factor: **1** for a single local broker.

## Common event envelope

```json
{
  "event_id": "3f0c9d2e-6a11-4c0b-9f2a-1c8e7b6d4a90",
  "event_type": "orders.created",
  "event_version": 1,
  "occurred_at": "2026-12-24T07:10:00.000Z",
  "payload": {}
}
```

| Field | Purpose |
| --- | --- |
| `event_id` | Unique UUID for this event instance. Each consumer stores it in `processed_events` so a redelivery is ignored. |
| `event_type` | Business name. Matches the topic for business events. The demo and tests reuse `orders.created` on temporary topics. |
| `event_version` | Schema version. Start at `1`. |
| `occurred_at` | UTC ISO-8601 timestamp of when the producing service accepted the business fact. |
| `payload` | Event-specific body. |

Every field is required when an event is received. Consumers reject events that fail validation.

The envelope is implemented in `shared/events/envelope.py`. Create the business topics and dead-letter topics with `python -m scripts.create_topics`.

## Business topics

| Topic | Producer | Consumers | Purpose |
| --- | --- | --- | --- |
| `orders.created` | Order Service | Inventory Service | A new order was persisted with `PENDING` status. Inventory must try to reserve stock. |
| `inventory.reserved` | Inventory Service | Payment Service, Order Service | Stock was reserved. Payment may start. Order may record that inventory succeeded. |
| `inventory.rejected` | Inventory Service | Order Service | Stock could not be reserved. Order must cancel. No release is needed. |
| `payments.completed` | Payment Service | Order Service | Simulated payment succeeded. Order must confirm. |
| `payments.failed` | Payment Service | Order Service | Simulated payment failed. Order must cancel and request inventory compensation. |
| `inventory.release` | Order Service | Inventory Service | Compensation command: return previously reserved stock after payment failure. |
| `orders.confirmed` | Order Service | Notification Service | Final success. Notification records the confirmation. |
| `orders.cancelled` | Order Service | Notification Service | Final failure. Notification records the cancellation and reason. |

Notification Service consumes final order events, not payment or inventory internals. That keeps notification history aligned with the order's public status.

## Dead-letter topics (Phase 6)

Each consumer group that processes a business topic gets a matching dead-letter topic:

| Dead-letter topic | Used when |
| --- | --- |
| `orders.created.dlq` | Inventory Service cannot process an `orders.created` message after retries. |
| `inventory.reserved.dlq` | Payment Service or Order Service cannot process `inventory.reserved` after retries. |
| `inventory.rejected.dlq` | Order Service cannot process `inventory.rejected` after retries. |
| `payments.completed.dlq` | Order Service cannot process `payments.completed` after retries. |
| `payments.failed.dlq` | Order Service cannot process `payments.failed` after retries. |
| `inventory.release.dlq` | Inventory Service cannot process `inventory.release` after retries. |
| `orders.confirmed.dlq` | Notification Service cannot process `orders.confirmed` after retries. |
| `orders.cancelled.dlq` | Notification Service cannot process `orders.cancelled` after retries. |

A dead-letter message uses the same envelope as business events. `event_type` is the dead-letter topic name. The payload includes `consumer_group`, `retry_count`, `failure_reason`, the original topic coordinates, the original envelope when it could be parsed, and the raw `original_value`. Dead-letter topics are for inspection and later replay. They are not part of the happy path.

Create the business topics and their dead-letter topics with `python -m scripts.create_topics`.

## Consumer groups

| Consumer group | Service | Topics |
| --- | --- | --- |
| `order-service` | Order Service | `inventory.reserved`, `inventory.rejected`, `payments.completed`, `payments.failed` |
| `inventory-service` | Inventory Service | `orders.created`, `inventory.release` |
| `payment-service` | Payment Service | `inventory.reserved` |
| `notification-service` | Notification Service | `orders.confirmed`, `orders.cancelled` |

Each service has its own group. Kafka delivers a copy of each message to every group. Inside one group, partitions are split across consumer instances.

## Offset commit rule

Do not commit a consumer offset until the database transaction for that message has committed.

If the process crashes after the database commit and before the offset commit, Kafka redelivers the message. Idempotent handling makes that redelivery safe.

If the offset were committed first, a crash could skip the business work forever.

The exception is a poison message. After it is stored on the dead-letter topic, the original offset is committed so later messages can be processed.

## Retry policy (Phase 6)

- Transient failures (database unavailable, broker timeout): retry with backoff, default **3** attempts. Phase 6.1 implements these retries in `shared/events/consumer.py`.
- Permanent failures (invalid JSON, missing required fields, unknown event version): do not retry. Phase 6.2 copies them to the dead-letter topic.
- After the retry limit: publish the failed message to the dead-letter topic, then commit the original offset so the consumer can move forward. If the dead-letter publish fails, the original offset stays uncommitted.

There is no infinite retry loop.

## Payload examples

### `orders.created`

```json
{
  "event_id": "3f0c9d2e-6a11-4c0b-9f2a-1c8e7b6d4a90",
  "event_type": "orders.created",
  "event_version": 1,
  "occurred_at": "2026-12-24T07:10:00.000Z",
  "payload": {
    "order_id": 1001,
    "customer_id": 42,
    "total_amount": "39.98",
    "items": [
      {
        "product_id": 7,
        "quantity": 2,
        "unit_price": "19.99"
      }
    ]
  }
}
```

### `inventory.reserved`

```json
{
  "event_id": "9a1b2c3d-4e5f-6789-abcd-ef0123456789",
  "event_type": "inventory.reserved",
  "event_version": 1,
  "occurred_at": "2026-12-24T07:10:01.120Z",
  "payload": {
    "order_id": 1001,
    "customer_id": 42,
    "reservation_ids": [501],
    "total_amount": "39.98",
    "items": [
      {
        "product_id": 7,
        "quantity": 2
      }
    ]
  }
}
```

### `inventory.rejected`

```json
{
  "event_id": "11111111-2222-3333-4444-555555555555",
  "event_type": "inventory.rejected",
  "event_version": 1,
  "occurred_at": "2026-12-24T07:10:01.120Z",
  "payload": {
    "order_id": 1001,
    "customer_id": 42,
    "reason": "insufficient_stock",
    "items": [
      {
        "product_id": 7,
        "requested_quantity": 2,
        "available_quantity": 0
      }
    ]
  }
}
```

`reason` is `insufficient_stock` or `unknown_product`. The `items` list includes every requested item and the stock seen when the decision was made.

### `payments.completed`

```json
{
  "event_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
  "event_type": "payments.completed",
  "event_version": 1,
  "occurred_at": "2026-12-24T07:10:02.400Z",
  "payload": {
    "order_id": 1001,
    "customer_id": 42,
    "payment_id": 88,
    "amount": "39.98",
    "status": "COMPLETED"
  }
}
```

### `payments.failed`

```json
{
  "event_id": "bbbbbbbb-cccc-dddd-eeee-ffffffffffff",
  "event_type": "payments.failed",
  "event_version": 1,
  "occurred_at": "2026-12-24T07:10:02.400Z",
  "payload": {
    "order_id": 1001,
    "customer_id": 42,
    "payment_id": 89,
    "amount": "39.98",
    "status": "FAILED",
    "reason": "simulated_decline"
  }
}
```

`reason` is `simulated_decline` or `simulated_amount_limit_exceeded`.

### `inventory.release`

```json
{
  "event_id": "cccccccc-dddd-eeee-ffff-000000000000",
  "event_type": "inventory.release",
  "event_version": 1,
  "occurred_at": "2026-12-24T07:10:03.010Z",
  "payload": {
    "order_id": 1001,
    "reason": "payment_failed"
  }
}
```

### `orders.confirmed`

```json
{
  "event_id": "dddddddd-eeee-ffff-0000-111111111111",
  "event_type": "orders.confirmed",
  "event_version": 1,
  "occurred_at": "2026-12-24T07:10:03.200Z",
  "payload": {
    "order_id": 1001,
    "customer_id": 42,
    "status": "CONFIRMED"
  }
}
```

### `orders.cancelled`

```json
{
  "event_id": "eeeeeeee-ffff-0000-1111-222222222222",
  "event_type": "orders.cancelled",
  "event_version": 1,
  "occurred_at": "2026-12-24T07:10:03.200Z",
  "payload": {
    "order_id": 1001,
    "customer_id": 42,
    "status": "CANCELLED",
    "reason": "payment_failed"
  }
}
```

Money values are strings in events so decimal amounts are not rounded by JSON numbers.
