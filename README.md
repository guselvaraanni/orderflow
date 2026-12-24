# OrderFlow - Distributed Order Management System

OrderFlow is a learning project for distributed backend engineering with FastAPI, PostgreSQL, and Apache Kafka.

**Current status:** Phase 0 complete. Architecture is designed. Service code starts in Phase 1 after approval.

## What this project teaches

When a customer places an order, inventory, payment, confirmation, and notification must all happen. Doing that work in one synchronous request couples every dependency to the HTTP call.

OrderFlow splits the work across four services:

- Order Service
- Inventory Service
- Payment Service
- Notification Service

The services own their own data and communicate asynchronously through Kafka.

## Phase 0 documents

- [Architecture and learning plan](docs/phase-0-architecture.md)
- [Kafka topics and event contracts](docs/kafka-topics.md)
- [Architecture diagram](docs/architecture.svg)

![OrderFlow architecture](docs/architecture.svg)

## Local assumptions

- Kafka bootstrap server: `localhost:9092`
- Kafka is started separately. This repository does not install or manage Docker.
- PostgreSQL is local. Services will use separate schemas on one server.
- No Redis, RabbitMQ, Kubernetes, or cloud services in the initial implementation.

## Next step

Phase 1 builds the Order Service foundation: FastAPI, PostgreSQL, SQLAlchemy, Alembic, order models, and create/retrieve APIs that return `PENDING`.
