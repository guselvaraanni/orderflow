# Phase 8 - Locking review

Phase 8 checks that concurrent work cannot oversell stock, double-charge, or deadlock. Phase 8.1 records the locks already in the code and adds a test for overlapping multi-product reservations. Phase 8.2 adds concurrent reservation and release tests. Phase 8.3 adds concurrent restock and reservation tests. Phase 8.4 adds concurrent order status update tests.

## Why locks are needed

Two orders can arrive at the same time and ask for the last units of the same product. Without a lock, both transactions can read `available_quantity = 1`, both decide the stock is enough, and both reserve it.

PostgreSQL `SELECT ... FOR UPDATE` makes the second transaction wait until the first commits. The second transaction then reads the updated quantity and rejects the order if stock is gone.

## Inventory reservation

`reserve_for_order` locks inventory rows in `product_id` order:

1. Sort the requested product ids.
2. `SELECT ... FROM inventory WHERE product_id IN (...) ORDER BY product_id FOR UPDATE`.
3. Re-check `processed_events` and any existing reservation for this order.
4. Reserve or reject, then commit.

Sorting matters when two orders contain the same products in opposite item order. If one transaction locked product 2 then product 1, and the other locked product 1 then product 2, each could hold the row the other needs. That is a deadlock. Locking in `product_id` order makes both transactions request the rows in the same sequence.

The unique `(order_id, product_id)` reservation key is a second guard. If two deliveries of the same order race past the first check, the second insert fails and the stored decision is reused.

## Inventory release

`release_for_order` uses the same stock-lock order:

1. Load the order's reservation rows.
2. Lock those `inventory` rows in `product_id` order.
3. Lock the reservation rows.
4. Return quantities only for rows still `RESERVED`.

A repeated release sees `RELEASED` and changes nothing. Concurrent releases of the same order wait on the stock lock, then only the first release returns the quantity. Concurrent reservation and release must keep `available_quantity + reserved_quantity` equal to the starting stock, and `reserved_quantity` must match the sum of rows still `RESERVED`.

## Stock updates

`add_stock` locks the single inventory row before increasing `available_quantity`. A reservation that is already waiting on that row then sees the new quantity after the restock commits. Concurrent restocks wait on the same lock, so every addition is kept. A restock and a reservation can finish in either order: the reservation succeeds only if it reads the stock after the restock, or if the starting quantity was already enough. In both cases `available_quantity + reserved_quantity` equals the starting stock plus every restock.

## Order status updates

The Order Service locks the order row with `SELECT ... FOR UPDATE` before changing status. Two result events for the same order cannot confirm and cancel it at the same time. `processed_events` still makes a redelivery of the same `event_id` a no-op.

If `payments.completed` and `payments.failed` arrive together, the lock makes one of them run first. The second event then sees `CONFIRMED` or `CANCELLED` and leaves that final status unchanged. The outbox stores only the result events for the status that won.
