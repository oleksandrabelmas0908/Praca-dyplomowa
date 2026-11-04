# Plan

## Threadpool (TASK-7)

With `DB_DRIVER=sync`, FastAPI runs the plain `def` handlers in AnyIO's threadpool. Its size is
set per Uvicorn worker process by `THREADPOOL_SIZE`, which defaults to **40, AnyIO's own
default**. The E1 baseline keeps 40.

## Redis cache (TASK-8)

### Instance

`redis-cache`, Redis 8.10.2, `maxmemory 64mb`, `maxmemory-policy allkeys-lru`, no RDB snapshots
and no AOF. It is a separate instance from the future Celery broker, because a cache evicts under
memory pressure and a broker must never do that.

### Why 64 MB

One cached product takes about 1.8 kB in Redis, so 64 MB holds about **32,600 of the 100,000
seeded products, roughly one third**, when it holds nothing else (measured by requesting 50,000
distinct products: 32,620 keys remained, 17,368 evicted). List entries are much larger: 41 kB
for `limit=20` and 197 kB for `limit=100`. They compete for the same 64 MB, so fewer products
fit when lists are cached too.

Under sustained load Redis stays at the limit and evicts rather than growing. After 61,200
requests over 60,000 distinct products plus list pages, memory use was 67.0 MB of 67.1 MB and
50,152 keys had been evicted.

### Key scheme

| Key | Holds | Invalidation |
|---|---|---|
| `product:{id}` | one product, as served by `GET /catalog/products/{id}` | deleted by `PATCH /catalog/products/{id}`, otherwise TTL |
| `product_list:{sha256}` | one list response, as served by `GET /catalog/products` | TTL only |

The list hash covers `category`, `min_price`, `max_price`, `limit` and `offset` as a JSON object
with sorted keys. Unset filters are left out, and prices are normalised so that `100` and `100.00`
give the same key. The order of parameters in the query string therefore does not matter.

The value is the response JSON exactly as served, so a hit returns it without touching Pydantic.

### Expiry and staleness

Every write sets the TTL from `CACHE_TTL_SECONDS`. List keys are never invalidated: finding the
lists that contain an updated product would mean tracking list membership, which is not worth it
for a service whose writes are rare and whose experiment is about reads.

The staleness this allows:

- After a product is updated, a cached list can show its old values for up to
  `CACHE_TTL_SECONDS`.
- A single product is normally fresh on the next read. Its key can still be stale for up to
  `CACHE_TTL_SECONDS` if a read that missed before the update commits writes the old value back
  after the delete. This is the usual cache-aside race.
- `make seed` reloads the products table without touching Redis. Clear `redis-cache` or wait one
  TTL after reseeding.

### Switching the cache off

With `CACHE_ENABLED=false`, no Redis client is created, so there is no connection and no round
trip, and the handlers run the same database path as before the cache existed.

## Celery broker (TASK-9)

### Two Redis instances

| | `redis-cache` | `redis-broker` |
|---|---|---|
| Holds | cached responses | queued Celery tasks |
| `maxmemory` | 64 MB | 128 MB |
| `maxmemory-policy` | `allkeys-lru` | `noeviction` |
| Persistence | none | append-only file, fsync every second, named volume |

The two need opposite behaviour when memory runs out. A cache that drops keys just takes a few
extra database reads. A broker that drops keys silently loses tasks, which were accepted and will
never run. With `noeviction` a full broker refuses writes: the publish raises
`command not allowed when used memory > 'maxmemory'`, and every task already queued stays. For
billing a refused publish leaves the invoice `pending` (see TASK-20). Measured by filling the
broker to 128 MB: the publish was refused, `evicted_keys` stayed 0, and the 7 tasks already queued
were all processed afterwards.

A queued invoice task of 3 lines takes about 1.65 kB (100 queued: 165,498 bytes), so 128 MB holds
about 81,000; a task carries its order lines, so longer invoices take more. Redis does not count
its append-only file buffer against `maxmemory`, and rewriting that file forks the process, so the
container limit is 512 MB.

### Delivery guarantees

- `task_acks_late`: a task is acknowledged after it returns, not when it is received.
- Redis has no real acknowledgements. Kombu keeps every delivered message in the `unacked` hash
  and puts it back on the queue once it is older than the **visibility timeout of 120 s**.
  Kombu checks only every 100 s, so a task whose worker was killed comes back minutes after
  delivery (measured: 192 s, and 260 s for an invoice, see TASK-21). It is not redelivered
  when the worker restarts.
- The visibility timeout must be longer than the longest task plus the longest retry countdown
  (32 s), or a task that is still running is delivered a second time. A 500-line invoice renders
  in about 1.2 s. The task is idempotent (see TASK-19), so a duplicate costs only CPU.
- `worker_prefetch_multiplier=1`: each process holds only the task it is running. A killed
  worker strands at most `CELERY_CONCURRENCY` tasks, and replicas added with `--scale` find the
  backlog still in Redis instead of buffered in the first worker.
- A prefork child that dies mid-task (for example OOM-killed) while its worker survives fails the
  task with `WorkerLostError`. It is not requeued, because a task that kills one child would kill
  every child it was redelivered to. Whether billing then marks the invoice `failed` has not been
  measured.

Retries and permanent failures of `generate_invoice_pdf`: see TASK-21.

### Flower

Flower starts with the monitoring (`OBS=true`, see Compose files and OBS) on
`127.0.0.1:${FLOWER_PORT}`, watching db 0 of `redis-broker`. Flower needs task events and switches
them on in every worker it finds (`Events of group {task} enabled by remote` in the worker log).
Each task then publishes received, started and succeeded or failed events to `redis-broker`,
broker traffic that a measured run should not include. Events stay on after Flower stops, until
the worker restarts, so before a measured run with Flower stopped, restart `billing-worker`.

Tasks still waiting in the queue are not in Flower's task list, because that needs `task-sent`
events from `billing`, which are off. The broker page shows the queue length instead. The REST
API under `/api` answers 401 because no authentication is configured; the web UI does not use
it. The port is bound to localhost because Flower can shut down workers.

## Worker metrics (TASK-10)

### Where they come from

`shared/celery_metrics.py` collects everything through Celery signals; importing it registers
them. `before_task_publish` writes `published_at` (Unix time) into the task headers, `task_prerun`
observes the queue wait from it, `task_postrun` the duration and successes, `task_retry` and
`task_failure` the other two outcomes.

Prefork runs every task, and so every task signal, in a pool child, never in the parent. Each
child tries to bind port 9000 at `worker_process_init`; the first one serves `/metrics` from its own
registry and polls the queue depth, the others skip. **With `CELERY_CONCURRENCY=1` the metrics
cover every task of the container; above 1 they cover only that one child's tasks** (measured with
2: two of four tasks counted). Scaling therefore goes through replicas, each scraped on its own.
A task whose child is killed fails in the parent (`WorkerLostError`), so that failure is not
counted either.

The port is reachable on the `shop` network only (`billing-worker:9000`), not from the host.
Prometheus scrapes every replica (see TASK-23).

### Buckets

| Histogram | Range | Why |
|---|---|---|
| `celery_task_duration_seconds` | 10 ms to 30 s | an invoice renders in 24 ms (1 line) to about 1.2 s (500 lines) |
| `celery_task_queue_wait_seconds` | 5 ms to 300 s | near zero while idle, minutes under backlog; a task redelivered after its worker was killed waits 120 to 260 s |

### Queue wait caveats

- Publisher and worker are separate processes, so the wait is only right if their clocks agree.
  All containers run on one host and share its clock. If publisher and worker ever run on two
  machines, the wait includes the offset between their clocks.
- A retry is published again with its backoff countdown, so the wait of a retried run includes
  that countdown (measured: four retries, 10 s of countdown, 10.1 s of wait).

### Queue depth

A thread in the serving child reads `LLEN` of every queue the worker consumes from `redis-broker`
every `QUEUE_DEPTH_INTERVAL_SECONDS` (default 5). Nothing serves the gauge while the worker
container is stopped, so the Celery dashboard reads the depth from redis-exporter instead (see
TASK-25). To watch a backlog build in the worker's own gauge, stop consumption:
`celery -A billing.tasks control cancel_consumer cpu`, then `add_consumer cpu` (measured in
TASK-21).

## Orders (TASK-11)

### Unit price from the products table

Each line in `POST /orders` has only `product_id` and `quantity`. Orders reads `price` for every
line from `products` and copies it into `order_lines.unit_price`, in the same transaction that
writes the order, so a later price change does not alter an order already placed. It reads the
table directly instead of calling catalog's API: every service shares one database, so this adds
one primary-key query to the write path and no second service. A `product_id` that is not in
`products` rejects the whole order with 422, and nothing is written.

## Outbox (TASK-12)

### Write path

`POST /orders` flushes the order to get its ID, then adds one `outbox_events` row in the same
transaction: topic `order.created`, `message_key` the order ID, `payload` the full event envelope
as JSONB. `occurred_at` in the envelope, `orders.created_at` and `outbox_events.created_at` are the
same value, Postgres `now()`, which is the start of the request's transaction (the price lookup).
The outbox lag therefore also includes the request's own few milliseconds in the database.

Measured: with a check constraint that rejects every outbox row, `POST /orders` returned 500 and
left no order, no order lines and no outbox row.

### Poller

Every Uvicorn worker process runs one poller, started in the lifespan next to the gauge and
cleanup loops. A pass is one transaction: claim up to 100 of the oldest undispatched rows with
`FOR UPDATE SKIP LOCKED`, hand them all to the producer in ID order, wait for every confirmation,
mark the confirmed ones with one `UPDATE`, commit. The row locks last until the commit, so a
second poller skips those rows instead of publishing them again. After a pass that claimed fewer
than 100 rows the poller sleeps `OUTBOX_POLL_INTERVAL_SECONDS` (0.1 s); after a full batch it
starts the next pass at once, so a backlog is not capped at 100 rows per interval.

`dispatched_at` comes from the orders container's clock after the confirmation, `created_at` from
Postgres. Both run on one host and share its clock, the same caveat as the Celery queue wait.

### Ordering

Within a pass rows are sent in ID order, and aiokafka keeps at most one request in flight per
partition, so a partition receives them in that order. If a send fails, the rest of the batch is
left for the next pass, so no later row overtakes it. The price is that a row Kafka never
accepts holds back every row behind it. It is never dropped, and the error log after 5 failures is
how it shows up.

Across pollers this is not guaranteed: two pollers could each claim a row with the same key and
publish them in either order. Orders writes exactly one row per order (`order.created`), so this
cannot happen today. It has to be revisited if orders ever emits a second event per order.

### Failures

- A failed publish leaves `dispatched_at` NULL and logs a warning with `outbox_event_id` and
  `correlation_id`; from the 5th failure of the same row it is an error. The count is kept in
  process memory, so a restart resets it and several workers split it between their pollers.
- A pass that claimed rows but published none, or that failed on the database, is followed by a
  backoff: poll interval × 2ⁿ, capped at 30 s. Kafka unreachable at startup gets the same backoff
  around starting the producer; the API is not affected.
- aiokafka fails a send only after `request_timeout_ms` (default 40 s), so while Kafka is down
  each pass takes about 40 s and holds its transaction, its row locks and one pool connection for
  that long. aiokafka also logs `Unable to update metadata` at error level every 100 ms while sends
  are pending.

Measured with Kafka stopped at 10:38:25: 31 orders were accepted (6 ms per `POST`), passes failed
every ~40 s, the oldest row's 5th failure at 10:41:49 was logged at error, and
`outbox_undispatched_events` stayed at 31. Kafka was started at 10:42:02; the 31 events were
published by 10:42:05, each exactly once, and the gauge went back to 0.

### Retention

Every 60 s each worker deletes dispatched rows older than `OUTBOX_RETENTION_SECONDS` (24 h),
1000 per transaction, with `SKIP LOCKED` so workers do not wait on each other. An undispatched row
has `dispatched_at` NULL and never matches the age condition. There is no index on
`dispatched_at`, so every cleanup pass is a sequential scan over the rows the window holds.

Measured with a 30 s window and Kafka stopped: one cleanup deleted 74,339 dispatched rows and kept
the 5 undispatched rows, which were 58 s old.

### Metrics

| Metric | Type | Content |
|---|---|---|
| `outbox_lag_seconds` | histogram | `created_at` to `dispatched_at`, buckets 5 ms to 600 s |
| `outbox_undispatched_events` | gauge | count of undispatched rows, every 5 s |
| `outbox_publish_attempts_total{outcome}` | counter | `success` / `failure`, one per row attempt |

With several Uvicorn workers each process has its own registry and `/metrics` answers from one of
them, as for every other metric.

### Lag under load

One Uvicorn worker, `POST /orders` at a constant rate for 20 s per step, lag read from the table,
local Docker:

| Orders/s | p50 | p95 | p99 | orders CPU |
|---|---|---|---|---|
| 20 | 62 ms | 111 ms | 118 ms | |
| 100 | 56 ms | 103 ms | 107 ms | |
| 400 | 56 ms | 102 ms | 112 ms | |
| 600 | 58 ms | 106 ms | 123 ms | 84 % |
| 800 | 67 ms | 128 ms | 144 ms | 85 % |
| 1000 | 74 ms | 136 ms | 157 ms | 98 % |

Below saturation the lag is the poll interval: a wait spread evenly over 0 to 100 ms plus a few
milliseconds to publish. It rises once the single CPU saturates, because the poller shares the
event loop with the request handlers.

With 4 workers at 300 orders/s (6000 orders) every order reached Kafka exactly once, with p50
47 ms, p95 95 ms, p99 101 ms.

## Status consumers (TASK-13)

### Consumers

The orders lifespan starts two consumers next to the outbox poller, both in consumer group
`orders`: `inventory.rejected` moves an order to `rejected`, `payment.completed` to `paid`. Each is
its own group member subscribed to one topic, so each gets all 3 partitions of its topic. Both
handlers are wrapped in `@idempotent`, so the `processed_events` insert, `SELECT ... FOR UPDATE` on
the order and the status update are one transaction, and the offset is committed after it.

The row lock makes the check and the update one step: two events for the same order, from the two
consumers or from two Uvicorn workers, are applied one after the other, and the second is checked
against the status the first left.

| Case | Order | Log | Acknowledged | Counted as |
|---|---|---|---|---|
| allowed by `can_transition` | changed | info | yes | `order_status_transitions_total{from_status, to_status}` |
| not allowed by `can_transition` | unchanged | warning | yes | `order_status_transitions_rejected_total{reason="illegal_transition"}` |
| order ID not in `orders` | none | error | yes | `{reason="unknown_order"}` |
| `event_id` already in `processed_events` | unchanged | debug | yes | `{reason="duplicate_event"}` |
| exception, e.g. Postgres unreachable | rolled back | error | no, retried after 1 s | not counted |

Both counters are incremented after the commit, so an event retried because its transaction
failed is counted once. Every line logged while handling carries the `correlation_id` from the
envelope, so it joins the `POST /orders` request line.

### Measured

Local Docker, events from the test harness:

- `inventory.rejected` for a pending order and `payment.completed` for a reserved one: both changed
  status about 3 ms after the publish.
- The same `event_id` published twice: one status change, one `processed_events` row,
  `duplicate_event` 1.
- `payment.completed` for a pending order, `inventory.rejected` for a paid one, `payment.completed`
  for order 999999: orders unchanged, two warnings and one error, consumer lag 0 afterwards.
- Orders SIGKILLed while its handler waited on a row lock held from psql: the transaction rolled
  back with no `processed_events` row and the offset was not committed. After `docker compose start
  orders` the event was redelivered and the order was `paid` 7 s later, with one row. Most of
  those 7 s is two group joins of about 3 s each, Kafka's `group.initial.rebalance.delay.ms`.
- The handler's connection terminated with `pg_terminate_backend` mid-transaction: one
  `handler failed`, then the retry changed the status, and the transitions counter rose by 1.

### Test harness (temporary)

`orders/fake_events.py` stands in for inventory and payments until they exist, and is deleted
then. It publishes `inventory.rejected` or `payment.completed` with payload `{"order_id": N}`, taking
the correlation ID from the order's `order.created` row in `outbox_events`, or a new one if there
is none. `--event-id` reuses an earlier event's ID to publish a duplicate.

```
docker compose -f infra/docker-compose.yml --project-directory . exec orders \
    python -m orders.fake_events payment.completed 42 [--event-id <uuid>]
```

## Stock (TASK-15)

### Ownership

Stock lives on `products` in two columns: `stock_quantity` is what is still available,
`stock_reserved` what orders have claimed. A reservation moves units from the first to the second,
so for every product `stock_quantity + stock_reserved` stays equal to its seeded quantity. After a
resilience run, `SELECT sum(stock_quantity + stock_reserved) FROM products` must equal the
`stock_total` that `make seed` logged.

Stock is owned by inventory; catalog does not serve it, so cached product entries are unaffected by
order activity. Neither column is in `ProductResponse`, no catalog endpoint filters or sorts on
them, and a reservation leaves `updated_at` alone because catalog serves that column. If stock were
in the cached payload, every reservation would leave the cached product stale for up to
`CACHE_TTL_SECONDS`, the value the caching experiment sweeps, and the two experiments would be
entangled.

### Seed

`make seed` gives every product 1 to 10 units (`MAX_STOCK`), then sets a share of products,
`SEED_ZERO_STOCK_FRACTION` (default 0.1), to zero, so orders for those are rejected at any load.
`stock_reserved` starts at 0. Both random draws happen for every product, so changing the fraction
only moves more or fewer products to zero: names, prices, descriptions and the other stock levels
stay the same (checked by seeding with 0.1 and 0.2).

With the defaults: 100,000 products, 10,032 at zero (10.03 %), 495,578 units in total, the same on
every run.

Nothing ever returns reserved stock (payments always succeeds, and a rejected order reserves
nothing), so stock only falls during a run and the rejection rate rises with it. Reseed before each
measured run. Since TASK-33, under `TRANSPORT=http` a failed payment call releases its order's
stock again.

### Reservation

In `inventory/db.py`. `reserve(product_id, quantity)` is one conditional statement:

```sql
UPDATE products
SET stock_quantity = stock_quantity - :quantity, stock_reserved = stock_reserved + :quantity
WHERE id = :id AND stock_quantity >= :quantity
RETURNING id
```

No row back means nothing was updated, and only then a second query checks whether the product
exists, to tell `product_not_found` from `insufficient_stock`. Under Postgres' default READ
COMMITTED, a second `UPDATE` of the same row waits for the first transaction to end and then
re-evaluates its `WHERE` against the committed row, so the check and the decrement are one step
without `SELECT ... FOR UPDATE`.

`reserve_all(lines)` reserves the lines in product ID order inside a savepoint. When a line fails it
rolls back to the savepoint, so none of the order's lines stay reserved, and returns that line's
result. It runs in the caller's transaction rather than its own, so the consumer can still commit
its `processed_events` row in the same transaction when it rejects an order. The savepoint costs
two extra statements per order (`SAVEPOINT`, `RELEASE`).

The ID order prevents deadlocks. Without it, two orders for the same two products listed in
opposite order can each lock one row and wait for the other's.

### Measured

Temporary scripts against a separate seeded database, local Docker, two runs with the same result:

- 20 transactions reserving 1 unit of a product with 1 left, released together by a barrier:
  exactly one success in each of 200 rounds, and in 50 more rounds where the winner held its lock
  for 50 ms before committing. With 3 left, exactly 3 successes in each of 100 rounds.
- An order whose last line by ID is short or unknown returned `insufficient_stock` or
  `product_not_found`, and its earlier lines were back at their previous values. A
  `processed_events` row inserted before it in the same transaction was committed.
- Two orders for the same two products in opposite line order, with a third transaction holding the
  first product so that both queue up: both succeeded. The same interleaving without the sort
  deadlocked, and Postgres aborted one of them after `deadlock_timeout` (1 s).
- 5,000 orders of 2 to 6 lines over the same 6 products in random line order, 20 at a time: no
  errors, `pg_stat_database.deadlocks` unchanged, totals exact.
- 5,000 random orders over 300 seeded products, 2 % with an unknown product: available + reserved
  equal to the seeded quantity for all 100,000 products, nothing negative, and the columns catalog
  serves, `updated_at` included, unchanged.

## Inventory (TASK-16)

### Handler

The inventory lifespan starts one consumer on `order.created` in consumer group `inventory`, next to
an outbox poller, as in orders. The handler is wrapped in `@idempotent`, so the `processed_events`
insert, `reserve_all` and the outcome's `outbox_events` row are one transaction, and the offset is
committed after it. A handler that raises leaves all three rolled back and the offset uncommitted,
and the shared consumer seeks back and redelivers the event 1 s later.

`reserve_all` now returns `None` when every line is reserved, or a `Rejection` with `reason`,
`product_id`, `requested` and `available` for the line that failed. It stops at the first failing
line in product ID order, so a rejection names one product even if later lines are short too. The
check after a failed `UPDATE` reads `stock_quantity` instead of `id`, so the shortfall costs no
extra query. That read sees a newer snapshot than the `UPDATE` did, but committed stock only
falls, so `available` is never above what the `UPDATE` saw and `missing` is at least 1.

### Events

Key is the order ID, `correlation_id` is copied from the `order.created` envelope, and
`occurred_at` is taken when the handler builds the event, right after `reserve_all`. That is about
a millisecond after the outbox row's `created_at`, which is the start of the transaction.

| Topic | Payload |
|---|---|
| `inventory.reserved` | `order_id`, `total_amount` (copied from `order.created`, since TASK-17), `customer_id` and `lines` (copied, since TASK-19) |
| `inventory.rejected` | `order_id`, `reason`, `product_id`, `requested`, `available`, `missing` |

`reason` is `insufficient_stock` or `product_not_found`. For an unknown product `available` is 0
and `missing` equals `requested`.

### Logs and metrics

| Case | Log | Counted as |
|---|---|---|
| every line reserved | info `stock reserved` | `reservations_total{outcome="reserved"}` |
| a line short | info `order rejected` | `{outcome="rejected"}` |
| a product ID not in `products` | error `order rejected, unknown product` | `{outcome="rejected"}` |
| `event_id` already in `processed_events` | debug | `reservation_duplicates_total` |
| exception | error `handler failed, event will be redelivered` | `{outcome="error"}`, once per failed attempt |

`reserved`, `rejected` and duplicates are counted after the commit, `error` before the redelivery.
`reservation_handler_duration_seconds` covers the whole wrapped handler, from the idempotency insert
to the commit, for every attempt including duplicates and failures, with buckets from 0.5 ms to 5 s.

Every line carries `correlation_id`, bound by the shared consumer, and `order_id`, bound before the
idempotency insert. `product_id` is bound while each line is reserved and stays bound if the
reservation raises, so the failure line names the product it was reserving.

### Outbox per service

`outbox_events` is one table for every service, so `outbox.poller` takes the topics its service
publishes and filters the claim, the undispatched gauge and the cleanup by them: orders passes
`order.created`, inventory `inventory.reserved` and `inventory.rejected`. Without the filter each
poller published the other service's rows as well, and the outbox metrics described whichever
process claimed a row. Inventory replicas still share their own rows through `SKIP LOCKED`, so one
replica's `outbox_publish_attempts_total` does not match its own `reservations_total`.

Inventory writes one row per order, like orders, so the cross-poller ordering caveat from TASK-12
still does not apply.

### Scaling

`INVENTORY_REPLICAS` sets the number of inventory containers, applied by `make up`. The host port is
picked by Docker, so the replicas do not collide; `docker compose port --index N inventory 8000`
finds replica N, and `make health` checks replica 1.
All replicas join group `inventory`, so with `KAFKA_PARTITIONS=3` at most 3 consume and any further
replica stays idle. A replica handles one event at a time per assigned partition (since TASK-17,
one at a time in total before).

### Measured

Local Docker, one replica unless stated:

- 3 units of a product with 9: stock 9/0 to 6/3 (available/reserved), `inventory.reserved` on Kafka
  with the order ID as key and the request's correlation ID. 6 of a product with 5: rejected with
  `missing` 1, stock unchanged. Three lines where the highest product ID has no stock: the two lower
  lines unchanged, the rejection names the third.
- `order.created` published by hand with an unknown product: `product_not_found`, an error log, the
  other line unchanged.
- An already handled `order.created` published twice more: `reservation_duplicates_total` 2, no
  second outbox row, stock unchanged.
- Handler blocked on a row lock held from psql, then its connection terminated with
  `pg_terminate_backend`: no `processed_events` row, no outbox row, and the line it had already
  reserved was back at its previous value. The failure log carried `order_id`, `correlation_id` and
  `product_id`. The event was redelivered 1 s later and reserved once after the lock was released.
- Inventory SIGKILLed while its handler waited on that lock: nothing written. After `docker compose
  start inventory` the event was processed 5 s later, once, with one `inventory.reserved` message.
- Kafka stopped while inventory worked through a backlog of 3000 `order.created`: it handled the 438
  it had already fetched, and 22 outcome rows stayed undispatched (gauge 22). Kafka was started 18 s
  later. All 3000 were processed and the outbox drained within 8 s, with exactly one outcome row and
  one Kafka message per order. aiokafka logged about 1900 connection errors while Kafka was down.
- 3 replicas, `POST /orders` at 300/s for 60 s (18,000 orders of 1 to 4 lines over 2000 products),
  replica 2 SIGKILLed after 25 s and started again 10 s later. Consumer lag was 0 afterwards. Over all
  21,000 orders since the seed: no product with available + reserved different from its seeded
  quantity, none negative, `stock_reserved` equal to the summed lines of the orders that got
  `inventory.reserved` for every product, and exactly one outcome row and one Kafka message per
  order. The handler averaged 2.1 to 2.4 ms per replica, 88 % of events between 1 and 3 ms.
- `docker compose down -v`, `make up`, `make seed`: an order with stock was reserved and one over
  stock rejected, with no manual steps.

## Payments (TASK-17)

### Simulated provider

Payments always succeed. `PROVIDER_DELAY_SECONDS` in `payments/payment.py` (`payments/events.py` before TASK-33) stands in for the round
trip to a payment provider: **10 ms**, waited with `asyncio.sleep`. It is a constant, not a setting,
so every run uses the same value and every paid order's end-to-end latency includes it once.

The delay runs in `handle()` before the idempotent transaction opens. No pool connection or lock is
held while it runs; inside the transaction, one handler per partition would hold 3 of the 4 pool
connections of a replica for the whole delay. The payment's `created_at` (Postgres `now()`) is
therefore taken after the delay. The cost is that a redelivered event waits the delay again before
the idempotency check skips it.

### Throughput cap

Each partition's events are handled one at a time, so payments handles at most
`KAFKA_PARTITIONS` / handler duration events/s, however many replicas run: about 3 / 13 ms, roughly
225/s with 3 partitions (measured 201/s, see below). Above that the consumer lag on
`inventory.reserved` grows without bound, and end-to-end latency measures that queue rather than
the saga. About 70 % of orders get reserved, so 300 orders/s is about 210 payments/s, at the cap.
Measured runs that order faster need more partitions.

### Handler

The consumer group is `payments`. `on_inventory_reserved` is wrapped in `@idempotent`, so the
`processed_events` insert, the `payments` row and the `payment.completed` outbox row are one
transaction, and the offset is committed after it.

`payments.order_id` is unique, and the insert is `ON CONFLICT (order_id) DO NOTHING`. A second event
for an order already paid, under a different `event_id` that the idempotency check cannot catch,
commits only its `processed_events` row, logs `order already paid` at debug, and publishes nothing.

`inventory.reserved` now carries `total_amount`, copied from `order.created`. Payments stores it as
`amount` and publishes it.

| Topic | Key | Payload |
|---|---|---|
| `payment.completed` | order ID | `order_id`, `amount`, `customer_id` and `lines` (copied, since TASK-19) |

`occurred_at` is the payment's `created_at`, the same value as the outbox row's `created_at`.
`correlation_id` is copied from `inventory.reserved`.

### Orders reaches paid

Orders consumes only `inventory.rejected` and `payment.completed`, so no event moves an order to
`reserved`. `can_transition` now also allows `pending → paid`. `reserved` stays in the enum, but no
event sets it. The TASK-13 result "`payment.completed` for a pending order leaves it unchanged" no
longer holds.

### One task per partition

`shared/kafka.py` used to fetch and handle one message at a time per consumer. A rebalance listener
now starts one task per assigned partition and cancels those tasks when the partitions are revoked.
Within a partition, events are still handled one at a time in offset order, with the offset
committed after each one; partitions run concurrently. This applies to every consumer, so orders and
inventory also handle up to `KAFKA_PARTITIONS` events at once per replica.

On revoke, a partition's task is cancelled rather than awaited, because a handler blocked on a lock
would hold up the whole group's rebalance. Its transaction rolls back, and the partition's new owner
redelivers the event. On shutdown each task finishes the event it is handling.

### Logs and metrics

| Case | Log | Counted as |
|---|---|---|
| payment written | info `payment recorded` | `payments_total` |
| `event_id` already in `processed_events` | debug `event already processed` | `payment_duplicates_total` |
| order already has a payment | debug `order already paid` | `payment_duplicates_total` |
| exception | error `handler failed, event will be redelivered` | not counted |

`payment_handler_duration_seconds` covers the delay and the transaction for every attempt. Buckets
run from 10 ms to 5 s, in 0.5 ms steps from 10 to 13 ms. Every line carries `correlation_id`, bound
by the shared consumer, and `order_id`.

### Scaling

`PAYMENTS_REPLICAS` sets the number of payments containers, as for inventory, and
`docker compose up --scale payments=N` works too. `PAYMENTS_PORT` is gone: the host port is picked
by Docker, and `make health` checks replica 1.

### Measured

Local Docker, one replica unless stated:

- An order with stock went `pending` → `paid` through events alone. The payment amount equalled the
  order total, and `payment.completed` was on Kafka with the order ID as key, the request's
  correlation ID, and `occurred_at` equal to `payments.created_at`.
- The same `inventory.reserved` published twice more, and once with a new `event_id`: one payment,
  one `payment.completed`, `payment_duplicates_total` 3. With `LOG_LEVEL=DEBUG` both duplicate lines
  were logged at debug.
- Handler blocked on an uncommitted payment row for the same order held from psql, then its
  connection terminated with `pg_terminate_backend`: no payment, no `processed_events` row and no
  outbox row. The error log carried `order_id` and `correlation_id`. The event was redelivered 1 s
  later and paid once after the lock was released.
- Payments SIGKILLed while its handler waited on that lock: nothing written. After
  `docker compose start payments` the order was paid 5 s later, with one payment and one Kafka
  message.
- Kafka stopped while payments worked through a backlog of 3000 `inventory.reserved`: it handled the
  399 it had already fetched, and 24 outcome rows stayed undispatched (gauge 24). Kafka was started
  28 s later. All 3000 were processed and the outbox drained within 15 s, with exactly one payment,
  one outbox row and one Kafka message per order, and every amount equal to the published one.
- 600 events on one partition: 75/s, one at a time at 13.3 ms each. 1800 events over three
  partitions on the same single replica: 201/s, so several events were in their delay at once. It
  falls short of 3 × 75 because the run ends with the fullest partition.
- 3 replicas (`--scale payments=3`), `POST /orders` at 150/s for 60 s (9000 orders of 1 to 3 random
  products), replica 2 SIGKILLed after 25 s and started again 10 s later. Consumer lag was 0 and the
  outbox empty 1 s after the last request. 6439 orders were paid and 2561 rejected. Every reserved
  order had exactly one payment, with amount equal to the order total, no rejected order had one,
  and Kafka held exactly one `payment.completed` per paid order. Handler duration on replica 3: 81 %
  between 11.5 and 13 ms, 97 % at or under 14 ms.
- `docker compose down -v`, `make up`, `make seed`, `make health`: an order with stock reached
  `paid` and one over stock was `rejected`, with no manual steps.

## Invoices (TASK-19)

### Where billing gets the order

The invoice needs the order ID, the customer, every line with product, quantity and unit price,
and the total. Three ways to get them to billing were considered:

| Approach | Cost |
|---|---|
| billing calls `GET /orders/{id}` when `payment.completed` arrives | an HTTP call inside an event handler: billing fails or stalls whenever orders does, and the call adds orders' latency to every invoice |
| billing reads `orders` and `order_lines` directly | possible because every service shares one database, but billing would depend on another service's tables, and the product name is not stored there |
| **the events carry the lines** (chosen) | the payload grows by about 100 bytes per line, and inventory and payments copy fields they do not use |

The events carry them. `order.created` has the full line detail, inventory copies it into
`inventory.reserved`, payments copies it into `payment.completed`, and billing has everything it
needs in the one event it consumes. No handler makes a call to another service or reads another
service's rows.

The product name is read from `products` at order time, in the same query as the price, so it
costs no extra query. An invoice is a historical document and must show the product as it was
ordered, not as it is called after a later rename. This is the usual reason invoices embed data
instead of referencing it. The name is only in the event; `order_lines` does not store it and
`GET /orders` does not return it.

### Payloads

| Topic | Payload |
|---|---|
| `order.created` | `order_id`, `customer_id`, `total_amount`, `lines` |
| `inventory.reserved` | the same four, copied from `order.created` |
| `payment.completed` | `order_id`, `customer_id`, `amount` (equal to `total_amount`), `lines` |

Each line is `product_id`, `product_name`, `quantity`, `unit_price`. Prices are JSON strings with two
decimals, as everywhere else in the envelopes. Checked with both `DB_DRIVER=async` and `sync`: the
lines arrived in `payment.completed` unchanged.

Events published before this change have no `customer_id` or `lines`. Inventory and payments fail
on them and redeliver them forever, so start from a clean stack (`make down`, `make up`).

### Invoice table

`invoices`: `id`, `order_id` (unique, one invoice per order), `invoice_number` (unique), `amount`,
`file_path`, `status` (`pending`, `completed` or `failed`, see TASK-21), `error`, `created_at`. The model is
`billing/models.py`, the migrations `5b2e9a7c41d8_invoices` and `8d4f2a6c13e5_invoices_status`.

`invoice_number` is `INV-{YYYYMMDD}-{order_id, 6 digits}`, for example `INV-20261013-000042`, with
the date the row is first written in UTC (since TASK-20 by the consumer, before the PDF exists). It is readable and separate from the primary key, and it
needs no sequence: a sequence would skip a number every time a repeated run hit the unique
constraint. Numbers are not gapless, because rejected orders get no invoice.

### Rendering

`generate_invoice(order_data)` in `billing/invoice.py` takes the `payment.completed` payload and
returns the path of the PDF. `billing/invoice.html` is the template, filled with `string.Template`
(so no template library) and rendered by WeasyPrint. It contains the invoice number, issue date,
order ID, customer ID, one row per line with quantity, unit price and line total, and the order
total. The table header repeats on every page; the total is printed once, after the last line.
Product names are HTML-escaped.

The function opens one transaction:

1. `INSERT ... ON CONFLICT (order_id) DO UPDATE SET amount, file_path, status`, returning the invoice
   number and `created_at`. On a repeat run both are kept from the first run, so the PDF gets the
   same number and date.
2. Render the PDF and write it over the file.
3. Commit.

The upsert's row lock is held until the commit, so two runs for the same order write the file one
after the other. If rendering fails, the row rolls back with it. A crash after the write but before
the commit leaves a file with no row, which the retry then overwrites.

This makes the operation safe to repeat, which it has to be: Celery retries and Kafka redelivery
both mean it can run more than once for one order. Measured: two runs one after the other, then
two processes running it twice each at the same time, for one order: one row, one file, the
number and `created_at` from the first run, and a complete PDF.

### Files

The `invoices` volume is mounted at `/invoices` in `billing`:

| Path | Content |
|---|---|
| `/invoices/{order_id}.pdf` | the invoice of that order, overwritten on every run |

`billing-worker` mounts the same volume (since TASK-21). Reading the file from a second container (`docker compose run --rm --no-deps billing`) with the volume mounted
returned the same bytes.

### Cost

WeasyPrint needs Pango, HarfBuzz and a font, which the Dockerfile installs only when
`SERVICE=billing` (`libpango-1.0-0 libpangoft2-1.0-0 libharfbuzz-subset0 fonts-dejavu-core`). The
Python package is in `pyproject.toml` and so installed in every image, but only billing imports it.

Render time inside the `billing` container (1 CPU), median of 7 runs, local Docker:

| Lines | Wall | CPU | PDF |
|---|---|---|---|
| 1 | 24 ms | 24 ms | 9 kB |
| 5 | 32 ms | 32 ms | 10 kB |
| 10 | 39 ms | 39 ms | 10 kB |
| 50 | 128 ms | 128 ms | 16 kB |
| 100 | 251 ms | 251 ms | 24 kB |
| 200 | 465 ms | 463 ms | 39 kB |
| 500 | 1183 ms | 1175 ms | 84 kB |

CPU time equals wall time, so rendering is CPU-bound with no waiting. It grows linearly, at about
22 ms plus 2.3 ms per line. Orders of 1 to 4 lines therefore cost about 25 to 30 ms of CPU each,
so one CPU saturates at roughly 35 to 40 invoices per second.

## Billing consumer (TASK-20)

### Handler

The billing lifespan starts one consumer on `payment.completed` in consumer group `billing`. Billing
publishes no events, so it has no outbox poller. `on_payment_completed` is wrapped in `@idempotent`:
the `processed_events` insert and the invoice row are one transaction. The row is written as
`pending` with its invoice number and file path, `INSERT ... ON CONFLICT (order_id) DO NOTHING`, so
a second event for an order already invoiced, under a different `event_id`, commits only its
`processed_events` row and queues nothing. `generate_invoice` sets `completed` in its upsert (`generated` before TASK-21).

Only after the commit does `handle()` queue `generate_invoice_pdf` with `order_id`, `customer_id`,
`amount` and `lines` from the payload, and the event's correlation ID in the `x-correlation-id` task
header. Queued inside the transaction, a worker could start before the
row is visible, or a rollback could leave a task for an invoice that does not exist. The publish
runs in a thread (`asyncio.to_thread`), because kombu's Redis publish blocks, and while Redis is down
it retries for about a second, stalling the other partitions and the HTTP endpoints.

The task is `billing.tasks.generate_invoice_pdf` in `billing/tasks.py`, run by `billing-worker`
(TASK-21). One task takes about 3 kB of broker memory, so the 128 MB broker fills after roughly
40,000 unconsumed tasks.

`billing/tasks.py` imports `shared.celery_metrics`, so `before_task_publish` stamps `published_at`
on every task and the worker can report queue wait.

### Broker database

Billing publishes to `redis://redis-broker:6379/0`, queue `cpu`, the only queue on the broker.
Flower watches the same db. Until the image worker was removed, billing used db 1, because
catalog-worker consumed `cpu` on db 0 and would have dropped billing's tasks as unknown.

### Lost task after the commit

The row commits before the task is queued, so if billing dies between the two, or redis-broker
refuses the publish, the event is already in `processed_events`. A redelivery is skipped as a
duplicate and the invoice stays `pending` with no task. Accepted: the window is the length of one
publish, and nothing recovers it. A failed publish is logged as error `invoice task not queued,
invoice stays pending` and not raised, so the offset is committed: redelivering would only be
skipped. `SELECT order_id FROM invoices WHERE status = 'pending'` finds such invoices once the
queue is empty.

### Logs and metrics

| Case | Log | Counted as |
|---|---|---|
| invoice row written and task queued | info `invoice requested` | `invoices_requested_total` |
| `event_id` already in `processed_events` | debug `event already processed` | `invoice_duplicates_total` |
| order already has an invoice | debug `order already invoiced` | `invoice_duplicates_total` |
| task publish failed after the commit | error `invoice task not queued, invoice stays pending` | not counted |
| exception before the commit | error `handler failed, event will be redelivered` | not counted |

`invoice_handler_duration_seconds` covers the transaction and the publish, for every attempt, with
the same buckets as inventory. Every line carries `correlation_id`, bound by the shared consumer,
and `order_id`.

### Measured

Local Docker, one billing replica, from `docker compose down -v` and `make up`:

- An order of 3 lines reached `paid`, its invoice was `pending` with number `INV-20261014-000001`,
  and one message was in `cpu`. The message carried task
  `billing.tasks.generate_invoice_pdf`, the order data with the lines, the request's correlation ID
  in `x-correlation-id`, and `published_at`. `generate_invoice` run by hand on it set `generated`
  and kept the number and `created_at`.
- The same `payment.completed` published twice more, and once with a new `event_id`: one invoice,
  one queued task, `invoice_duplicates_total` 3.
- Handler blocked on an uncommitted invoice row for the same order held from psql, then its
  connection terminated with `pg_terminate_backend`: no invoice, no `processed_events` row, no task.
  The error log carried `order_id` and `correlation_id`. The event was redelivered and handled once
  after the lock was released, with one task.
- Billing SIGKILLed while its handler waited on that lock: nothing written, nothing queued. After
  `docker compose start billing` the event was handled 2 s later, once, with one task.
- redis-broker stopped: the invoice was committed `pending`, the publish failed within the
  handler's 2.5 s bucket, the error was logged, the offset committed (lag 0) and no task queued.
- Handler duration per batch, 10 orders in flight, the saga running alongside:

| Orders | Lines each | Mean | ≤ 3 ms | ≤ 5 ms | ≤ 10 ms |
|---|---|---|---|---|---|
| 300 | 1 | 3.7 ms | 36 % | 88 % | 98 % |
| 200 | 50 | 4.0 ms | 20 % | 82 % | 99 % |
| 300 | 1 | 3.2 ms | 43 % | 94 % | 100 % |

The duration does not follow the line count, while rendering the same orders costs 24 ms (1 line)
and 128 ms (50 lines). Task duration in the worker's metrics: see TASK-21.

## Invoice worker (TASK-21)

### Worker

`billing-worker` is the billing image running `celery -A billing.tasks worker`: prefork,
`CELERY_CONCURRENCY` processes, queue `cpu` on redis-broker db 0, no
result backend, the `invoices` volume, 2 CPUs and 1 GB. More replicas:
`docker compose up --scale billing-worker=N`. The Celery settings (see TASK-9):
`task_acks_late`, `worker_prefetch_multiplier=1` (so added replicas find the backlog still in Redis)
and a visibility timeout of 120 s. The longest retry countdown is 32 s and a 500-line invoice
renders in about 1.2 s, so a running task is never delivered twice.

Broker check: `redis-cli config get maxmemory-policy` on redis-broker answers `noeviction`, with
`maxmemory` 128 MB (see TASK-9).

### Task

`generate_invoice_pdf(order_data)` binds `correlation_id` from the `x-correlation-id` header and
`order_id`, and calls `generate_invoice`, whose upsert sets `completed`, the file path and clears
`error`. A repeat run overwrites `/invoices/{order_id}.pdf`, so files never accumulate. billing now
queues it with `apply_async` instead of sending it by name.

Invoice status is `pending` (row written by the consumer), `completed` or `failed`. Migration
`2e7b9c4d5f18_invoices_failed` renames `generated` to `completed`, adds `failed` and the nullable
`error` column.

### Retries and failure

`sqlalchemy.exc.OperationalError` (database unreachable) and `OSError` (volume full, unwritable
path) are retried, up to 5 times, backoff from 2 s capped at 2, 4, 8, 16, 32 s with full jitter.
Celery keeps the task headers on a retry, so every retry logs the same correlation ID.

Any task that fails for good, after its retries or at once for any other error, sets the row to
`failed` with `repr()` of the exception in `error`, from a `task_failure` handler. This takes the place of
a dead-letter queue: `SELECT * FROM invoices WHERE status = 'failed'` lists every invoice
that never completed. `generate_invoice` rolls back with the failure, so nothing else is left
behind. Running the task again for a failed invoice overwrites both fields. If the database itself
is the cause, the `failed` update fails too and the row stays `pending`.

### Shared instrumentation

`billing/tasks.py` imports `shared.celery_metrics` and nothing in `shared/` changed. The worker
serves `celery_task_queue_wait_seconds`, `celery_task_duration_seconds`, `celery_tasks_total` and
`celery_queue_depth` on `billing-worker:9000/metrics`, reachable on the `shop` network only. The
TASK-10 caveat applies as it is: above `CELERY_CONCURRENCY=1` one child's tasks are counted.

WeasyPrint logs seven info lines per render (`Step 1 - Fetching and parsing HTML` …), each carrying
the correlation ID, so the worker writes about nine log lines per task.

### Measured

Local Docker, from `docker compose down -v` and `make up`, `CELERY_CONCURRENCY=1`:

- An order of 3 lines went to `paid` and its invoice to `completed` with `/invoices/1.pdf`, through
  events alone. The request's correlation ID was in the logs of orders, inventory, payments,
  billing and billing-worker.
- A directory at the invoice's file path: five retries after 1, 0, 2, 10 and 15 s, then `failed`
  with `IsADirectoryError(21, 'Is a directory')`, all under the request's correlation ID.
  `celery_tasks_total` counted 5 `retry` and 1 `failure`.
- Consumption cancelled (`celery -A billing.tasks control cancel_consumer cpu`), 20 orders: the
  depth gauge read 20, the invoices stayed `pending`, and `add_consumer cpu` drained them.
- Worker container stopped, 20 orders: 20 tasks stayed in Redis, all completed 2.2 s after
  `docker compose start billing-worker`, worker startup included.
- Worker SIGKILLed while rendering a 400-line invoice: the task stayed in `unacked`, the invoice
  `pending`. It was restored to the queue and completed 260 s after the kill, once, under its
  correlation ID: longer than the 192 s measured for a task in TASK-9.
- A backlog of 1500 three-line invoices queued with consumption cancelled, then released, two runs
  each:

| Replicas | Drain time | Tasks/s |
|---|---|---|
| 1 | 65.3 s, 66.9 s | 23, 22 |
| 2 | 33.6 s, 34.7 s | 45, 43 |
| 3 | 23.8 s, 25.3 s | 63, 59 |

A task took 43 ms on average, against 3 to 4 ms for the billing handler that queued it.

## Prometheus (TASK-23)

### Container

`prometheus`, v3.15.0, behind the `obs` profile with Flower: `make obs` starts both, `make up`
neither. Configuration is `infra/prometheus/prometheus.yml` and `rules.yml`, mounted read-only;
the time series are in the `prometheus_data` volume. The UI listens on
`127.0.0.1:${PROMETHEUS_PORT}` only; on the server it is reached with
`ssh -L 9090:localhost:9090`.

### Scrape interval: 5 s

Every target is scraped every 5 s, and the rules are evaluated every 5 s. The events the
experiments look at, a container killed, lag building up, a worker stopped, last from seconds to
tens of seconds, and a 30 s rate window then still holds 6 samples. A 15 s interval would leave 2
per window, and a spike shorter than the interval would show up only smeared over the next one.

The cost is small. One scrape took 3 to 10 ms and returned 6 to 20 kB (catalog the largest),
about 830 series in total. For orders, on 1 CPU, that is roughly 0.15 % of its CPU. The longest
scrape seen was 0.6 s, from orders during the burst and Postgres-outage tests below. Going to 1 s
would multiply the cost by five and add no resolution the 30 s rate windows can use.

The scrape timeout is 3 s. It has to be below the interval, and it is far above any scrape seen
so far, so a timeout means the target is stuck, and it reports `up` 0.

### Retention: 30 days

`--storage.tsdb.retention.time=30d`. About 830 series at one sample per 5 s come to roughly
20 MB a day, before the exporters of TASK-24 add theirs. 30 days covers re-analysing a whole
benchmark campaign. But `make down` runs `down -v` and deletes `prometheus_data` along with every
other volume. In practice the data lives from one `make up` to the next `make down`, so a run's
series have to be exported before then.

### Targets

| Job | Discovery | Port | Instance |
|---|---|---|---|
| `catalog`, `orders`, `billing` | static | 8000 | `catalog:8000` |
| `inventory`, `payments` | DNS, type A | 8000 | `<container IP>:8000` |
| `billing-worker` | DNS, type A | 9000 | `<container IP>:9000` |

Compose DNS returns one address per container of a scaled service, and DNS discovery turns each
into its own target, refreshed every 5 s. A static `inventory:8000` would reach one random replica
per scrape. The three single-container services stay static, because a static target that stops
is still listed and reports `up` 0. A stopped replica, by contrast, drops out of DNS, and its target
disappears instead of going down. The IP changes when a container is recreated, so the instance
label is stable only for the container's lifetime.

The earlier caveats still hold: with `UVICORN_WORKERS` above 1 a scrape reaches one process, and with
`CELERY_CONCURRENCY` above 1 one pool child.

### Recording rules

| Rule | Content |
|---|---|
| `service_endpoint:http_requests:rate30s` | requests/s by `service`, `method`, `endpoint` |
| `service:http_requests_errors:rate30s` | 5xx responses/s by `service`, 0 for a service without one |
| `service_endpoint:http_request_duration_seconds:p50_30s`, `p95_30s`, `p99_30s` | latency quantiles by `service`, `method`, `endpoint` |
| `service_task:celery_task_queue_wait_seconds:p50_30s`, `p95_30s`, `p99_30s` | queue wait quantiles by `service`, `task`, `queue` |

Every rule sums over the replicas of a service. The 30 s window holds 6 scrapes, so one missed
scrape still leaves a rate. The quantiles are interpolated between bucket boundaries, so they are
only as fine as the buckets, and they are NaN while an endpoint or task has no traffic.

A labelled series appears only once a service handles its first request with those labels, so
whatever happens before that series' first scrape is invisible to `rate()`. 300 orders sent in
0.7 s into a fresh stack peaked at 0.55 requests/s. The warm-up before each measured run creates
the series.

### Measured

Local Docker, `make down` then `make obs`:

- 7 targets, all `up` (6 since the image worker was removed). `--scale inventory=3` made 9, each
  inventory replica with its own instance, all `up` within 12 s. The two runs below used the 3
  replicas.
- 60 s of 17 orders/s and 42 product reads/s from the client: the rules recorded 16.7 and 41.1
  requests/s, p50 2.6 ms and p99 9.4 ms for `POST /orders`, a billing-worker queue wait p95 of
  8 ms. Reservations ran at 6.0, 5.5 and 5.7/s on the three replicas, payments at 15.5/s (the
  rest rejected for zero stock).
- Postgres stopped, 40 `POST /orders` answered 500: the error rule read 1.04/s for orders and 0
  for every other service.
- After `make down` and `make obs`: all targets `up`, all 8 rules `ok`, retention 30d, interval
  5 s.

## Exporters (TASK-24)

### Containers

| Container | Version | Job | Instance |
|---|---|---|---|
| `cadvisor` | v0.60.6, from `ghcr.io/google/cadvisor` (`gcr.io` stops at v0.52) | `cadvisor` | `cadvisor:8080` |
| `postgres-exporter` | v0.20.1 | `postgres` | `postgres-exporter:9187` |
| `redis-exporter` | v1.94.0, `-alpine` because the default image has no `wget` for the healthcheck | `redis` | `redis-cache`, `redis-broker` |
| `kafka-exporter` | v1.10.0 | `kafka` | `kafka-exporter:9308` |

All four are behind the `obs` profile, started by `make obs` and not published to the host.

### cAdvisor

| Flag | Why |
|---|---|
| `--docker_only=true` | containers plus the root cgroup, no other system cgroups |
| `--housekeeping_interval=5s` | the scrape interval; collecting more often gives nothing Prometheus sees |
| `--store_container_labels=false`, `--whitelisted_container_labels=com.docker.compose.service` | only the Compose service as label `container_label_com_docker_compose_service`, which groups the replicas of a service; `name` tells them apart |

The Docker and containerd sockets are mounted one by one instead of `/var/run`. With Docker 29's
containerd image store, cAdvisor's Docker support needs both. Docker Desktop does not pass the
VM's `/var/run` through a directory mount. The paths are the same on Linux.

Limits sit next to usage: `container_spec_cpu_quota / container_spec_cpu_period` is `cpus` and
`container_spec_memory_limit_bytes` is `mem_limit`, and both matched the Compose file for every
container.

```
sum by (container_label_com_docker_compose_service) (rate(container_cpu_usage_seconds_total{container_label_com_docker_compose_service!=""}[30s]))
sum by (container_label_com_docker_compose_service) (container_memory_working_set_bytes{container_label_com_docker_compose_service!=""})
```

The series without a service label are the root cgroup: the whole host (locally, the Docker
Desktop VM) and its network interfaces.

### postgres_exporter

The exporter connects as `exporter`, a login role with `pg_monitor`. That role reads every
statistics view and setting but no table (`has_table_privilege('exporter', 'products', 'SELECT')`
is false). `infra/postgres/create-exporter-role.sh` creates it from `/docker-entrypoint-initdb.d`,
which only runs on an empty volume, so a volume from before this change has no role until
`make down`. The script is executable because the entrypoint executes it: on Docker Desktop it
counts as executable regardless of its mode, and sourcing it there failed.

| Signal | Metric |
|---|---|
| connections | `pg_stat_database_numbackends`, `pg_stat_activity_count{state}` |
| transactions | `rate(pg_stat_database_xact_commit[30s])`, `xact_rollback` |
| lock waits | `pg_backends_waiting_for_lock` |
| locks held | `pg_locks_count{mode}`, `pg_stat_database_deadlocks` |
| size | `pg_database_size_bytes` |

None of the built-in collectors counts sessions waiting for a lock. `pg_locks_count` counts locks
held, and it leaves out transaction ID locks, which are what a row lock waits on. So
`infra/postgres/queries.yml` adds one query that counts the sessions with
`wait_event_type = 'Lock'`. It goes through the extended queries file, which v0.20.1 marks as
deprecated in its startup log but still runs. The other startup warning, about a missing
`postgres_exporter.yml`, refers to auth modules, which are not used. The gauge is a snapshot at
each scrape, so a wait that starts and ends between two scrapes is not seen.

Every scrape runs the exporter's queries on the measured database: about 820 samples, 150 ms on
average. One scrape timed out (3 s, `up` 0) while `make seed` was replacing the catalogue, because
the seed's lock on `products` blocks the per-table size queries.

### redis_exporter

The exporter has no Redis address of its own. Prometheus scrapes `/scrape?target=redis://…`, once
per instance, and relabels `instance` to `redis-cache` or `redis-broker`.

| Signal | Metric |
|---|---|
| memory | `redis_memory_used_bytes` against `redis_memory_max_bytes` |
| evictions | `redis_evicted_keys_total` |
| clients | `redis_connected_clients` |
| keyspace | `redis_db_keys{db}` |

On the broker `redis_evicted_keys_total` has to stay 0, and with `noeviction` it can only change if
the policy does. A full broker refuses new tasks instead, which shows as `redis_memory_used_bytes`
reaching `redis_memory_max_bytes`.

### kafka-exporter

| Signal | Metric |
|---|---|
| consumer lag | `kafka_consumergroup_lag{consumergroup, topic, partition}` |
| consumers | `kafka_consumergroup_members{consumergroup}` |
| throughput | `rate(kafka_topic_partition_current_offset[30s])`, messages produced per partition |
| partitions | `kafka_topic_partitions{topic}` |

A group's lag appears once it has committed an offset on the partition, and it stays reported
while every consumer of the group is stopped. Under load the lag of a healthy consumer reads 0
to 2: messages in flight at the scrape. `__consumer_offsets` (50 partitions) is included.
The exporter exits at startup if the broker does not answer, so it waits for Kafka to be healthy.

### Cost

At idle, local Docker:

| Container | CPU | Memory | Scrape avg / max | Samples |
|---|---|---|---|---|
| `cadvisor` | 0.09 | 168 MB | 96 / 520 ms | 3232 |
| `postgres-exporter` | 0.01 | 29 MB | 156 ms / timeout once (seed) | 823 |
| `redis-exporter` | 0.01 | 14 MB | 49 / 256 ms, both targets | 1356 |
| `kafka-exporter` | 0.01 | 17 MB | 136 / 515 ms | 534 |

cAdvisor used 0.34 CPU in its first minute. Prometheus now holds about 7,000 series, roughly
180 MB a day at 5 s, against about 830 before the exporters.

### Measured

Local Docker, `make down` then `make obs`, one replica each:

- 12 targets `up`: the 7 application targets, `cadvisor`, `postgres`, `kafka`, and `redis` twice.
  11 since the image worker was removed (checked after `make down` and `make up`).
- 150 s of 17 orders/s and 42 product reads/s, inventory stopped at 30 s and started at 77 s.
  Lag of group `inventory` on `order.created`, every 10 s:

| | 30 s | 40 s | 60 s | 80 s | 90 s | 100 s | 110 s |
|---|---|---|---|---|---|---|---|
| sum of 3 partitions | 2 | 138 | 460 | 828 | 633 | 37 | 1 |

  Each partition grew alike (268 to 290 at 80 s). Production on `order.created` held at 17/s
  throughout. Once inventory caught up, `inventory.reserved` peaked at 49 messages/s, and the
  lag of `payments` on it at 136, both back to normal by 120 s.
- Over the run the broker processed 18,400 commands with 0 evictions; the cache had 0 too. Up to
  47 Postgres connections and 270 commits/s.
- A row held with `FOR UPDATE` in one session and updated from a second:
  `pg_backends_waiting_for_lock` read 1. It read 0 throughout the load run.

## Grafana (TASK-25)

### Container

`grafana`, 13.2.4, behind the `obs` profile, on `127.0.0.1:${GRAFANA_PORT}` only (on the server
`ssh -L 3000:localhost:3000`). It logs in as `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`, and
has 1 CPU and 512 MB. It has no volume: the datasource and dashboards come from `infra/grafana`,
and nothing else Grafana stores is kept, so every `make down` gives back exactly the committed
state.

| File | Content |
|---|---|
| `provisioning/datasources/prometheus.yml` | Prometheus, uid `prometheus`, `timeInterval` 5 s (the scrape interval) |
| `provisioning/dashboards/dashboards.yml` | loads every JSON in `infra/grafana/dashboards`, `allowUiUpdates: false` |
| `dashboards/red.json`, `kafka.json`, `celery.json`, `resources.json` | the four dashboards |

Saving a dashboard from the UI fails with `Cannot save provisioned dashboard`. A change to a JSON
file shows up within about 10 s without a restart. Every panel uses fixed 30 s windows like the
recording rules, so one graph means the same thing at every zoom level.

### Time range and refresh

Every dashboard opens on the last 15 minutes and refreshes every 10 s. 15 minutes holds the warm-up
and one measured run; a whole campaign is a wider range picked by hand. 10 s is two scrapes, so each
refresh has new data, at half the query load of refreshing at the scrape interval. Grafana only
queries while a dashboard is open in a browser, so close it during a measured run.

### Dashboards

| Dashboard | Panels |
|---|---|
| RED per service | requests/s, 5xx/s, p50, p95, p99 by endpoint, from the TASK-23 rules (5xx from `http_requests_total`, 0 where there are none); event handlers: events/s, errors/s, latency p50/p95/p99 |
| Kafka | lag by group and topic, lag by partition, produced/s by topic, consumed/s by group and topic, group members, partitions by topic |
| Celery queues | depth per queue, queue wait p50/p95/p99, task duration p50/p95/p99, outcomes/s |
| Resources | CPU and memory per container as a share of their limits and absolute; Postgres connections by state against `max_connections`, commits and rollbacks/s; Redis memory against `maxmemory`, evictions/s and in the time range |

The RED dashboard and the Resources dashboard have a multi-select variable, Service and Container,
defaulting to All. `/health` and `/ready` are left out of the HTTP panels.

inventory and payments serve no HTTP besides health checks; their work is events. So the RED
dashboard has a row for the handlers, from the existing metrics:

| | inventory | payments | billing | orders |
|---|---|---|---|---|
| rate | `reservation_handler_duration_seconds_count` | `payment_handler_duration_seconds_count` | `invoice_handler_duration_seconds_count` | `order_status_transitions_total` |
| errors | `reservations_total{outcome="error"}` | not counted | not counted | not counted |
| latency | the same histograms | | | no histogram |

The handler rates count every attempt, including duplicates and failures; the orders rate counts
the status changes applied. payments and billing log a failed handler without a metric, so the
errors panel covers inventory only.

Consumed messages/s is the rate of the committed offset, which matches consumption because every
consumer commits after each event.

### Queue depth from the broker

The Celery dashboard reads queue depth from `redis_key_size`, not from the workers'
`celery_queue_depth`. That gauge is served by the worker, so it stops while the worker is down,
which is exactly when the backlog builds. redis-exporter now runs with
`--check-single-keys=db0=cpu`: `LLEN` of billing's queue `cpu` on db 0, on every scrape, and 0
for an empty queue.
It checks the same keys on redis-cache too, where they never exist, so the panel filters on
`instance="redis-broker"`. If a queue name or db changes, this flag has to change with it.

Task counts, durations and waits still come from the worker, with the TASK-10 caveat: with
`CELERY_CONCURRENCY=5` one pool child's tasks are counted. A worker's first task series is created by
that task, so `rate()` does not see it, as for the HTTP series (see TASK-23).

### Measured

Local Docker, `make down` then `make obs`, `CELERY_CONCURRENCY=5`:

- The datasource and the four dashboards were there with no manual step, and the datasource
  health check passed. Every panel query, run through Grafana's `/api/ds/query`, returned data
  without errors.
- 160 s of 17 orders/s and 42 product reads/s, inventory stopped from 30 to 75 s, billing-worker
  from 80 to 120 s. Lag of `inventory` on `order.created` peaked at 865,
  billing's queue at 1,780, its queue wait p95 at 87 s.
- billing-worker was at 100 % of its 2 CPUs from 30 s on: billing's queue had already grown to 202
  before the worker was stopped. At this load and concurrency, invoice rendering is the
  bottleneck, and the Resources dashboard shows it at its CPU limit.
- After `make down` and `make obs` the four dashboards returned by the API were identical to
  those before, apart from `id` and `version`.

## Logs (TASK-26)

### Containers

| Container | Version | Role |
|---|---|---|
| `loki` | 3.7.9, built from `infra/loki/Dockerfile` | stores logs on the `loki_data` volume, not published to the host |
| `alloy` | v1.20.1 | reads every container's log through the Docker API and pushes it to Loki |

Both are behind the `obs` profile, and `make obs` builds the Loki image before starting them. The
Loki image is distroless, with no shell or HTTP client, so the Dockerfile copies a static busybox
(1.36.1-musl) to `/busybox` for the healthcheck's `wget`. Alloy's image has bash but no HTTP
client, so its healthcheck sends `GET /-/ready` through bash's `/dev/tcp`.

Containers keep Docker's `json-file` logging driver, so `docker compose logs` works as before. Alloy
mounts the Docker socket read-only, since it only lists containers and reads their logs; a
writable socket is root on the host. The `alloy_data` volume holds how far each log has been read.
Without it a recreated Alloy sent every log from the start again, doubling the stored lines
(17,520 to 32,925). With it, a recreate sent nothing twice.

### Collection

`infra/alloy/config.alloy`: `discovery.docker` lists the containers with label
`com.docker.compose.project` equal to the project name every 5 s, so a replica added with
`--scale` is picked up within 5 s and other projects on the same Docker are left out. The project
name reaches Alloy as `COMPOSE_PROJECT`, from Compose's `COMPOSE_PROJECT_NAME`. `cadvisor` and the
`*-exporter` containers are dropped. Everything else is collected, the observability containers
included.

### Labels and fields

| Where | Fields |
|---|---|
| labels (one stream per combination) | `service` (Compose service), `container` (container name, e.g. `pracadyplomowa-inventory-2`) |
| structured metadata, parsed by Alloy | `level`, `correlation_id`, `order_id` |
| line, unchanged | the whole JSON, every other field |

The correlation ID and order ID are one value per request, so as labels they would make one stream
per request. As structured metadata they are stored next to each line and filtered without
parsing: `{service=~".+"} | correlation_id="…"` and `| level="error"` need no `| json`. Other
fields (`event`, `status`, `duration_ms`, `product_id` …) are read with `| json` at query time.
Lines that are not JSON (Postgres, Celery's start and stop banners) are kept without the three
fields.

Loki 3 would add a `service_name` label and a `detected_level` field by itself. Both are switched
off (`discover_service_name: []`, `discover_log_levels: false`), so the labels are exactly the two
above. When Loki's API returns a stream, it lists structured metadata next to the labels;
`/loki/api/v1/labels` answers `container` and `service` only.

### Retention: 7 days

`retention_period: 168h`, applied by the compactor (`retention_enabled: true`). Logs answer what
went wrong in a run, which is asked soon after the run; the results come from Prometheus, kept for
30 days. At 17 orders/s and 42 product reads/s Loki received 245 lines/s, 79 KiB/s before
compression, about 6.6 GB a day under continuous load. As for Prometheus, `make down` deletes
`loki_data`, so in practice the logs last until the next `make down`.

Loki's default per-tenant limit is 4 MB/s, which at 331 bytes per line is about 12,000 lines/s.
Above that Loki rejects pushes, Alloy retries, and lines arrive late or are dropped.

### Where the lines come from

Lines in 65 s of that load: billing-worker 8,842, catalog 2,470, orders 1,981, inventory 1,022,
payments 897, billing 896. billing-worker writes about 9 lines per invoice, 7 of them WeasyPrint's
render steps (see TASK-21). Every service also logs a `request` line for each Prometheus scrape of
`/metrics`, one per service every 5 s.

### Trace in Grafana

Loki is provisioned as a second datasource (uid `loki`). The `Order trace` dashboard has a
Correlation ID text box and one logs panel, oldest line first, over the last hour:

```
{service=~".+"} | correlation_id!="" | correlation_id="$correlation_id"
```

The `!= ""` makes an empty box match nothing instead of every line without an ID. The dashboard does
not refresh on its own, because a trace does not change once the order has finished.

The correlation ID is the `x-correlation-id` response header of `POST /orders`. catalog is not
on an order's path, since orders reads prices from `products` directly.

### Measured

Local Docker, `make down` then `make obs`:

- `/loki/api/v1/label/service/values`: every service except cadvisor and the exporters.
- One order of 2 lines, by its correlation ID: 14 lines from 6 containers, in order. orders
  `request` 0 ms, inventory `stock reserved` 105 ms, payments `payment recorded` 210 ms, orders
  `order status changed` 303 ms, billing `invoice requested` 313 ms, billing-worker 9 lines to
  `succeeded` at 453 ms. Every line after the first carried `order_id` 1.
- `--scale inventory=3` under 60 s of load: 326, 360 and 337 lines from `pracadyplomowa-inventory-1`,
  `-2` and `-3`.
- Loki at 1.4 % of a CPU and 87 MB, Alloy at 2.6 % and 68 MB, during that load.

## Compose files and OBS

The stack is split in two files:

| File | Content |
|---|---|
| `infra/docker-compose.yml` | Postgres, Kafka, both Redis, the migrations, the five services and billing-worker, the `shop` network and the application volumes |
| `infra/docker-compose.obs.yml` | Flower, Prometheus, Grafana, Loki, Alloy, cAdvisor and the three exporters, with `prometheus_data`, `loki_data` and `alloy_data` |

The monitoring file uses the network and services of the first, so it is only ever used together
with it. The `obs` profile is gone: what the sections above call "behind the `obs` profile" now
means "in `docker-compose.obs.yml`". Merged, the two files give the same configuration as the
single file did with `--profile obs` (`docker compose config` compared, minus the `profiles`
lines).

`OBS` in `.env`, `true` by default, picks the files for every make target:

| Command | Files |
|---|---|
| `make up` with `OBS=true` | both: the application and the monitoring |
| `make up` with `OBS=false`, or `make up OBS=false` | the application only. Monitoring containers left running are removed (`--remove-orphans`); their volumes stay |
| `make obs` | `make up OBS=true`, whatever `.env` says |
| `make down` | both, always, so every container and volume goes |

Only the exact value `true` includes the monitoring; anything else, `True` included, leaves it
out.

Flower now starts with every `make up` while `OBS=true`, and it switches task events on in every
worker (see TASK-9). A measured run with monitoring therefore includes that broker traffic, and a
run with `OBS=false` does not. With `OBS=false` the `exporter` Postgres role still exists, because
Postgres creates it on an empty volume whichever files are used.

## Image pipeline removed

Product images are gone: `POST /catalog/products/{id}/image`, the `process_product_image` task,
`catalog-worker`, the `images` volume, catalog's `GET /worker/metrics`, the `dead_letter` queue,
`bench/parallel_images.py` and `make test-images`. billing's `generate_invoice_pdf` is the only
Celery task, and a task that fails for good marks its invoice `failed` instead of going to a
dead-letter queue (see TASK-21).

- Migration `a4c7e2b9f1d3_products_drop_image_paths` drops `products.image_paths`; its downgrade
  adds the column back empty.
- billing moved from db 1 to db 0 of `redis-broker`, where Flower already looks.
- catalog no longer connects to `redis-broker`.
- `pillow` and `python-multipart` are out of `pyproject.toml`. Pillow is still installed, as a
  dependency of WeasyPrint.
- Prometheus has no `catalog-worker` job, and redis-exporter checks `db0=cpu` only.

A volume called `images` left by an earlier stack is no longer in the Compose file, so
`make down` does not remove it: `docker volume rm pracadyplomowa_images`.

Measured after `make down` and `make up`: alembic head `a4c7e2b9f1d3` with no `image_paths`
column, the image route and `/worker/metrics` answering 404, 50 three-line orders all reaching a
`completed` invoice, 11 Prometheus targets `up`, and with billing-worker stopped 10 tasks waiting
in `cpu` on db 0, read as 10 by redis-exporter.

## Alerts (TASK-27)

### Rules

`infra/prometheus/alerts.yml`, loaded by Prometheus next to the recording rules and evaluated every
5 s. There is no Alertmanager: an alert is `pending`, then `firing`, on Prometheus' alerts page and
in Grafana under Alerting, data source-managed rules, and nothing is sent anywhere.

| Alert | Expression | Threshold | For |
|---|---|---|---|
| `ConsumerLagHigh` | `sum by (consumergroup, topic) (kafka_consumergroup_lag)` | 100 messages | 1 min |
| `ErrorRateHigh` | 5xx over all requests per service, rates over 2 min | 5 % | 1 min |
| `CeleryQueueBacklog` | `redis_key_size{instance="redis-broker"}` | 50 tasks | 1 min |
| `OutboxBacklog` | `max by (service) (outbox_undispatched_events)` | 50 rows | 30 s |

### Thresholds

Measured in two healthy 3-minute runs, 8.6 and 15.9 orders/s with 40 product reads/s, peak values:

| Signal | 8.6 orders/s | 15.9 orders/s |
|---|---|---|
| lag, any group and topic | 3 | 3 |
| outbox undispatched, any service | 5 | 6 |
| billing queue depth | 0 | 0 |
| 5xx | none | none |

billing-worker used 18 % and 34 % of its 2 CPUs, so 15.9 orders/s is well below its capacity.

- **Lag 100 for 1 min.** About 30 times the healthy peak, so a heavier benchmark with more messages
  in flight stays below it. A stopped consumer at 16 orders/s passes 100 in about 6 s. The minute
  covers catching up: after a consumer comes back the next group in the saga gets the burst (payments
  reached 252 within 10 s of inventory restarting) and drains it in seconds. Lag is not reported
  while Kafka itself is down, because the exporter cannot read it; the outbox rule covers that case.
- **5xx above 5 % over 2 min, for 1 min.** A healthy run has none. At benchmark rates one transient
  error in 2 minutes is far below 0.1 %. 5 % with a minute of hold means a sustained share of
  failing requests. A service with almost no traffic is the weak spot: inventory and payments only
  serve health checks, every 5 minutes, so one failed `/ready` would make 100 % of their few
  requests and fire the rule.
- **Queue depth 50 for 1 min.** The healthy depth is 0, because tasks start within milliseconds.
  The minute covers bursts: inventory catching up pushed 431 tasks into the queue, which drained in
  under a minute. It is read from redis-broker, so a dead worker still has a depth (see TASK-25).
- **Outbox 50 for 30 s.** About eight times the healthy peak of 6, which is the 100 ms poll interval
  times the order rate. With Kafka down the rows grow at the order rate, 16/s here, so the rule fires
  about 30 s after the first failed publish, before lag or anything downstream shows a problem.

### Measured

One run under 15.9 orders/s and 40 product reads/s, each container stopped until its alert fired and
then started again:

| Stopped | Alert | Pending after | Firing after | Value when firing | Resolved after restart |
|---|---|---|---|---|---|
| inventory | `ConsumerLagHigh` inventory / `order.created` | 12 s | 72 s | 1,039 | 11 s |
| billing-worker | `CeleryQueueBacklog` | (already pending) | 55 s | 1,446 | 65 s |
| kafka | `OutboxBacklog` orders | 9 s | 45 s | 700 | 14 s |
| postgres | `ErrorRateHigh` orders and catalog | 11 s | 75 s | 57 % | 121 s |

- No alert was pending or firing in the 40 s of load before the first stop, or in either healthy run.
- Three alerts went pending during recoveries and resolved within their hold time without firing:
  payments' lag (252) and the queue (431) after inventory came back, and inventory's lag (675) after
  Kafka came back.
- With Postgres stopped, `CeleryQueueBacklog` fired as well (488 tasks), because billing-worker could
  not write invoices and its tasks were retrying. It resolved 35 s after Postgres came back.
- `ErrorRateHigh` takes longest to resolve, because the 2-minute rate window still holds the errors.
- Afterwards every lag and outbox count was 0, all 11 targets were `up`, and every paid order had a
  completed invoice, apart from those that the `make test-invoices` runs delete on cleanup.

## HTTP transport (TASK-33)

### Selection

`TRANSPORT` in `.env`, `kafka` by default, is read at startup by orders, inventory and payments,
and each logs it once (`"event": "transport"`). Switching takes an `.env` change and `make up`, which
recreates the three containers.

| Service | `kafka` | `http` |
|---|---|---|
| orders | outbox poller, consumers of `inventory.rejected` and `payment.completed`. `POST /orders` writes the order and its `order.created` row and answers `pending` | no poller, no consumers. `POST /orders` writes the order without an outbox row, calls inventory, then payments, sets the final status and answers with it |
| inventory | outbox poller, `order.created` consumer, no reservation endpoints (404) | `POST /reservations`, `POST /reservations/{order_id}/release`, no poller or consumer |
| payments | outbox poller, `inventory.reserved` consumer, no `POST /payments` (404) | `POST /payments`, no poller or consumer |

Only one path can run, so no order is processed twice. Under `http` nothing is published, so billing
gets no `payment.completed` and renders no invoices: a Kafka run renders PDFs on the same host and an
HTTP run does not, unless billing-worker is stopped for the Kafka run too. Kafka still starts under
`http`, and the services still wait for it.

orders refuses to start with `DB_DRIVER=sync` and `TRANSPORT=http`: the chain exists only in the
async route, so the two experiments stay independent.

### Shared domain code

| Service | Shared code | Kafka path | HTTP path |
|---|---|---|---|
| inventory | `reserve_all(session, order_id, lines)` and `release(session, order_id)` in `inventory/db.py` | `on_order_created` | `POST /reservations`, `POST /reservations/{order_id}/release` |
| payments | `call_provider()` (the 10 ms delay) and `record_payment()` in `payments/payment.py` | `handle` / `on_inventory_reserved` | `POST /payments` |
| orders | `set_status(session, order_id, status)` in `orders/events.py` | status consumers | `orders/chain.py` |

The event handlers keep only what is specific to Kafka: the `processed_events` insert, the outbox
row and the handler metrics (`reservations_total`, `payments_total` and the handler durations,
which therefore stay at 0 under `http`). The log lines `stock reserved`, `order rejected` and
`payment recorded` now come from the shared code, so both transports write them. Under `http` the
endpoints' outcomes are in `http_requests_total` by status (201, 409).

### Reservations

Release has to know what an order reserved, and has to tell a second release from a first, so
inventory records each reservation in `reservations`:

| Column | |
|---|---|
| `order_id` | primary key |
| `lines` | JSONB, `[{"product_id", "quantity"}]` in product ID order |
| `status` | `reserved` or `released` |
| `created_at`, `released_at` | |

`reserve_all` inserts the row first inside its savepoint, `ON CONFLICT DO NOTHING`. A conflict
means the order was already reserved: nothing changes and it reports success, so a second
`order.created` for the same order under a new `event_id`, which used to reserve twice, is now a
no-op. A rejection rolls the savepoint back, so a rejected order has no row. This costs the Kafka
path one `INSERT` per order as well.

`release` is one conditional statement, then one `UPDATE` per line in the stored product ID order,
the same lock order as `reserve_all`:

```sql
UPDATE reservations SET status = 'released', released_at = now()
WHERE order_id = :order_id AND status = 'reserved'
RETURNING lines
```

A second release, or a release for an order with no reservation, gets no row back and changes
nothing. Two concurrent releases queue on the row lock, and the second finds `released`.

`make seed` resets stock but leaves `reservations`, so after a reseed old rows no longer add up to
`stock_reserved`. Nothing releases an order from before the seed, so this matters only to checks
that compare the two: truncate `reservations` when reseeding for such a check.

### Endpoints

| Endpoint | Body | Response |
|---|---|---|
| inventory `POST /reservations` | `order_id`, `lines` of `product_id`, `quantity` | 201 `{order_id, status: "reserved"}`, also for an order already reserved. 409 with `reason`, `product_id`, `requested`, `available`, `missing`, as in `inventory.rejected` |
| inventory `POST /reservations/{order_id}/release` | none | 200 `{order_id, released}`, `released` false when nothing was reserved |
| payments `POST /payments` | `order_id`, `amount` | 201 `{order_id, status: "completed"}`, also for an order already paid |
| orders `POST /orders` | unchanged | 201 with `status` `paid` or `rejected` |

### Timeouts

| Setting | Value | Call |
|---|---|---|
| `HTTP_CONNECT_TIMEOUT_SECONDS` | 0.5 | all three |
| `INVENTORY_TIMEOUT_SECONDS` | 2 | reserve |
| `PAYMENTS_TIMEOUT_SECONDS` | 2 | pay |
| `RELEASE_TIMEOUT_SECONDS` | 0.5 | release |

The per-call value is httpx's read, write and pool timeout. The pool timeout is the wait for a free
connection once all 100 are busy.

- **Pay 2 s.** The payment takes about 13 ms, 10 of them the simulated provider delay; the pay call
  averaged 15 ms at 100 orders/s. 2 s is over 100 times that, so a normal payment does not time out
  and only a stalled payments service does.
- **Reserve 2 s.** 1 to 3 ms normally, seconds only when waiting on a row lock (TASK-15).
- **Connect 0.5 s.** Under a millisecond inside the Docker network. A stopped container fails at once
  (its name no longer resolves, `ConnectError`); the timeout covers a host that does not answer.
- **Release 0.5 s.** The request has already failed, so release gets one short attempt and no retry.

Worst case for one `POST /orders` is connect plus read for each call: 2.5 + 2.5 + 1 = 6 s, well under
k6's 60 s default, so a stalled chain fails in the service rather than in the load generator.

orders uses one `httpx.AsyncClient` per process with 100 connections, all kept alive (httpx keeps
only 20 idle by default, so under load most calls would open a new connection). With more than one
inventory or payments replica, Docker DNS spreads only new connections; a kept-alive connection
stays on the replica it opened to, so the load is not evenly spread.

### Failures and compensation

| Case | Order | Release | Log | Counted as |
|---|---|---|---|---|
| inventory answers 409 | rejected | no | info `order rejected by inventory` with the shortfall | `order_status_transitions_total` only |
| reserve call fails, times out or answers other than 201/409 | rejected | no | error `reserve call failed, order rejected` | `chain_failures_total{call="reserve", cause}` |
| pay call fails, times out or answers other than 201 | rejected | once | error `pay call failed, releasing the reservation` | `chain_failures_total{call="pay", cause}`, `chain_releases_total` |
| release call fails or times out | rejected | | error `release failed, stock may still be reserved` | `chain_release_failures_total{cause}` |

`cause` is the httpx exception class (`ConnectError`, `ConnectTimeout`, `ReadTimeout`, `PoolTimeout`,
`RemoteProtocolError`, ...) or `status_<code>`. Every line carries `order_id` and `correlation_id`.

A timeout gives no answer, and on this path nothing redelivers, so three inconsistencies are
possible. On the Kafka path the broker holds the uncommitted offset instead.

1. **Reserve times out after inventory committed.** The order is rejected and its stock stays
   reserved. The ticket releases only after a failed payment, so nothing gives it back.
2. **Pay times out after payments committed.** The order is rejected and its stock released, but a
   payment exists. There is no refund.
3. **Release times out after inventory committed.** It is logged and counted as failed, but the
   stock was released, so `chain_release_failures_total` is an upper bound.

They are found afterwards with:

```sql
-- rejected orders whose stock is still reserved (1, and a release that really failed)
SELECT o.id FROM orders o JOIN reservations r ON r.order_id = o.id
WHERE o.status = 'rejected' AND r.status = 'reserved';
-- rejected orders with a payment (2)
SELECT o.id FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.status = 'rejected';
```

### Metrics and logs

| Metric (orders) | |
|---|---|
| `chain_call_duration_seconds{call}` | `reserve`, `pay`, `release`: from sending to the response or error, failed calls and the wait for a pool connection included, the same buckets as the HTTP histograms |
| `chain_failures_total{call, cause}` | reserve and pay calls that failed |
| `chain_releases_total` | releases triggered by a failed pay call |
| `chain_release_failures_total{cause}` | release calls that failed |

`order_status_transitions_total` counts the final status on both transports.

orders sends the request's correlation ID as `X-Correlation-ID` on every call, and the middleware
in inventory and payments binds it, so one ID still returns the whole chain from Loki. The `httpx`
logger is set to warning, because it logs every request at info and the receiving service's request
line already covers it.

### Measured

Local Docker, one replica of each service:

- An order with stock under `http`: 201 `paid` in 63 ms. Inventory answered in 11 ms, payments in
  21 ms, one correlation ID in the lines of all three services, and no outbox row was written.
- The same 300 orders (fixed random seed, 1 to 3 lines over products 1 to 40, so most are rejected),
  sent one at a time after a reseed, each waited for until it left `pending`: 71 `paid` and 229
  `rejected` under both transports, identical order by order. Afterwards available plus reserved
  was 495,578 under both, and `stock_reserved` matched the live reservations for every product.
- payments stopped: `ConnectError` on pay, release, stock back, order `rejected`, answered in 0.09 s.
- payments paused: `ReadTimeout` after 2 s, release, order `rejected` in 2.06 s. When unpaused,
  payments recorded the payment: case 2, found by the second query.
- payments paused, inventory paused during the pay call: the release timed out and was logged and
  counted as failed, but inventory handled it from its socket buffer when unpaused and the stock came
  back: case 3.
- payments paused, inventory stopped during the pay call: release `ConnectError`, order `rejected`,
  the unit left reserved and found by the first query, `chain_release_failures_total` 1.
- inventory stopped: reserve `ConnectError`, order `rejected` in 0.04 s, no release.
- Directly against inventory: the same reservation twice reserved once, a release returned the
  units, a second release returned `released: false` with stock unchanged, and 30 of a product with 4
  answered 409 with `missing` 26.
- 100 orders/s for 20 s (2000 orders of 1 to 4 lines over 2000 products): all 201, 867 `paid`, 1133
  `rejected`, no chain failures and no releases. Mean reserve call 6.3 ms, pay call 14.9 ms. Client
  latency p50 8 ms, p95 26 ms, p99 314 ms. Stock totals unchanged.
- After `docker pause` and `unpause`, Docker reported the container unhealthy and `make up` stopped
  on it until the container was restarted. That comes from the test, not from the services.

## Flags wired through (TASK-34)

### What changed

| Flag | Before | Now |
|---|---|---|
| `UVICORN_WORKERS` | passed to catalog only, every other service ran one worker | passed to catalog, orders, inventory, payments and billing; the Dockerfile's `--workers ${UVICORN_WORKERS:-1}` was already there |
| `KAFKA_PARTITIONS` | applied when `make up` creates a topic, `make up` failing on an existing topic with another count, broker auto-creation already off (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`) | the same, plus `make reset-topics` and `make reset` |
| `CELERY_CONCURRENCY` | read by billing-worker (`worker_concurrency`) | unchanged. billing-worker is the only Celery worker since the image pipeline went |

`UVICORN_WORKERS` is one value for every service. Each Uvicorn worker runs its own lifespan, so with
4 workers orders has 8 consumers in group `orders`, and inventory and payments 4 each, which only
helps up to `KAFKA_PARTITIONS`. The outbox pollers of all workers share the rows through
`SKIP LOCKED` (TASK-12). The Prometheus caveat from TASK-23 now applies to every service: a scrape
reaches one worker's registry. Memory with 4 workers, idle: billing 388 MiB of its 512 MiB, the
others about 260 to 280 MiB. Database connections are opened on demand, but at most
5 services × `UVICORN_WORKERS` × `DB_POOL_SIZE` (twice that for catalog and orders under
`DB_DRIVER=sync`, which also keep the async engine) must stay under Postgres' 100.

### Reset

| Command | Does |
|---|---|
| `make reset-topics` | stops orders, inventory, payments and billing, deletes the four topics, waits until Kafka lists none of them, creates them with `KAFKA_PARTITIONS`, then starts the whole stack as `make up` does |
| `make reset` | `make reset-topics`, `make seed`, and `TRUNCATE reservations` |

`make reset` is the environment reset before every measured run, after `make up`. Events still on
the topics are lost, and the consumer groups' committed offsets go with the deleted topics (the
groups showed no current offset afterwards), so consumers start from the beginning of the new,
empty topics. Outbox rows and `processed_events` stay.

`reset-topics` ends by starting the whole stack rather than only the four services: a `make up`
that fails on the partition count has already stopped before recreating any service, so without it
the other flags changed in the same `.env` edit would stay unapplied. This happened in the first
test run below.

### Measured

Local Docker, one replica of each service. Workers and Celery pool children counted in `/proc`
inside each container, the driver from whether psycopg2's C extension is mapped into each Uvicorn
worker, partitions from `kafka-topics.sh --describe`, the cache TTL from redis-cache after a product
request:

- `UVICORN_WORKERS=4`, `DB_DRIVER=sync`, `CACHE_TTL_SECONDS=30`, `CELERY_CONCURRENCY=2`,
  `KAFKA_PARTITIONS=6`: `make up` stopped on `order.created exists with a partition count other than
  KAFKA_PARTITIONS=6`. With `reset-topics` still starting only the four Kafka services, `make reset`
  gave 6 partitions, but catalog kept 1 async worker and a 60 s TTL and billing-worker 5 children.
  After the change above, `make reset` applied everything: 4 workers in each of the five services,
  every catalog and orders worker sync, TTL 30, 6 partitions, 2 pool children. An order reached
  `paid` with a completed invoice.
- `UVICORN_WORKERS=2`, `DB_DRIVER=async`, `CACHE_ENABLED=false`, `TRANSPORT=http`,
  `CELERY_CONCURRENCY=3`, `KAFKA_PARTITIONS=1`, through `make up` (stopped on the partition count) and
  `make reset`: 2 workers per service, async, nothing cached, `POST /reservations` and
  `POST /payments` answering 422, no members in groups `orders`, `inventory` and `payments`,
  1 partition per topic, 3 pool children. An order answered `paid`.

## Configuration matrix and smoke test (TASK-35)

### Matrix

`bench/matrix.yaml` lists the 14 configurations the experiments measure, not the cartesian product
of the flags. Each entry has a `name`, the `experiments` that use it, and `flags` with every flag
the experiments vary, so an entry is a whole configuration and nothing is inherited from `.env`:

| Experiment | Entries | Varies |
|---|---|---|
| E1 driver × workers | `e1-{async,sync}-w{1,2,4}` | `DB_DRIVER`, `UVICORN_WORKERS`, cache off |
| E2 cache | `e1-async-w1` (off), `e2-ttl-10`, `e2-ttl-60` | `CACHE_ENABLED`, `CACHE_TTL_SECONDS` |
| E3 transport | `e2-ttl-60` (kafka), `e3-http` | `TRANSPORT` |
| E4 partitions × replicas | `e4-p1-r1`, `e4-p3-r3`, `e4-p6-r3` | `KAFKA_PARTITIONS`, `INVENTORY_REPLICAS`, `PAYMENTS_REPLICAS` |
| E5 Celery | `e5-c1`, `e5-c4` | `CELERY_CONCURRENCY` |

The flags no experiment varies keep the baseline: async, 1 worker, cache on with TTL 60, kafka,
3 partitions, 1 replica of inventory and payments, concurrency 2. `DB_DRIVER=sync` with
`TRANSPORT=http` is not in the matrix, because orders refuses to start with it (TASK-33). The same
file is what the benchmark harness will iterate over. PyYAML 6.0.3 is in the dev extras for it and
is installed on the host (`pip install pyyaml`), where the bench scripts run.

### Smoke test

`make smoke` (`bench/smoke.py`), or `make smoke ENTRY=<name>` for one entry. Per entry:

1. write the entry's flags into `.env`
2. `docker compose down -v --remove-orphans`, both Compose files
3. `make up OBS=false`, 300 s timeout. It starts Postgres and Kafka, runs the migrations, creates the
   topics with the entry's partition count and then starts the services, so the schema and topics
   exist before any consumer starts (topic auto-creation is off). The ticket's order, `up -d` and
   then migrations, would start consumers on topics that do not exist yet. The monitoring stack is
   left out to keep an entry short.
4. poll `docker compose ps --all` every second until every container is healthy, 120 s timeout. A
   container that has exited fails the entry at once with its name and exit code.
5. `make seed`, keeping the `stock_total` it logs
6. check every flag against the running containers (below)
7. one order of 1 unit of the lowest-ID product with stock, which must end `paid`, and one of the
   lowest-ID product with none, which must end `rejected`. Under `kafka` the response must say
   `pending` and the order is polled every 0.2 s until it leaves `pending`, 30 s timeout. Under
   `http` the response itself must carry the final status, and nothing is polled.
8. `sum(stock_quantity + stock_reserved)` must equal `stock_total`, and no product may be negative
9. in a `finally`, `docker compose down -v --remove-orphans`

Every docker call has a timeout (120 s, 300 s for `make up`), and the HTTP calls 10 s, so a dead
container fails the entry instead of hanging it. Any exception fails only its entry: the reason is
recorded, `docker compose logs --timestamps` goes to `bench/results/smoke/<entry>.log` with the
reason and traceback at the top, before the teardown, and the loop goes on. The run ends with a
table of entry, result, duration and reason, and exits 1 if any entry failed. `.env` is restored
when the run ends, also after Ctrl-C.

The flag checks are the ones TASK-34's script made, now inside the smoke test: Uvicorn workers and
Celery pool children counted in `/proc` of every container, the driver from whether psycopg2's C
extension is mapped into each catalog and orders worker, the cache TTL of a product key in
redis-cache after a request, the transport from `POST /reservations` and `POST /payments` (404 under
`kafka`, 422 under `http`) and from the members of groups `orders`, `inventory` and `payments`, the
partition count of the four topics, and the number of inventory and payments containers. Any
mismatch fails the entry before an order is placed, naming the flag and what was observed.

`make smoke` runs with the variables `make` exported from the original `.env`. The script drops
them, and `MAKEFLAGS`, from the environment of its own commands, because Compose prefers shell
variables over `.env` and would otherwise boot the old values.

Two runs at once destroy each other's containers, since both use the same project name: run one
at a time, and not while working on the stack. A run leaves the stack down with empty volumes, so
`make up` comes next, not `make reset`, which expects migrated tables.

### Measured

Local Docker:

- The whole matrix, twice, the second time after the failure-path changes below: 14 of 14 passed
  both times, in 507 s and 509 s, 31 to 40 s per entry (`e3-http` fastest, the `w2` and `w4`
  entries slowest).
- An entry with `DB_DRIVER: banana` placed before `e3-http`: failed in 23 s with
  `make up OBS=false exited 2: container pracadyplomowa-catalog-1 exited (1)`, the log file
  containing pydantic's `Input should be 'async' or 'sync' ... input_value='banana'`. `e3-http`
  passed afterwards, and the run exited 1.
- Kafka killed 2 s after orders turned healthy: failed in 30 s with `no running kafka container`.
  The first attempt reported `IndexError('list index out of range')` instead, because the script
  took the first of an empty container list; it now names the stopped service.
- orders killed at its first `POST /orders`: failed in 33 s with `GET
  http://localhost:8002/orders/1: [Errno 61] Connection refused`.
- payments paused at the first `POST /orders`: failed in 64 s with `order 1 still pending after
  30 s`, and the teardown removed the paused container.
- After every one of these, no container was left and `.env` was identical to before the run.

## Methodology (TASK-36)

What each variant changes, what stays fixed while it varies, and what the comparison cannot show.
The sections above hold the measurements and the detailed reasoning; this one gathers what a
result depends on, so a chart can be explained without reading the code. A configuration is the
nine flags of one entry in `bench/matrix.yaml` plus every other value in `.env.example`; both are
listed here.

### Experiments

| Experiment | Question | Entries | Varies |
|---|---|---|---|
| E1 | Does async I/O serve the same database-bound handlers better than threads, and how does each scale with processes? | `e1-{async,sync}-w{1,2,4}` | `DB_DRIVER`, `UVICORN_WORKERS` |
| E2 | How much does a cache in front of catalog reads change latency, throughput and database load, and how does the TTL change the hit ratio? | `e1-async-w1` (off), `e2-ttl-10`, `e2-ttl-60` | `CACHE_ENABLED`, `CACHE_TTL_SECONDS` |
| E3 | Event-driven choreography against a synchronous HTTP chain doing the same work: latency to the final status, throughput, behaviour under failure | `e2-ttl-60` (kafka), `e3-http` | `TRANSPORT` |
| E4 | How do partitions and consumer replicas change event throughput and consumer lag? | `e4-p1-r1`, `e4-p3-r3`, `e4-p6-r3` | `KAFKA_PARTITIONS`, `INVENTORY_REPLICAS`, `PAYMENTS_REPLICAS` |
| E5 | How does Celery's pool size change invoice throughput and the time tasks wait in the queue? | `e5-c1`, `e5-c4` | `CELERY_CONCURRENCY` |

Baseline for every flag an entry does not vary: `DB_DRIVER=async`, `UVICORN_WORKERS=1`,
`CACHE_ENABLED=true`, `CACHE_TTL_SECONDS=60`, `TRANSPORT=kafka`, `KAFKA_PARTITIONS=3`, one replica
of inventory and payments, `CELERY_CONCURRENCY=2`. E1 is the exception: all six E1 entries run with
the cache off, so every catalog read reaches the database.

### DB_DRIVER (E1)

**Changes.** At startup, catalog and orders mount one of two routers. `async`: `async def`
handlers on the event loop, SQLAlchemy `AsyncSession` over asyncpg (`catalog/routes/async_routes.py`
with `catalog/db/async_db.py`, the same pair in orders). `sync`: plain `def` handlers, which FastAPI
runs in AnyIO's threadpool, `Session` over psycopg2 (`sync_routes.py` with `sync_db.py`). The two
copies run the same statements in the same transactions; a change to one must be made to both. The
duplication is intentional: it is the object E1 measures, not technical debt to remove.

**Does not change.** Only catalog and orders receive the flag; inventory, payments and billing are
async in every entry. Under `sync` both services still create the async engine as well: orders runs
its outbox poller, cleanup, gauge and Kafka consumers on it, catalog only `/ready`. So only the HTTP
request path differs. Both drivers use the same cache code, an async Redis client (TASK-8), but E1
runs with the cache off.

**Threadpool.** 40 threads per Uvicorn worker process, AnyIO's default (`THREADPOOL_SIZE=40`, TASK-7).
Left at the default so that E1 compares the two drivers as a developer gets them, not two tuned
setups. With a pool of 4 connections, at most 4 of the 40 threads hold a connection at once; the
others wait for one at checkout (SQLAlchemy's 30 s pool timeout), so a larger threadpool would add
waiting threads, not database concurrency. `THREADPOOL_SIZE` is applied in catalog only; orders'
sync handlers use AnyIO's default, which is also 40.

**Held constant.** 4 connections per engine per worker process, no overflow, for both drivers.
Cache off, `kafka`, one replica, the same seed. Both drivers are run at 1, 2 and 4 workers.

**Limitations.**
- Both drivers are bound by the same 4 connections per worker. E1 shows how each one waits for the
  database, threads blocking or coroutines suspended, not how much the database can do.
- orders has 1 CPU, catalog 4. With 4 workers catalog's processes can use 4 CPUs, orders' share one.
- Under `kafka`, `POST /orders` measures the order write and its outbox row, not the saga.
- `e1-sync-w4` can open more connections than Postgres allows (see Connection ceiling).

### UVICORN_WORKERS (E1)

**Changes.** `--workers N` for all five HTTP services (TASK-34). With N above 1, Uvicorn's parent
process spawns N children sharing the listening socket, and the kernel hands each new connection to
one of them. Every worker has its own event loop, threadpool and database pools, and runs its own
copy of whatever background work the service has: outbox poller, Kafka consumers, catalog's Redis
client. N workers are therefore N members of each consumer group and N pollers sharing the outbox
through `SKIP LOCKED`.

**Held constant.** The container's CPU limit (catalog 4, every other service 1) and the pool per
worker (4), so the possible database connections grow with N.

**Limitation: one registry per worker.** Each worker keeps its own Prometheus registry, and
`/metrics` answers from whichever worker gets the scrape's connection. With N above 1 a scrape sees
one worker's counters, successive scrapes can hit different workers, and Prometheus reads the jumps
between them as counter resets: request rates, latency histograms, outbox and handler metrics from
the services are unusable for N above 1. Not solved, because the results do not come from them:
latency and throughput are measured by k6 at the client, which sees every worker, and Prometheus is
used for container resources (cAdvisor), consumer lag (kafka-exporter) and Celery queue depth
(redis-exporter), none of which go through a service's registry. prometheus_client's multiprocess
mode would fix it by writing every observation to memory-mapped files in a shared directory, at a
cost per observation that the experiments would then carry without measuring it.

**Limitation.** Every service except catalog has 1 CPU, so 2 or 4 workers there add processes and
connections but no CPU.

### CACHE_ENABLED and CACHE_TTL_SECONDS (E2)

**Changes.** catalog only. `false`: no Redis client is created, and the handlers run the database
path unchanged. `true`: cache-aside on the two read endpoints (TASK-8):

| Key | Holds | Invalidation |
|---|---|---|
| `product:{id}` | `GET /catalog/products/{id}` | deleted by `PATCH /catalog/products/{id}`, otherwise TTL |
| `product_list:{sha256}` | `GET /catalog/products`, hashed over `category`, `min_price`, `max_price`, `limit`, `offset` | TTL only |

The value is the response JSON exactly as served, so a hit skips the database and Pydantic. Every
write sets the TTL to `CACHE_TTL_SECONDS`. List keys are never invalidated, because finding the
lists that contain a product would mean tracking list membership; a list can show a product's old
values for up to one TTL after a `PATCH`.

**Memory bound.** `redis-cache` has `maxmemory 64mb`, `allkeys-lru`, no persistence, a separate
instance from the Celery broker (which must never evict). 64 MB holds about 32,600 of the 100,000
seeded products, roughly a third, and list entries (41 kB at `limit=20`, 197 kB at `limit=100`)
compete for the same space. Bounded so that the cache behaves like one whose working set is larger
than its memory: without the bound the whole catalogue would fit, every read would hit after
warm-up, and E2 would measure Redis rather than caching. The bound also keeps the instance inside
its 512 MB container.

**Held constant.** Everything at baseline except the two flags. Stock is not in the cached payload,
so orders never make a cached product stale and E2 is independent of the order flow (TASK-15).

**Limitations.**
- The hit ratio depends on which keys k6 requests, uniform or skewed, as much as on the TTL. The
  load profile is part of the configuration and has to be reported with the result.
- `make seed` and `make reset` do not clear `redis-cache`. A run started right after another starts
  with a warm cache unless it is flushed:
  `docker compose -f infra/docker-compose.yml --project-directory . exec redis-cache redis-cli FLUSHALL`.

### TRANSPORT (E3)

**Changes.** orders, inventory and payments, at startup (TASK-33).

| | `kafka` | `http` |
|---|---|---|
| `POST /orders` | writes the order and its `order.created` outbox row, answers `pending` | writes the order without an outbox row, calls `POST /reservations` on inventory, then `POST /payments`, sets the final status and answers with it |
| Background | outbox pollers in orders, inventory and payments; consumers of `order.created`, `inventory.reserved`, `inventory.rejected`, `payment.completed` | none |
| Endpoints | the HTTP endpoints of inventory and payments answer 404 | the consumers do not run |

**Shared domain code.** Both paths call the same functions, so they do the same database work:

| Service | Code |
|---|---|
| inventory | `reserve_all` and `release` in `inventory/db.py` |
| payments | `call_provider` (the simulated delay) and `record_payment` in `payments/payment.py` |
| orders | `set_status` in `orders/events.py` |

What only the Kafka path does: the `processed_events` insert in every consumer, the outbox rows, the
handler metrics. What only the HTTP path does: three HTTP calls from orders, and the release.

**Timeouts** (orders, `http` only). Connect 0.5 s for every call. Read 2 s for reserve and for pay,
0.5 s for release. A payment takes about 13 ms, 10 of them the simulated delay, so 2 s is over 100
times a normal payment: only a stalled payments service times out. The worst case for one
`POST /orders` is 6 s, well under k6's 60 s default, so a stalled chain fails in the service and not
in the load generator. orders keeps one `httpx.AsyncClient` per worker with 100 connections, all
kept alive.

**Compensation.** Under `http`, if the pay call fails or times out after stock was reserved, orders
calls `POST /reservations/{order_id}/release` once and rejects the order; a failed release is
logged and counted, and the stock stays reserved. Under `kafka` there is nothing to undo: a handler
that fails leaves its offset uncommitted, the broker redelivers the event until it succeeds, and
payments never fails for business reasons. The broker holds the work; the synchronous chain has to
unwind its own.

**Held constant.** The domain functions and their SQL, async driver, 1 worker, 1 replica, cache on,
the same seed. `KAFKA_PARTITIONS=3` matters under `kafka` only.

**Limitations.**
- **Latency does not mean the same thing.** Under `kafka` `POST /orders` returns before any work
  is done, so its latency cannot be compared with the `http` response. The comparable number is the
  time from the request to the final status: under `kafka` by polling `GET /orders/{id}`, or from
  `orders.updated_at` − `orders.created_at`.
- **The Kafka path waits on three outbox polls.** `order.created`, `inventory.reserved` and
  `payment.completed` each sit in an outbox until the next poll, every 100 ms, so about 50 ms each
  on average (TASK-12 measured a p50 outbox lag of 56 ms). Roughly 150 ms of the end-to-end time
  under `kafka` is this interval, a property of the transactional outbox and its poll interval
  rather than of Kafka.
- **Billing does work only under `kafka`.** Paid orders get a PDF invoice on billing-worker, which
  uses the same host. Stop billing-worker in E3's Kafka runs, or report that it was running.
- **Throughput cap under `kafka`.** Each partition handles one event at a time, so payments handles
  at most about partitions / 13 ms, around 225/s at 3 partitions (measured 201/s, TASK-17). Above
  that, lag grows without bound and latency measures the queue.
- **Three inconsistencies a timeout can leave** under `http`: a reservation committed after its
  call timed out stays reserved; a payment committed after its call timed out remains for a
  rejected order; a release that timed out may have succeeded. Queries that find them are in
  TASK-33.
- `TRANSPORT=http` needs `DB_DRIVER=async`; orders refuses to start otherwise.

### KAFKA_PARTITIONS, INVENTORY_REPLICAS, PAYMENTS_REPLICAS (E4)

**Changes.** The partition count of all four topics, set when `make up` creates them. A topic's
partition count cannot change in place, so `make reset-topics` deletes and recreates them (TASK-34).
The replicas flags set the number of inventory and payments containers.

**Partitions are the unit of consumer parallelism.** A consumer process starts one task per
partition assigned to it. Within a partition, events are handled one at a time in offset order and
the offset is committed after each; partitions run concurrently (TASK-17). So at most
`KAFKA_PARTITIONS` events of a topic are handled at once per consumer group, however many replicas
run, and the group's throughput is capped at about partitions / handler duration: for payments,
about 75/s with 1 partition and 225/s with 3.

**Replica ceiling.** A group's members are its replicas times `UVICORN_WORKERS` (orders has two
consumers per worker). Kafka gives each partition to one member, so members beyond the partition
count get none and stay idle. At `e4-p3-r3` each member has one partition; at `e4-p6-r3` each has
two, handled concurrently. Replicas add processes and CPU (1 CPU each), not concurrency beyond the
partition count.

**Held constant.** `kafka`, async, 1 worker, cache on. One broker (2 CPUs, 512 MB heap), replication
factor 1. Messages are keyed by order ID, so every event of one order goes to one partition, in order.

**Limitations.**
- One broker and replication factor 1: no replication cost and no broker failover.
- Partitions apply to all four topics, `payment.completed` included, so billing's consumer changes
  with them too.
- Deleting topics resets the consumer groups' offsets; a reset run starts from empty topics.

### CELERY_CONCURRENCY (E5)

**Changes.** The number of prefork pool processes in the billing-worker container
(`worker_concurrency`). One container, 2 CPUs, 1 GB.

**Held constant.** One billing-worker replica, queue `cpu`, `worker_prefetch_multiplier=1`,
`task_acks_late`, up to 5 retries with backoff factor 2 and jitter, broker visibility timeout 120 s
(TASK-9, TASK-21). Billing gets tasks only under `kafka`.

**Limitations.**
- Above 1, the worker's own metrics (`celery_task_*`, queue wait included) come from one pool child
  only (TASK-10): at concurrency 4 they cover about a quarter of the tasks. Queue depth is read from
  redis-broker by redis-exporter and is complete.
- `e5-c4` runs 4 processes on 2 CPUs. Rendering a PDF is CPU-bound, so above 2 the extra processes
  share the CPUs.

### Constants

Fixed in every configuration; changing any of them changes the results.

| Constant | Value | Where |
|---|---|---|
| Simulated payment delay | 10 ms, `asyncio.sleep`, before the transaction opens; a payment takes about 13 ms | `PROVIDER_DELAY_SECONDS`, `payments/payment.py` |
| Database pool | 4 connections per engine per Uvicorn worker, no overflow, the same for both drivers | `DB_POOL_SIZE=4`, `DB_MAX_OVERFLOW=0` |
| Threadpool | 40 threads per worker (sync handlers only) | `THREADPOOL_SIZE=40`, AnyIO default |
| Celery | concurrency 2 outside E5, prefork, prefetch 1 | `CELERY_CONCURRENCY` |
| Outbox | poll every 100 ms, up to 100 rows per pass | `OUTBOX_POLL_INTERVAL_SECONDS=0.1` |
| Kafka consumers | one event at a time per partition, offset committed after each | `shared/kafka.py` |
| HTTP chain | connect 0.5 s, reserve 2 s, pay 2 s, release 0.5 s, 100 kept-alive connections | `.env.example`, `orders/main.py` |
| Seed | 100,000 products, stock uniform 1 to 10 from random seed 5, 10 % set to 0: 10,032 products at zero, 495,578 units | `catalog/seed.py`, `SEED_ZERO_STOCK_FRACTION=0.1` |
| Cache | 64 MB, `allkeys-lru`; TTL 60 s outside E2 | `infra/docker-compose.yml` |
| Prometheus | scrape and rule evaluation every 5 s, scrape timeout 3 s, retention 30 days; cAdvisor housekeeping 5 s | `infra/prometheus/prometheus.yml` |
| Postgres | 18.6 with its default configuration, untuned: `max_connections` 100 | image default |
| Python | 3.12.14, library versions pinned in `pyproject.toml` | `infra/Dockerfile` |

Container limits (`cpus`, `mem_limit`):

| Container | CPUs | Memory |
|---|---|---|
| postgres | 4.0 | 1 GB |
| catalog | 4.0 | 4 GB |
| kafka | 2.0 | 1 GB (heap 512 MB) |
| billing-worker | 2.0 | 1 GB |
| orders, inventory, payments, billing | 1.0 each | 512 MB each |
| redis-cache, redis-broker | 1.0 each | 512 MB each |
| prometheus, loki | 1.0 each | 1 GB each |
| flower, cadvisor, grafana | 1.0 each | 512 MB each |
| alloy, postgres-exporter, redis-exporter, kafka-exporter | 0.5 each | 256 MB each |

Images are pinned by digest in the Compose files, with the version in a comment: Postgres 18.6,
Kafka 4.3.1 (KRaft, single node), Redis 8.10.2, Prometheus v3.15.0, Grafana 13.2.4.

### Connection ceiling

Pools open connections on demand, so these are upper bounds. Each engine has 4; under `sync`,
catalog and orders have two engines per worker. billing-worker opens one connection per running
task (`NullPool`). Postgres allows 100.

| Entry | catalog | orders | inventory | payments | billing | billing-worker | Total |
|---|---|---|---|---|---|---|---|
| any w1, 1 replica | 4 | 4 | 4 | 4 | 4 | 2 | 22 |
| `e1-sync-w1` | 8 | 8 | 4 | 4 | 4 | 2 | 30 |
| `e1-async-w4` | 16 | 16 | 16 | 16 | 16 | 2 | 82 |
| `e1-sync-w4` | 32 | 32 | 16 | 16 | 16 | 2 | **114** |
| `e4-p*-r3` | 4 | 4 | 12 | 12 | 4 | 2 | 38 |
| `e5-c4` | 4 | 4 | 4 | 4 | 4 | 4 | 24 |

Only `e1-sync-w4` can exceed the limit. In practice catalog's async engine under `sync` opens at most
one connection per worker (`/ready`), and inventory, payments and billing need at most one per
partition being handled, so the real peak is lower; it has not been measured under load. The
comment in `.env.example` gives 80 as the worst case, which leaves out the second engine under
`sync` and billing-worker.

### Known limitations

- **Instrumentation overhead is not measured.** Metrics are always on; there is no switch to turn
  them off. Every request goes through the middleware (route matching, four metric updates, one
  log line), and handlers, the outbox, Kafka consumers and Celery tasks update histograms. The cost
  is in every configuration, but not equally: the Kafka path has more instrumented steps than the
  HTTP path. The only part measured is scraping, about 0.15 % of orders' CPU (TASK-23). The thesis
  must not call the overhead negligible.
- **One database shared by all five services**, not one per service. One Postgres container, one
  Alembic chain, unique table names. Database-per-service would put four more Postgres instances on
  the same host, competing for the CPU and memory the experiments measure, and none of the
  experiments is about data isolation. The consequences: every service contends for the same
  Postgres (4 CPUs, 1 GB, default configuration), so its CPU and row locks couple the services, and
  load on one shows up in the others' latency. Some reads cross service boundaries in a way
  database-per-service would not allow: orders reads `products.price` and `products.name` when it
  writes an order (TASK-11), and inventory keeps stock in two columns of catalog's `products`
  (TASK-15). Ownership is a convention, not enforced.
- **Payments always succeed.** The only business rejection is out of stock, decided by inventory
  before payment. The Kafka saga therefore has no compensating flow, and the only compensation in
  the system, the release, runs under `http` and only after a transport failure. The results say
  nothing about the cost of compensation in a choreographed saga.
- **Status `reserved` is never set.** Orders consumes only `inventory.rejected` and
  `payment.completed`, so an order goes from `pending` straight to `paid` (TASK-17).
- **The envelope field is `correlation_id`**, where the project brief calls it `request_id`. Same
  role: it travels from the HTTP request through every event and into the Celery task headers.
- **One host.** All containers share the host's CPU and clock. Cross-process timings (outbox lag,
  Celery queue wait) rely on that shared clock. The values measured in this file come from local
  Docker on a laptop; the measurement server's specification is still open.
- **Stock runs down during a run**, so the rejection rate rises with it. `make reset` before every
  measured run restores it, along with fresh topics and an empty `reservations` table.
- **Flower adds broker traffic.** With `OBS=true` Flower switches task events on in every worker,
  and they stay on after Flower stops until the worker restarts (TASK-9). Restart billing-worker
  before a measured run without Flower.
- **The Kafka path does idempotency work the HTTP path does not**: one `processed_events` insert per
  event in every consumer. The HTTP path has no redelivery and so no deduplication; this is part of
  what E3 compares, not a difference to remove.

### Reproducing a configuration

1. `cp .env.example .env` and set the four passwords to any values. Every other value in
   `.env.example` is the value the experiments use.
2. Set the nine flags of the entry from `bench/matrix.yaml` in `.env`.
3. `make smoke ENTRY=<name>` boots the entry from empty volumes, checks that every flag took effect
   in the running containers, and runs one paid and one rejected order. It leaves the stack down.
4. `make up` (with `OBS=true` for the monitoring), then `make reset`.
5. Flush `redis-cache`, and restart billing-worker if Flower ran before.
6. Warm up, then measure.

## Load scenarios (TASK-37)

### Scripts

`bench/scenarios/`, k6 2.2.0. A script defines traffic only; which experiment it serves is decided
by the `.env` flags of the entry it runs against.

| Script | Traffic | Parameters | Experiments |
|---|---|---|---|
| `catalog.js` | `GET /catalog/products/{id}` (90 %) and `GET /catalog/products?limit=20&offset=…` (10 %) | `RATE`, `WARMUP`, `DURATION` | E1, E2 |
| `orders.js` | `POST /orders`, 1 to 3 lines | `RATE`, `WARMUP`, `DURATION`, `NO_STOCK_SHARE` | E3, E4, E5 |
| `mixed.js` | both at once, as two independent arrival rates | `RATE`, `WARMUP`, `DURATION`, `READ_SHARE`, `NO_STOCK_SHARE` | E1 |

The ticket named E5 for `catalog.js`, and E4a, E4b, E4c and E6. This plan has no such
experiments, and E5 (Celery) is fed by paid orders, so the table maps the scripts to E1–E5 as they
are. `mixed.js` serves E1 because `DB_DRIVER` changes both catalog and orders.

`common.js` holds what the three share: parameters, the scenario definition, the ID choice, the
order body and the summary.

### Open model

Every script uses `constant-arrival-rate`: k6 starts requests on a fixed schedule whether or not
earlier ones have returned. A closed model (a fixed number of VUs that each wait for their answer)
slows down with the system and stops sending exactly when the system is slow, so the worst
latencies are never sampled and p99 comes out too good (coordinated omission).

k6 needs a free VU to start a request. VUs for 0.5 s of latency at `RATE` are created before the
start, and up to 2 s on demand. A request k6 cannot start because all VUs are busy is not sent and
is counted in `dropped_iterations`, which is in the summary: any noticeable count means the system
was saturated and its latency is longer than the percentiles show. The cap exists because without
it k6 grew to 20,000 VUs and its 2 GB limit at 2,000/s against a saturated catalog. With the cap,
k6 used at most 2.2 GB of its 4 GB. Fewer VUs created up front (`RATE`/10) made k6 drop a handful of
iterations at light load whenever one request stalled, because creating VUs mid-run is slow.

`RATE` is per second, but each scenario's rate is set per minute, so a share of `RATE` in
`mixed.js` need not be a whole number per second. Arrivals are evenly spaced, not Poisson.

### Traffic

**Catalog reads.** Product IDs follow a power law with exponent 1: `P(id ≤ k) = ln(k + 1) / ln(N + 1)`,
N the product count read from `GET /catalog/products?limit=1` at setup. At 100,000 products the
lowest 1,000 IDs get 60 % of requests and the lowest 32,600 (what 64 MB of cache holds, TASK-8)
about 90 %. Uniform IDs would make nearly every read a miss and E2 would show no difference. List
pages use the same law over the first 50 pages of 20. The 10 % list share, the 50 pages and the
exponent are constants in `common.js`, the same in every run.

**Orders.** 1 to 3 lines, equally likely, quantity 1, customer ID uniform from 1 to 10,000. Products
are drawn uniformly from those with stock, so stock runs down evenly and the hot catalog products
do not sell out first. With probability `NO_STOCK_SHARE` one line is a product seeded with no stock,
which inventory rejects, so `NO_STOCK_SHARE` is the share of rejected orders as long as stock lasts.
`make seed` writes those product IDs to `bench/results/zero_stock.json`, which the scripts read; the
seed is deterministic, so the file only changes with the seed.

**Mixed.** `RATE × READ_SHARE` reads as in `catalog.js` and the rest orders as in `orders.js`, each
its own arrival rate, so slow orders do not hold back reads.

### Parameters

All required, no defaults; k6 stops at start with the name of a missing or out-of-range one.

| Parameter | Meaning |
|---|---|
| `RATE` | requests per second, total across reads and orders in `mixed.js` |
| `WARMUP` | seconds at `RATE` before measuring, 0 for none |
| `DURATION` | measured seconds |
| `NO_STOCK_SHARE` | 0 to 1, share of orders with a product that has no stock |
| `READ_SHARE` | 0 to 1, share of `RATE` that is reads (`mixed.js`) |

The warm-up is a separate k6 scenario at the same rate, tagged `phase: warmup`; the measured one
starts when it ends and is tagged `phase: measure`. Only the measured phase is in the summary.

### Summary

`handleSummary` writes JSON to stdout, redirected into a file per run. A short line goes to
stderr. Fields, measured phase only:

| Field | |
|---|---|
| `params` | the parameters of the run |
| `count`, `rate_per_second` | completed requests and their rate over `DURATION` |
| `error_rate`, `errors` | share and number of responses that were not 2xx/3xx, timeouts included |
| `latency_ms` | min, med, avg, p90, p95, p99, max of `http_req_duration` |
| `dropped_iterations` | requests not sent because every VU was busy |
| `endpoints` | the same per `product`, `list` and `order` |
| `order_statuses` | orders by the status in the response: always `pending` under `kafka`, `paid` or `rejected` under `http` |

Under `kafka` the final status of an order is in the database, not in the response, so paid and
rejected counts and the time to the final status come from `orders` (`updated_at − created_at`).

### Where k6 runs

In the `k6` container on the Compose network, sending to `http://catalog:8000` and
`http://orders:8000` by service name, so the requests take the same path between containers as
the services' own calls. It has the profile `k6`, so `make up` does not start it.

k6 gets cores of its own. Every other container, monitoring included, has
`cpuset: ${SUT_CPUSET}` and k6 has `cpuset: ${K6_CPUSET}`, two disjoint sets in `.env`. `cpus` alone
is a CFS quota, which limits how much CPU a container gets but not where it runs, so without the
cpusets the load generator and the services would share cores and k6's own work would show up as
longer response times of the system. `.env.example` splits 10 CPUs into 0–7 and 8–9; set both for
the host. k6 used at most 0.62 of a core, at 2,500 requests per second against a saturated
catalog, so two cores leave room.

On Docker Desktop the cpusets pin containers to vCPUs of its Linux VM, and the VM's vCPUs are
threads the host schedules among its other programs, so on a laptop the separation is not real.
On a Linux server they are real cores. A separate host for k6 would also work, but would need the
services' ports published and would add a network hop that the in-network runs do not have.

Run, with the stack up and `make reset` done:

```
docker compose -f infra/docker-compose.yml --project-directory . run --rm -T k6 run -q \
  -e RATE=800 -e WARMUP=60 -e DURATION=300 scenarios/catalog.js > bench/results/catalog.json
```

### Ramp test

**Provisional: measured on the laptop** (Docker Desktop, 10 vCPUs, 16 GB), not on the measurement
server. Repeat it there before the matrix is measured; these levels only fix the order of magnitude.

Procedure: the same scripts at increasing constant rates, one step per rate, 10 s warm-up and 40 s
measured. A ramp within one k6 run (`ramping-arrival-rate`) would mix the queue built at one rate
into the next. Before each step the driver waits until no order and no invoice is pending; before
each order step it reseeds 100,000 products and runs `VACUUM ANALYZE products`. A step counts as
saturated with more than 1 % of iterations dropped or more than 1 % errors, and the ramp stops after
two saturated steps. Under `kafka` the step also records orders still pending at its end, the
invoice backlog, and p50/p99 of `updated_at − created_at` once drained.

| Scenario, entry | Clean | Saturated | Knee |
|---|---|---|---|
| `catalog.js`, `e1-async-w1` (cache off) | 600/s p99 25 ms; once clean up to 1,200/s | 800–1,200/s in other runs: p99 0.3–0.9 s, hundreds dropped; 1,500/s p99 0.27 s; 2,000/s p50 7.6 s | **800–1,200/s** |
| `catalog.js`, cache on, TTL 60 | 500/s p99 5 ms; once clean up to 2,000/s | 1,000/s p99 0.94 s in a second run, on `e3-http` (same catalog flags); 2,500/s 20,000 dropped in both | **1,000–2,000/s** |
| `mixed.js`, `e1-async-w1`, `READ_SHARE=0.9` | 400/s p99 42 ms | 500/s p99 2.0 s, 876 dropped, invoices backlog not drained in 15 min | **400–500/s** |
| `orders.js`, `e2-ttl-60`, billing-worker stopped (saga) | 150/s, end-to-end p50/p99 245/404 ms | 200/s end-to-end 1.3/2.7 s; 250/s 2,099 pending at the end, 7.6/11.8 s | **≈200/s** |
| `orders.js`, `e2-ttl-60`, billing-worker running (invoices) | 40/s, no backlog | 50/s 493 invoices queued at the end, 60/s 1,059, 80/s 2,067 | **40–50/s** (36–44 invoices/s) |
| `orders.js`, `e3-http` | 150/s p50 19 ms, p99 216 ms | 200/s p99 2.4 s, 196 dropped; 250/s 187/s achieved, p99 6.4 s | **150–200/s** |

All at `NO_STOCK_SHARE=0.1`. Rejected orders came out at 9–13 % of the orders per step.

What the ramp showed besides the knees:

- **Run-to-run variance on the laptop is large.** The same catalog step was clean in one run and
  saturated in another, and the cache-on knee moved between 1,000/s and 2,000/s. Near a knee, latency
  depends on stalls on the host as much as on the configuration. This is the main reason the levels
  must be measured again on the server, with 5 repetitions per level as planned.
- **catalog with the cache off is bound by its 4 connections**, not by CPU: catalog used 0.9 of a
  CPU and Postgres 0.6 at the knee. A list page holds a connection for 20–40 ms, so the 10 % list
  share alone keeps more than half the pool busy at 800/s.
- **A freshly seeded `products` table is slow.** Right after the seed, catalog at 800/s had p99 969 ms
  and 541 dropped, against p99 7 ms on the same table later; autovacuum reached the table about a
  minute after the seed. `make seed` and `make reset` leave the table in that state, so a measured run
  needs a warm-up longer than that, or a `VACUUM ANALYZE products` after seeding (not added here).
- **Leftover work distorts the next run.** billing-worker went on rendering a backlog of 1,176
  invoices at 1.8 CPUs after an order run, and a catalog ramp in that time saturated early. Wait
  for pending orders and invoices to reach zero before a run.
- **billing-worker saturates first under `kafka`.** With concurrency 2 it renders 36–44 invoices/s,
  so from about 45 orders/s the invoice queue grows and billing-worker takes 2 CPUs of the shared
  cores for as long as it drains. Above that rate, every `kafka` run has billing-worker at full load
  in the background; E3 already says to stop it or report it.
- **The cache works with this distribution**: the product hit ratio was 62 % in the first 50 s after
  a flush, 71–75 % afterwards.
- Under `kafka`, the time to the final status at low load is 170–250 ms p50, about 150 ms of it three
  outbox polls (TASK-12); under `http` it is 17 ms.

### Levels

Three or four per experiment, below, near and above the knee of the entry it is measured on. Each
is the `RATE` of a run; `NO_STOCK_SHARE=0.1` and `READ_SHARE=0.9` in every run.

| Experiment | Script | Levels (requests/s) | From |
|---|---|---|---|
| E1 | `catalog.js` | 400, 800, 1,200, 1,600 | cache-off knee 800–1,200 at `w1` |
| E1 | `mixed.js` | 200, 300, 400, 500 | knee 400–500 at `w1` |
| E2 | `catalog.js` | 400, 800, 1,200, 1,600 | the same as E1, so cache off and on meet the same load; cache on saturates from 1,000–2,000 |
| E3 | `orders.js` | 50, 150, 200, 250 | `http` knee 150–200, `kafka` saga knee ≈200 |
| E4 | `orders.js` | 50, 100, 200, 300 | the cap of about partitions / 13 ms (TASK-17): 75/s at 1 partition, 225/s at 3 |
| E5 | `orders.js` | 20, 40, 60, 80 | invoice knee 40–50 at concurrency 2 |

Limits of these levels:

- Only the entries in the table above were ramped. `w2` and `w4` (E1), `e4-*` and `e5-c1`, `e5-c4`
  were not. At `w4` catalog may not saturate even at 1,600/s, and `e4-p6-r3` may not at 300/s, so
  their curves may lack the "above" point; ramp them on the server first.
- E4's levels come from the measured cap per partition and the `e2-ttl-60` saga knee, not from a
  ramp of the E4 entries.

## Run module (TASK-38)

### Sequence

`bench/core/runner.py`, `run(name, flags, scenario, params, results_dir, during=None)`. Every
experiment calls it once per run; none has its own copy of the sequence.

1. write `flags` into `.env`, keeping every other line
2. `docker compose down -v --remove-orphans`, both Compose files
3. `make up OBS=true`, 600 s timeout. It starts Postgres and Kafka, runs the migrations, creates the
   topics and then starts the services. The ticket's order (start, wait, then migrate) would start
   consumers on topics and tables that do not exist yet (TASK-35). The monitoring stack is always
   on, since the Prometheus results need it.
4. poll `docker compose ps --all` every second until every container is healthy, 180 s timeout; a
   container that has exited fails the run at once with its name and exit code
5. `make seed`: 100,000 products, `VACUUM ANALYZE products`, and `bench/results/zero_stock.json`.
   The vacuum is new in `make seed`, because a freshly loaded table made catalog's p99 jump from
   7 ms to 969 ms for about a minute (TASK-37)
6. check every flag in the running containers, with the checks of the former smoke test (TASK-35):
   Uvicorn workers and Celery pool children from `/proc`, the driver from psycopg2's C extension,
   the cache TTL of a product key, the transport from the HTTP endpoints and the consumer groups,
   partitions per topic, inventory and payments containers. A mismatch fails the run, naming the
   flag and what was observed
7. warm-up: `scenario` with `DURATION=WARMUP`, its summary kept as `<name>.warmup.json`
8. measured run: `scenario` with `WARMUP=0`, summary `<name>.k6.json`, `during` alongside
9. collect (below)
10. in a `finally`: `docker compose down -v --remove-orphans`, then `.env` restored to what it was

Every command has a timeout (120 s, 600 s for `make up` and `make seed`, k6 its duration plus
120 s). A container that is unhealthy, a flag that did not apply, a failed command or an exception
in `during` raises `Failed`; the container logs (`docker compose logs --timestamps`) go to
`<name>.log` with the reason and traceback at the top before the teardown, so a failed run never
leaves containers for the next one to trip over.

Warm-up and measurement are two k6 runs, not one with `WARMUP`, so the measured window and the
start of `during` are exact. Between them the load stops for the 1–2 s k6's container takes to
start.

### during

A function with no arguments, run in a thread from the moment the measured k6 run starts, about a
second before its first request; the experiment decides inside it when to act, for example stopping
a container after 30 s or starting a profiler. The run waits for it up to 120 s after k6 ends, and
an exception in it fails the run.

### Record

One flat dict, for the experiment to write as a CSV row: `name`, `scenario`, the nine flags, the
k6 parameters, `valid`, `invalid_reason`, `failed_share`, then:

- **k6** (`bench/core/collect.py`, from `<name>.k6.json`): `k6_count`, `k6_rate_per_second`,
  `k6_error_rate`, `k6_errors`, `k6_dropped_iterations`, `k6_latency_ms_{min,med,avg,p90,p95,p99,max}`,
  the same per endpoint (`k6_product_…`, `k6_list_…`, `k6_order_…`), `k6_order_statuses_*`,
  `k6_started_at`, `k6_total_seconds`.
- **Prometheus**, range queries over `[k6_started_at, k6_started_at + k6_total_seconds]` at the 5 s
  scrape step, each as `<metric>_mean` and `<metric>_max` over the window's samples:

| Metric | Query | Per |
|---|---|---|
| `cpu` | `rate(container_cpu_usage_seconds_total[15s])`, in CPUs | container, e.g. `cpu_catalog_1`, and `cpu_k6` |
| `memory_mib` | `container_memory_working_set_bytes` | container |
| `consumer_lag` | `sum(kafka_consumergroup_lag)` | consumer group |
| `queue_depth` | `redis_key_size` in redis-broker | — |
| `queue_wait_seconds` | `rate(…_sum[15s]) / rate(…_count[15s])` of `celery_task_queue_wait_seconds` | — |
| `cache_hit_ratio` | hits / (hits + misses), `rate(…[15s])` | `product`, `product_list` |
| `outbox_lag_seconds` | as queue wait, of `outbox_lag_seconds` | service |

Before querying, the module polls until every target has been scraped after the window ends
(`min(timestamp(up))`), 60 s timeout, so the last samples are in.

The columns depend on the run: a container, group or cache that has no series in the window has no
column (consumer lag before any group has committed an offset, the cache hit ratio with the cache
off), and one whose samples are all NaN (a histogram with no events) is empty. An experiment's CSV
has to take the union of its records' columns.

What the numbers mean:

- Histogram metrics are the mean over each 15 s, so their `_max` is the worst 15 s, not the worst
  event, and `_mean` is the mean of those, not weighted by events.
- The 15 s rate window reaches back before the window's start, into the gap and the warm-up.
- With `UVICORN_WORKERS` above 1, cache hit ratio and outbox lag come from one worker per scrape
  and are unusable (TASK-36); with `CELERY_CONCURRENCY` above 1, queue wait comes from one pool
  child (TASK-10). CPU, memory, consumer lag and queue depth do not go through a service's registry
  and are complete.

### Invalid runs

A run where more than 5 % of the requests failed (`k6_errors`) or were never sent
(`k6_dropped_iterations`) is returned with `valid` false and a reason, and its logs are written.
Dropped requests count because an outage shows up mostly as dropped requests, not as errors: with
catalog stopped for 15 s of a 40 s run at 100/s, k6 counted 1.1 % errors and 1,735 dropped
requests, 44 % of the total, as its VUs hung on connections to the stopped container. 5 % is the
threshold of the 5xx alert (TASK-27).

### Measured

Local Docker, `e2-ttl-60`, `catalog.js` at 100/s, 10 s warm-up, 40 s measured:

- A full run took 103 s from `down -v` to teardown, and its record had 144 columns: 4,001 requests,
  100.03/s, no errors, p99 12 ms, catalog 0.09 CPUs on average, k6 0.03.
- `during` stopping redis-cache 9 s into the measured window and starting it again 11 s later: both
  times fell inside the window recorded from k6.
- `CACHE_TTL_SECONDS: 10` with the write to `.env` suppressed: failed with
  `flag not applied: CACHE_TTL_SECONDS=10 but TTL 60`, before any load, with the log written.
- catalog stopped for 15 s by `during`: `valid` false, `44.0% of requests failed or dropped`.
- An unplanned fault in the first version (Compose's warnings on stderr were parsed as JSON):
  the run failed with the traceback and the logs in `<name>.log`.
- After each of these, no container of the project was left and `.env` was identical to before.
