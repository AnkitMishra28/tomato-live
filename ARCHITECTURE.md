# Tomato Live architecture

```mermaid
flowchart TD
  API[FastAPI and JWT] --> O[(Orders and payments)]
  API --> G[(Rider positions and R Tree)]
  O -->|READY transaction| J[(Due jobs)]
  J --> W[Async worker]
  W -->|Candidates| G
  W --> F[(Expiring offers)]
  F --> A[Accept transaction]
  A --> O
  O --> S[Customer SSE and support]
  G --> S
```

All tables share a local SQLite database in WAL mode. main.py handles HTTP, authentication and tracking. store.py owns the schema, location index and worker. support.py classifies intents and formats tool results.

## Data and guarantees

| Table | Key and invariant |
| --- | --- |
| actors / geo | Stable integer row key links each rider to one indexed point. External IDs are random. |
| orders | Unique customer and idempotency key, normalized request for conflict checks, one rider column. Active loads count READY with rider and PICKED_UP. |
| payments | Unique provider event and unique order prevent double credit. Signature is checked against the original bytes before parsing. |
| jobs | One due time per READY unassigned order, indexed by due time. |
| offers | One OPEN and one WON maximum per order, enforced by partial unique indexes. |

## Three walkthrough questions

**How can two workers avoid double assignment?** READY and its queue entry commit together. A worker takes the SQLite write lock with BEGIN IMMEDIATE before selecting up to twelve due jobs. It reserves capacity with open offers and advances the due time atomically. A crash before commit rolls back the batch. A restart finds pending work on disk. An accept takes the same lock, verifies rider, deadline, freshness and capacity, then conditionally updates only READY orders without a rider. A trigger checks capacity again. Winning the offer and removing the job commit together. Delivery and cancellation release capacity because load is derived from state.

**What if acceptance arrives late?** The server samples time after acquiring the write lock. At or beyond expiry it returns 409 even if the worker has not swept the row. The worker expires the offer and skips that rider for the next 30 seconds. With no candidate it retries every second. A previously offered rider can be retried later. Offline riders cannot accept. A silent assigned rider produces a missing ETA and an ops signal. Automatic reassignment after acceptance is deliberately excluded to avoid two pickups.

**How do pings scale?** 100 riders at five-second intervals average 20 writes per second. Each transaction overwrites the last point and updates its R*Tree entry. No append-only ping log grows with time. Dispatch filters a bounding box then checks exact great-circle distance within 5 km, availability and freshness. At 60 seconds since last server receipt a rider is excluded, without requiring a cleanup job. Dense areas cost more because all candidates inside the box must be checked.

## Trade-offs

- One writer serializes decisions across processes on the same local disk. Synchronous SQLite operations can stall the event loop. The local trial does not establish full-day throughput. For multiple hosts migrate durable state to PostgreSQL with row locks on orders and riders, indexed spatial search and transactional job claiming.
- SSE emits a snapshot on connect, checks for changes every 500 ms, sends a heartbeat about every 15 seconds and closes after a terminal snapshot. Rapid intermediate changes may coalesce. Reconnect fetches current state. At higher fanout use a shared event stream and reconnect cursors.
- ETA uses 20 km/h with a two-minute pickup buffer while READY, then direct distance to destination. No assigned online rider means no estimate. Delivery returns zero. Traffic, road geometry and multi-stop detours remain unknown.
- The intent classifier scores token counts against labeled examples using cosine similarity. get_order_status checks ownership. classify_delay categorizes the observed stage. A stage alone cannot establish actual lateness, so the answer acknowledges uncertainty. No prompt can alter the lookup ID or authorize a different user.
- Input assumptions include integer amounts, customer-supplied mock totals, and restaurant confirmation after successful payment. A production service needs trusted menu pricing, identity provisioning, refund processing, shared rate limits and retention policies.
