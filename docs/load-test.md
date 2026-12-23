# Load test results

Measured with [`loadtest/locustfile.py`](../loadtest/locustfile.py). Of the orders, 80% are
normal, 10% have declined cards and 10% undeliverable addresses, and 10% of clients retry
with the same `Idempotency-Key`; order-list reads come on top (3 reads for every 10 orders).
Every run lasted 45 s on a fresh stack.

> These runs started with the seeded stock, which ran out after about 20 s, so later orders
> were cancelled for lack of stock (cheap, early exits). The locustfile now restocks before
> each run; the numbers below are worth re-measuring with it.

**Hardware:** one 4-vCPU / 16 GB Linux VM running *everything*: the five services,
Postgres, RabbitMQ, Jaeger, Prometheus, Grafana and Locust itself. Absolute numbers are
therefore modest; the shape of the curve is the interesting part.

"Saga" is the time from `POST /orders` to the order's final state (confirmed or fully
compensated), measured from the database, not from the HTTP response.

| order-service replicas | Locust users | orders created / s | HTTP errors | saga avg | saga p95 |
|---:|---:|---:|---:|---:|---:|
| 1 | 15 | 17.7 | 0 | 0.24 s | 0.47 s |
| 1 | 25 | 24.2 | 0 | 3.16 s | 4.51 s |
| 3 | 25 | 29.1 | 0 | 0.24 s | 0.50 s |
| 3 | 40 | 39.2 | 0 | 0.92 s | 1.48 s |

## What the numbers say

* **One orchestrator saturates around 22 orders/s.** `order-service` is the busiest
  process: per order it serves the HTTP request and then consumes three or four replies,
  each a transaction that locks the saga row, writes the saga log and stages the next
  command. At 25 users it hit ~90% of a core and replies queued up in RabbitMQ: no
  errors, but sagas took seconds instead of milliseconds.
* **It scales horizontally with no code change.** Three replicas are competing
  consumers on the same queue, the outbox relays and the timeout sweeper use
  `FOR UPDATE SKIP LOCKED`, and migrations take an advisory lock, so replicas never step on
  each other. With three replicas the same load settles in 0.5 s at p95 again. Past
  ~40 orders/s the VM itself runs out of CPU.
* **The first scaled run found a real bug in the setup:** `sorry, too many clients
  already`. Seven service processes with a pool of 10 + 10 overflow each need up to 140
  connections, above Postgres' default of 100. The failed messages went through the
  retry queues and still completed (resilience worked), and the fix was a connection
  budget: `max_connections=300` in compose, and the same budget written down for
  Kubernetes, where a pooler such as PgBouncer would be the next step.
* **Tracing has a cost.** With OpenTelemetry export disabled the single replica went
  from 60 to 69 requests/s at 50 users. In production you would sample
  (`OTEL_TRACES_SAMPLER=parentbased_traceidratio`, `OTEL_TRACES_SAMPLER_ARG=0.1`).

## Reproduce

```bash
make up
make load                                  # 20 users, 60 s, against one replica

# three replicas behind the dashboard's nginx
docker compose -f docker-compose.yml -f docker-compose.scale.yml up -d --scale order=3
uv run locust -f loadtest/locustfile.py --headless -u 40 -r 10 -t 45s \
  --host http://localhost:8080/api/orders
```
