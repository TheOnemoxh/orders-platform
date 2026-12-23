# Orders Platform

[![CI](https://github.com/TheOnemoxh/orders-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/TheOnemoxh/orders-platform/actions/workflows/ci.yml)
![Coverage 90%+ enforced](https://img.shields.io/badge/coverage-%E2%89%A590%25%20enforced-2ea44f)
![Python 3.13](https://img.shields.io/badge/python-3.13-3776AB)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**Live demo: [157-137-213-33.sslip.io](https://157-137-213-33.sslip.io)** (place orders,
break services, watch the saga undo its work; data and fault switches reset regularly).

An event-driven order processing backend built as five Python microservices that agree on
every order through a **saga** over RabbitMQ. When a step fails halfway, the platform undoes
the work already done, without losing or duplicating messages, money or stock.

![Placing an order, then one that cannot be shipped: the saga refunds the card and puts the stock back](docs/img/demo.gif)

*The dashboard draws each order as a route map. Blue is work done; amber is the saga running
back through its compensations. Here the second order cannot be shipped to Antarctica, so the
card is refunded and the stock released, then the same request is sent again and returns the
same order instead of charging twice.*

## What this project demonstrates

| Problem in distributed systems | How it is solved here |
|---|---|
| A database commit and a message publish cannot be atomic (the *dual write*) | **Transactional outbox** with a relay that uses `FOR UPDATE SKIP LOCKED` |
| Brokers deliver *at least once*, so messages arrive twice | **Inbox table** claimed in the same transaction as the effect: exactly-once *effect* |
| Clients retry `POST` requests on timeouts | **`Idempotency-Key`** header, safe even for concurrent retries |
| A multi-service transaction fails in the middle | **Orchestrated saga** with compensations, written as a pure state machine |
| A participant never answers | **Per-step deadlines**; a sweeper compensates, and re-sends compensations with exponential back-off |
| A compensation still cannot finish | The saga parks in `REQUIRES_ATTENTION`, remembers the step, **resumes by itself** when the late reply comes, and has an admin `resume` route |
| A late reply arrives after the saga gave up | **Tombstones**: refunding a never-charged payment voids it, so the late charge is declined |
| Transient failures vs poison messages | **Retry queues per delay** (0.5, 1, 2, 4 s), then a **dead-letter queue** with a replay CLI; messages that break their **typed contract** skip the retries |
| A customer changes their mind | `POST /orders/{id}/cancel`, even after confirmation: the same compensations run (cancel shipment, refund, restock) |
| Two customers buy the last unit | **Optimistic locking** on stock, plus a `CHECK` constraint so the database itself refuses to oversell |
| "Where did this order get stuck?" | **OpenTelemetry** traces that follow one order across all five services, Prometheus metrics, Grafana |

## Architecture

```mermaid
flowchart LR
    client([Client / dashboard]) -->|"POST /orders<br/>Idempotency-Key"| order

    subgraph platform [Orders Platform]
        order[order-service<br/><i>API + saga orchestrator</i>]
        inventory[inventory-service]
        payment[payment-service<br/><i>simulated card processor</i>]
        shipping[shipping-service<br/><i>simulated carriers</i>]
        notification[notification-service]
        mq{{RabbitMQ<br/>topic exchange<br/>retry + dead-letter queues}}
    end

    order <-->|"cmd.* / evt.*"| mq
    inventory <--> mq
    payment <--> mq
    shipping <--> mq
    mq -->|"evt.order.*"| notification

    order --- odb[(orders)]
    inventory --- idb[(inventory)]
    payment --- pdb[(payments)]
    shipping --- sdb[(shipping)]
    notification --- ndb[(notifications)]
```

Each service owns its database (one Postgres instance with five databases locally; nothing
in the code assumes they share a server) and talks to the others only through messages.
Commands are routed as `cmd.<service>.<action>`, events as `evt.<service>.<fact>`. Every
payload has a Pydantic contract in [`opkit/contracts.py`](libs/opkit/opkit/contracts.py),
checked before any handler runs and published as [AsyncAPI](docs/asyncapi.json).

How a message moves through RabbitMQ, including its retries:

```mermaid
flowchart LR
    pub[publisher<br/>outbox relay] -->|"cmd.payment.charge"| ex{{platform<br/>topic exchange}}
    ex --> q[payment-service<br/>quorum queue]
    q --> h[handler]
    h -->|"transient error"| rx{{platform.retry}}
    rx --> r1["payment-service.retry.500ms"] & r2["...retry.1000ms"] & r3["...retry.4000ms"]
    r1 & r2 & r3 -->|"TTL expires"| q
    h -->|"retries exhausted,<br/>or contract broken"| dlx{{platform.dlx}} --> dlq[payment-service.dlq]
    dlq -.->|"make replay-dlq"| q
```

### The saga

`order-service` orchestrates. Its logic lives in [`saga.py`](services/order/order_service/saga.py),
a pure function from *(state, reply)* to *(next state, commands, events)* with no I/O, so every
path is unit-tested in milliseconds.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> RESERVING_INVENTORY
    RESERVING_INVENTORY --> CHARGING_PAYMENT: reserved
    RESERVING_INVENTORY --> CANCELLED: out of stock
    CHARGING_PAYMENT --> SCHEDULING_SHIPMENT: charged
    SCHEDULING_SHIPMENT --> CONFIRMED: carrier booked

    CHARGING_PAYMENT --> RELEASING_INVENTORY: declined
    SCHEDULING_SHIPMENT --> REFUNDING_PAYMENT: no carrier
    SCHEDULING_SHIPMENT --> CANCELLING_SHIPMENT: timeout
    CHARGING_PAYMENT --> REFUNDING_PAYMENT: timeout
    RESERVING_INVENTORY --> RELEASING_INVENTORY: timeout

    CANCELLING_SHIPMENT --> REFUNDING_PAYMENT: cancelled
    REFUNDING_PAYMENT --> RELEASING_INVENTORY: refunded
    RELEASING_INVENTORY --> CANCELLED: released
    REFUNDING_PAYMENT --> REQUIRES_ATTENTION: retries exhausted
    REQUIRES_ATTENTION --> REFUNDING_PAYMENT: late reply or operator resume
    CONFIRMED --> CANCELLING_SHIPMENT: customer cancels
    CONFIRMED --> [*]
    CANCELLED --> [*]
```

A happy order, message by message:

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant O as order-service
    participant I as inventory
    participant P as payment
    participant S as shipping
    C->>O: POST /orders (Idempotency-Key)
    Note over O: one transaction: order + saga + outbox row
    O-->>C: 202 Accepted (PENDING)
    O->>I: cmd.inventory.reserve
    I->>O: evt.inventory.reserved (priced items, total)
    O->>P: cmd.payment.charge
    P->>O: evt.payment.charged
    O->>S: cmd.shipping.schedule
    S->>O: evt.shipping.scheduled (tracking number)
    O-)I: evt.order.confirmed (stock leaves the warehouse)
    O-)C: evt.order.confirmed (email via notification-service)
```

### One transaction per step

Every handler follows the same shape, provided by the shared [`opkit`](libs/opkit/opkit)
library:

```text
BEGIN
  INSERT INTO inbox (message_id, consumer) ON CONFLICT DO NOTHING   -- duplicate? stop here
  ...business change (lock saga row, reserve stock, charge, ...)...
  INSERT INTO outbox (next command or event)                        -- published after commit
COMMIT
```

If the process dies anywhere in there, nothing happened and the broker redelivers. If it
dies after `COMMIT` but before the relay publishes, the relay publishes on restart. If it
dies after publishing but before marking the row as sent, the message goes out twice and
the receiver's inbox absorbs it. The chaos tests kill containers to prove exactly this.

## Run it

Requirements: Docker with Compose v2, plus [uv](https://docs.astral.sh/uv/) and Node 22 if
you want to run the tests.

```bash
make up            # builds and starts everything, waits until healthy
```

| What | URL |
|---|---|
| Dashboard (place orders, inject faults) | http://localhost:8080 |
| Order API docs (OpenAPI) | http://localhost:8001/docs |
| Message contracts (AsyncAPI) | [docs/asyncapi.json](docs/asyncapi.json) |
| Jaeger (traces) | http://localhost:16686 |
| Grafana (metrics, no login) | http://localhost:3000 |
| RabbitMQ management (`orders` / `orders`) | http://localhost:15672 |

Or drive it with `curl`:

```bash
# A normal order
curl -s localhost:8001/orders -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{"customer_id":"ana","items":[{"sku":"KB-MECH-01","quantity":2}],
       "shipping_address":{"line1":"Cra 7 # 72-41","city":"Bogota","country":"CO"}}'

# Then follow it
curl -s localhost:8001/orders/<id> | jq '.status, .timeline[].name'
```

The simulated processor and carriers make every path reproducible: a `customer_id`
containing `+decline` gets the card declined, the country `AQ` has no carrier, and the
`GPU-RTX-LTD` has only three units. Latency and failures can be injected at runtime through
`PUT /admin/chaos` on the payment and shipping services, or the dashboard's
*Break something* panel.

## Tests

```bash
make lint   # ruff + strict mypy
make test   # 127 unit, contract and integration tests (Testcontainers starts Postgres and RabbitMQ)
make e2e    # 5 end-to-end and chaos tests against the running compose stack
```

| Layer | What it covers |
|---|---|
| Unit | Every saga transition, stale replies, timeouts, back-off, escalation, resume and cancel; decline rules |
| Contract | Every message the orchestrator can send, and golden replies from each participant, against the shared contracts; the AsyncAPI file must match them |
| Integration (real Postgres) | Outbox atomicity, two relays never publishing the same row, inbox dedupe, concurrent migrations, idempotent API under 8 concurrent retries, 20 buyers racing for 3 GPUs |
| Integration (real RabbitMQ) | Routing, retry with backoff, dead-lettering, DLQ replay, poison messages |
| In-process platform | All five services running against a real broker: every saga path, a payment timeout whose late charge must be declined, and a payment service that stays down past every retry and whose late answer resumes the stuck saga |
| End-to-end + chaos | Random processor failures, payment service stopped mid-saga, orchestrator `SIGKILL`ed mid-saga. Each test checks **invariants across services**: a confirmed order has exactly one charge, a booked shipment and committed stock; a cancelled one has no charge left and no reserved stock |
| Kubernetes | Manifests validated with kubeconform; CI deploys them to a kind cluster and pushes an order through |

Coverage is enforced at 90% in CI. The dashboard has its own type check, unit and component
tests (Vitest + Testing Library) and build. CI also audits the locked Python and npm
dependencies for known vulnerabilities, and Dependabot proposes updates weekly.

## Observability

Every message carries the W3C `traceparent` of the request that caused it, so one trace
shows the whole saga: the HTTP request, every SQL statement, every hop through RabbitMQ.

![One order traced across all five services in Jaeger](docs/img/jaeger.png)

Grafana is provisioned with a dashboard for saga outcomes and duration, message outcomes
(ok, retry, duplicate, dead-lettered), step timeouts, outbox lag and queue depth. Prometheus
has [alert rules](docker/prometheus/alerts.yml) for sagas waiting on a person, dead letters,
outbox backlog, timeouts and services down, each linked to the [runbook](docs/runbook.md).
Logs are one JSON line per event (libraries included), carrying the order id and the
`trace_id`, so a log line leads straight to its trace.

![Grafana dashboard during a load test with 15% injected payment failures](docs/img/grafana.png)

## Performance

A [Locust](loadtest/locustfile.py) load test showed that one orchestrator replica handles
about 22 orders/s on a 4-vCPU VM that also runs everything else, and that the platform scales
horizontally with no code change: three replicas reached 39 orders/s with zero errors. The
first scaled run hit Postgres' connection limit, which became a connection budget. Full
results and analysis: [docs/load-test.md](docs/load-test.md).

## Kubernetes

[`deploy/k8s`](deploy/k8s) holds Kustomize manifests: a `base` with probes (startup,
liveness, readiness that checks the database and broker), resource requests, non-root
read-only containers, a HorizontalPodAutoscaler for the orchestrator, a PodDisruptionBudget
and NetworkPolicies that keep Postgres and RabbitMQ reachable only from the services; a
`dev` overlay for kind with Jaeger; and a `prod` overlay shaped for GHCR images (not published yet), more replicas and a
TLS ingress.

```bash
kind create cluster --name orders
deploy/k8s/smoke-test.sh      # builds, loads, deploys, and confirms one order
```

## Design decisions

- **RabbitMQ over Kafka.** The saga is request/response-shaped (command, reply) with
  per-message retries and dead letters, which RabbitMQ models natively. Kafka would shine
  for replaying the full event history or for very high throughput, and would need retry
  topics built by hand. The `opkit.messaging` module is the only place that would change.
- **Orchestration over choreography.** The whole flow lives in one readable state machine
  instead of being implied by who listens to what. The price is a central service, which
  is why it is stateless apart from Postgres and scales horizontally.
- **Polling outbox over CDC.** Debezium reading the Postgres WAL would cut latency and
  load, but needs Kafka Connect. A relay with `SKIP LOCKED`, woken right after each commit,
  delivers in milliseconds with no extra infrastructure.
- **Compensations must not fail.** They are idempotent per order and re-sent on timeout
  with back-off (30 s, 2 min, 10 min, 1 h). After five attempts the order moves to
  `REQUIRES_ATTENTION` and alerts an operator instead of retrying forever, but it is not a
  dead end: the late reply resumes it, or an operator does (see the [runbook](docs/runbook.md)).
- **Optimistic locking on stock** (a version compare-and-swap with retries) rather than a
  single conditional `UPDATE`: deliberately, to show the pattern; the `CHECK` constraint is
  the real guarantee.
- **Plain SQL migrations** with an advisory lock, so replicas can start at the same time.

## Repository layout

```text
libs/opkit/            shared toolkit: envelope, outbox, inbox, messaging, migrations, runtime
services/order/        API + saga orchestrator (saga.py is the state machine)
services/inventory/    stock with optimistic locking
services/payment/      simulated card processor with fault injection
services/shipping/     simulated carriers with fault injection
services/notification/ customer emails and ops alerts (stored, not sent)
dashboard/             React + TypeScript live view, served by nginx
deploy/k8s/            Kustomize base and overlays, kind smoke test
tests/                 in-process integration and end-to-end chaos tests
loadtest/              Locust scenario
docs/                  configuration, runbook, AsyncAPI, load test results, images
```

## What I would add next

- Customer authentication (OIDC/JWT) so customers only see and cancel their own orders;
  today only operator routes are protected (`X-Admin-Key`).
- PgBouncer in front of Postgres, as the load test suggests.
- An outbox based on logical replication to drop the polling.
- Signed multi-arch images published to GHCR, so the `prod` overlay and the demo pull
  instead of building.

See also [CHANGELOG.md](CHANGELOG.md), [CONTRIBUTING.md](CONTRIBUTING.md) and
[docs/configuration.md](docs/configuration.md).

## License

[MIT](LICENSE) © Molina Romero Samuel David
