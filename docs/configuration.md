# Configuration

Every setting is an environment variable (the field name in upper case), read by
[pydantic-settings](https://docs.pydantic.dev/latest/concepts/pydantic_settings/) at start-up.
Lists and tuples take JSON: `RETRY_DELAYS='[0.5, 1, 2, 4]'`. A `.env` file in the working
directory is read too. The models are the source of truth:
[`opkit/settings.py`](../libs/opkit/opkit/settings.py) and each service's `settings.py`.

## Every service

| Variable | Default | What it does |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://postgres:postgres@localhost:5432/<db>` | The service's own database. The default only suits a laptop. |
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` | Broker connection. |
| `OTLP_ENDPOINT` | unset | OTLP/HTTP collector, e.g. `http://jaeger:4318`. Unset: no traces exported. |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | always on | Standard OpenTelemetry sampling, e.g. `parentbased_traceidratio` and `0.1` to keep 10% of traces. |
| `LOG_LEVEL` | `INFO` | Applies to the service and to its libraries (uvicorn, aio-pika, SQLAlchemy). |
| `LOG_JSON` | `true` | One JSON object per line; `false` prints readable console logs. |
| `ACCESS_LOG` | `true` | One log line per HTTP request (method, route, status, duration); probes excluded. |
| `RETRY_DELAYS` | `[0.5, 1, 2, 4]` | Seconds a failing message waits before each retry; after the last one it goes to `<queue>.dlq`. Each delay gets its own queue, `<queue>.retry.<ms>ms`. |
| `PREFETCH` | `16` | Messages handled concurrently per consumer. |
| `DB_POOL_SIZE` | `10` | SQLAlchemy pool size (overflow is the same again). Mind Postgres' `max_connections` when scaling; see [load-test.md](load-test.md). |
| `OUTBOX_POLL_INTERVAL` | `0.5` | Seconds between outbox polls. A commit that stages messages also wakes the relay at once, so this is only the safety net. |
| `OUTBOX_BATCH_SIZE` | `100` | Rows published per batch. |
| `OUTBOX_RETENTION_HOURS` | `72` | Published outbox rows are deleted after this. |
| `INBOX_RETENTION_DAYS` | `7` | Processed-message ids are kept this long. Must outlast any possible redelivery, or a very late duplicate would run again. |
| `ADMIN_API_KEY` | unset | When set, admin routes (`/admin/*` on order-service, `PUT /products/{sku}/stock`) need it in the `X-Admin-Key` header. Unset: open, for local use only. |
| `CORS_ORIGINS` | `[]` | Origins allowed to call the APIs from a browser. Empty: same-origin only (the dashboard goes through its nginx). |

## order-service

| Variable | Default | What it does |
|---|---|---|
| `STEP_TIMEOUT_SECONDS` | `10` | How long the orchestrator waits for a participant before it compensates. Must be longer than `sum(RETRY_DELAYS)` (checked at start-up), or it gives up on work that is about to succeed. |
| `MAX_COMPENSATION_ATTEMPTS` | `5` | Times a compensation is sent before the saga asks for a person (`REQUIRES_ATTENTION`). |
| `COMPENSATION_RETRY_SECONDS` | `[30, 120, 600, 3600]` | Wait after each re-send of a compensation; the last value repeats. |
| `SWEEPER_INTERVAL_SECONDS` | `1` | How often expired step deadlines are looked for. |
| `ORDER_RETENTION_DAYS` | unset | Delete finished orders (and their saga log) older than this. Unset: keep everything. The public demo uses 3. |
| `MAX_SSE_CLIENTS` | `200` | Live dashboard connections per process; more get HTTP 503. |

## inventory-service

| Variable | Default | What it does |
|---|---|---|
| `OCC_MAX_RETRIES` | `10` | Optimistic-locking attempts per item before the whole message is retried later. |

## payment-service

| Variable | Default | What it does |
|---|---|---|
| `MAX_CHARGE_CENTS` | `500000` | The simulated card limit: larger charges are declined. |

## shipping-service

| Variable | Default | What it does |
|---|---|---|
| `UNSUPPORTED_COUNTRIES` | `AQ,KP,IR` | Countries no simulated carrier delivers to. |

## Docker Compose

`docker compose` reads `.env` next to `docker-compose.yml` for these (see
[`.env.example`](../.env.example)):

| Variable | Default | Used for |
|---|---|---|
| `POSTGRES_PASSWORD` | `orders` | The `orders` database user, and every service's `DATABASE_URL`. |
| `RABBITMQ_PASSWORD` | `orders` | The `orders` broker user, and every service's `RABBITMQ_URL`. |
| `GRAFANA_ADMIN_PASSWORD` | `admin` | Grafana's admin account (the public demo disables the login form entirely). |
| `ADMIN_API_KEY` | empty | Passed to every service (above) and to the demo's janitor. |

The public demo's deploy workflow creates `GRAFANA_ADMIN_PASSWORD` and `ADMIN_API_KEY`
with random values on the VM the first time and never overwrites them.
