# Changelog

Notable changes, newest first. The format follows [Keep a Changelog](https://keepachangelog.com/).

## Unreleased

Changes from the December 2026 technical review.

### Added
- Recovery for sagas in `REQUIRES_ATTENTION`: the stuck step is stored (`stuck_in`), a late
  reply resumes the compensation, and operators can `POST /admin/orders/{id}/resume` and
  list stuck sagas with `GET /admin/sagas`.
- Order cancellation, `POST /orders/{id}/cancel`, during the saga or after confirmation
  (cancel shipment, refund, restock), with a button in the dashboard.
- Typed message contracts (`opkit.contracts`), validated before every handler, generated
  `docs/asyncapi.json`, and contract tests.
- `ADMIN_API_KEY` for admin routes and restocking.
- Prometheus alert rules, a runbook, a configuration reference and `.env.example`.
- Order retention (`ORDER_RETENTION_DAYS`) and inbox retention.
- Dashboard: "How it works" panel, timing text read from `GET /config`, component tests.
- CI: dependency audit (pip-audit, npm audit), Dependabot, `pull_request` trigger,
  read-only token.

### Changed
- Compensation re-sends back off exponentially (30 s, 2 min, 10 min, 1 h).
- Retry delays are configurable (`RETRY_DELAYS`, default 0.5, 1, 2, 4 s) and the step timeout
  must be longer than their sum. Retry queues are named by delay (`<queue>.retry.<ms>ms`).
- Live dashboard events come from one database poll per process instead of one per browser,
  and carry the order's state, so the dashboard no longer refetches on every event.
- Idempotency keys are scoped per customer.
- Simulated latency runs before the handler's transaction and is capped at 15 s.
- The public demo publishes only the routes the dashboard uses, with rate limits, security
  headers, memory limits and log rotation; Grafana's admin password is random; Jaeger keeps
  at most 20,000 traces; the deploy refuses commits without green CI and pins the host key.
- Container health checks use `/readyz` (database, broker and consumer).

### Fixed
- A saga could stay in `REQUIRES_ATTENTION` forever with stock reserved or a charge not
  refunded, even after the participant came back.
- An invalid outbox row blocked every row behind it; unroutable messages were dropped.
- Saga metrics counted transactions that later rolled back.
- The fault panel wrote the current settings back on load, overwriting other visitors'.
- `GET /payments?limit=-1` returned 500.
- The demo's janitor never restocked the limited GPU and hid failures.

## 0.1.0 - 2026-12-18

First version: five services, orchestrated saga, outbox and inbox, retry and dead-letter
queues, dashboard, Kubernetes manifests, Oracle Cloud demo.
