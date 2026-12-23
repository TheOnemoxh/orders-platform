# Runbook

What to look at and what to do for the incidents the platform is designed around. Each
section matches an alert in [`docker/prometheus/alerts.yml`](../docker/prometheus/alerts.yml).
Commands assume the compose stack; on Kubernetes use `kubectl -n orders-platform exec`.

Admin routes need `-H "X-Admin-Key: $ADMIN_API_KEY"` wherever `ADMIN_API_KEY` is set.

## A saga is in REQUIRES_ATTENTION

**Symptom.** Alert `SagaNeedsAPerson`; an `[ops]` row in `notifications`; the dashboard shows
"Waiting for a person".

**What happened.** A compensation (cancel shipment, refund, release stock) was sent
`MAX_COMPENSATION_ATTEMPTS` times with back-off and never answered. The order is not
finished: money or stock may still be held. The saga remembers the step in `stuck_in`.

**What to do.**

1. List them: `curl localhost:8001/admin/sagas` (state `REQUIRES_ATTENTION` by default).
2. Find out why the participant in `stuck_in` is not answering (`docker compose ps`, its
   logs, its queue in RabbitMQ, its DLQ). Bring it back.
3. Often nothing else is needed: the compensation commands are still in its queue, and the
   late reply resumes the saga by itself.
4. If the commands were lost or dead-lettered, either replay the DLQ (below) or resend the
   compensation: `curl -X POST localhost:8001/admin/orders/<order_id>/resume`. This starts
   a fresh retry budget and is logged in the order's timeline as a manual step.
5. Check the order ends `CANCELLED` and that `/products` shows nothing reserved for it.

Compensations are idempotent per order, so resuming twice, or resuming while a late reply
is on its way, is safe.

## Messages in a dead-letter queue

**Symptom.** Alert `DeadLetters`; the DLQ panel in Grafana is above zero.

**What happened.** A message failed every retry (`RETRY_DELAYS`), or broke its contract
(`NonRetryableError`: those skip the retries). The reason is in the service log line
`message_dead_lettered` (with `retryable` and the traceback) and in the message's
`x-last-error` header (RabbitMQ management, "Get messages").

**What to do.** Fix the cause first. A contract violation means a producer and a consumer
disagree: compare with [`asyncapi.json`](asyncapi.json); replaying will fail again until
the code is fixed. Then re-drive: `make replay-dlq QUEUE=payment-service`. Replays are
safe because consumers are idempotent (inbox).

## The outbox is growing

**Symptom.** Alert `OutboxBacklog` (`outbox_pending` > 100 for 2 minutes).

**What happened.** The relay cannot publish: RabbitMQ is down or blocked (memory or disk
alarm), or messages are unroutable (no queue bound for the routing key, e.g. a consumer
that never started). Failing rows back off up to 5 minutes each, so they do not block the
others.

**What to do.** Look for `outbox_publish_failed` in the service log: `last_error` says
which case it is (also in the `outbox` table). Fix the broker or start the missing
consumer; the backlog drains by itself.

## Steps keep timing out

**Symptom.** Alert `StepTimeouts`; many orders cancelled with "did not answer in time".

**What happened.** A participant is slow or down, or `STEP_TIMEOUT_SECONDS` is too short for
the current latency (check `message_handle_seconds` in Grafana). On the public demo this
is often a visitor's latency slider; the janitor resets it every 15 minutes.

**What to do.** Check the participant's health and latency. Raising the timeout is fine,
but keep it above `sum(RETRY_DELAYS)`.

## A service is down

**Symptom.** Alert `ServiceDown`, or `/readyz` returns 503 with `database`, `broker` or
`consumer` not `ok`.

**What to do.** `docker compose ps` and the service logs. Nothing is lost while it is down:
its messages wait in its queue, its outbox keeps what it had not published, and the
orchestrator compensates the orders that time out meanwhile.
