from prometheus_client import Counter, Histogram

SAGAS_STARTED = Counter("sagas_started_total", "Order sagas started.")
SAGAS_FINISHED = Counter("sagas_finished_total", "Order sagas finished, by outcome.", ["outcome"])
SAGA_DURATION = Histogram(
    "saga_duration_seconds",
    "Time from order creation to a terminal saga state.",
    ["outcome"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120),
)
SAGA_TIMEOUTS = Counter("saga_timeouts_total", "Steps that hit their deadline.", ["state"])
IDEMPOTENT_REPLAYS = Counter(
    "idempotent_replays_total", "POST /orders answered from an existing Idempotency-Key."
)
