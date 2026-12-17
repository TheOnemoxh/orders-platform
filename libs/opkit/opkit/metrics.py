"""Prometheus metrics shared by every service (exposed on ``/metrics``)."""

from prometheus_client import Counter, Gauge, Histogram

MESSAGES_CONSUMED = Counter(
    "messages_consumed_total",
    "Messages handled by a consumer, by outcome (ok, duplicate, retry, dead_letter, invalid).",
    ["service", "type", "outcome"],
)
MESSAGE_HANDLE_SECONDS = Histogram(
    "message_handle_seconds", "Time spent handling one message.", ["service", "type"]
)
MESSAGES_PUBLISHED = Counter(
    "messages_published_total", "Messages relayed from the outbox to the broker.", ["service"]
)
OUTBOX_PENDING = Gauge("outbox_pending", "Outbox rows not yet published.", ["service"])
OUTBOX_PUBLISH_ERRORS = Counter(
    "outbox_publish_errors_total", "Failed attempts to publish an outbox row.", ["service"]
)
HTTP_REQUESTS = Counter(
    "http_requests_total", "HTTP requests.", ["service", "method", "route", "status"]
)
HTTP_LATENCY = Histogram(
    "http_request_seconds", "HTTP request latency.", ["service", "method", "route"]
)
