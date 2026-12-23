"""Load test: customers placing orders, with a realistic share of unhappy paths.

    make up && make load            # 50 users for 60 s, headless
    uv run locust -f loadtest/locustfile.py --host http://localhost:8001   # web UI

``POST /orders`` returns as soon as the saga starts, so the interesting numbers are the
request latency here *and* the saga duration histogram in Grafana.

Before the run the catalogue is restocked (``INVENTORY_URL``, default
http://localhost:8002, with ``ADMIN_API_KEY`` if set), so the test measures the saga and
not a warehouse that ran empty after 20 seconds.
"""

import json
import os
import random
import urllib.request
import uuid
from typing import Any

from locust import FastHttpUser, between, events, task

PRODUCTS = ["KB-MECH-01", "MS-ERGO-02", "CAM-HD-01", "HD-NC-700", "MN-27-4K"]
HOME = {"line1": "Cra 7 # 72-41", "city": "Bogota", "country": "CO"}


@events.test_start.add_listener
def restock(**_: Any) -> None:
    base = os.environ.get("INVENTORY_URL", "http://localhost:8002")
    headers = {"Content-Type": "application/json"}
    if key := os.environ.get("ADMIN_API_KEY"):
        headers["X-Admin-Key"] = key
    for sku in PRODUCTS:
        request = urllib.request.Request(  # noqa: S310 - fixed http(s) URL from the operator
            f"{base}/products/{sku}/stock",
            data=json.dumps({"stock_on_hand": 1_000_000}).encode(),
            headers=headers,
            method="PUT",
        )
        urllib.request.urlopen(request, timeout=10).close()  # noqa: S310


class Customer(FastHttpUser):
    wait_time = between(0.2, 1.0)

    def order(self, **overrides: object) -> None:
        body = {
            "customer_id": f"load-{random.randint(1, 500)}",
            "items": [{"sku": random.choice(PRODUCTS), "quantity": random.randint(1, 2)}],
            "shipping_address": HOME,
        } | overrides
        key = str(uuid.uuid4())
        self.client.post(
            "/orders", json=body, headers={"Idempotency-Key": key}, name="POST /orders"
        )
        if random.random() < 0.1:  # a client that retries: must not create a second order
            self.client.post(
                "/orders", json=body, headers={"Idempotency-Key": key}, name="POST /orders (retry)"
            )

    @task(8)
    def happy(self) -> None:
        self.order()

    @task(1)
    def declined(self) -> None:
        self.order(customer_id="load+decline")

    @task(1)
    def no_carrier(self) -> None:
        self.order(shipping_address={**HOME, "country": "AQ"})

    @task(3)
    def browse(self) -> None:
        self.client.get("/orders?limit=20", name="GET /orders")
