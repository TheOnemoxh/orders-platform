"""opkit: the reliability toolkit shared by every service in the platform.

It packages the patterns that make an event-driven system safe to run:

* ``envelope``   - the message contract every service speaks.
* ``outbox``     - transactional outbox + relay (no lost events, no dual writes).
* ``inbox``      - idempotent consumption (at-least-once delivery, exactly-once effect).
* ``messaging``  - RabbitMQ topology: topic exchange, per-attempt retry queues, DLQs.
* ``migrate``    - tiny SQL migration runner guarded by a Postgres advisory lock.
* ``service``    - FastAPI runtime that wires all of the above together.
"""

__version__ = "0.1.0"
