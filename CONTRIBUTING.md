# Contributing

## Set up

```bash
make install   # uv workspace + dashboard
make up        # the whole platform in Docker
```

## Before you push

```bash
make lint                               # ruff (lint + format) and strict mypy
make test                               # needs Docker for Testcontainers
cd dashboard && npm run typecheck && npm test
```

To reuse running servers instead of Testcontainers:
`TEST_DATABASE_URL=postgresql+asyncpg://orders:orders@localhost:5432/postgres
TEST_RABBITMQ_URL=amqp://orders:orders@localhost:5672/ make test`.

## Conventions

- **Changing a message?** Edit its model in `libs/opkit/opkit/contracts.py`, run
  `uv run python scripts/asyncapi.py`, and keep it backward compatible (add optional fields).
  A breaking change needs a new `schema_version`.
- **Changing the schema?** Add a new numbered `.sql` file. Never edit one that has been
  applied: start-up refuses migrations whose checksum changed.
- **New saga transition?** It goes in `saga.py` (pure, no I/O) with a unit test, and the
  orchestrator applies it.
- Commits: one logical change each, imperative subject line ("Add order cancellation").
- Note user-visible changes in `CHANGELOG.md`.
