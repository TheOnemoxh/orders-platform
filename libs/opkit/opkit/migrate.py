"""A deliberately small migration runner.

Each service ships plain ``.sql`` files. On start-up every replica calls
:func:`apply_migrations`; a Postgres advisory lock makes sure only one of them applies
pending files while the others wait, so rolling out three replicas at once is safe.

The SHA-256 of every applied file is stored too: editing a migration that already ran
somewhere fails loudly at start-up instead of leaving databases silently different.
"""

import asyncio
import hashlib
from pathlib import Path

import asyncpg

from opkit.logging import get_logger

OPKIT_MIGRATIONS = Path(__file__).parent / "migrations"
_ADVISORY_LOCK_ID = 0x0D3A_5A6A  # any constant shared by every replica of every service

log = get_logger(__name__)


def to_asyncpg_dsn(sqlalchemy_url: str) -> str:
    return sqlalchemy_url.replace("postgresql+asyncpg://", "postgresql://", 1)


async def connect(database_url: str, attempts: int = 30, delay: float = 1.0) -> asyncpg.Connection:
    """Connect, waiting for the database to come up (containers start in any order)."""
    for attempt in range(1, attempts + 1):
        try:
            return await asyncpg.connect(to_asyncpg_dsn(database_url))
        except (OSError, asyncpg.CannotConnectNowError) as exc:
            if attempt == attempts:
                raise
            log.info("database_not_ready", attempt=attempt, error=repr(exc))
            await asyncio.sleep(delay)
    raise AssertionError("unreachable")  # pragma: no cover


class MigrationChangedError(RuntimeError):
    """An already-applied migration file was edited afterwards."""


async def apply_migrations(database_url: str, sources: list[tuple[str, Path]]) -> list[str]:
    """Apply every pending ``*.sql`` file, in order. Returns the versions applied."""
    conn = await connect(database_url)
    applied_now: list[str] = []
    locked = False
    try:
        await conn.execute("SELECT pg_advisory_lock($1)", _ADVISORY_LOCK_ID)
        locked = True
        await conn.execute(
            """CREATE TABLE IF NOT EXISTS schema_migrations (
                   version    text PRIMARY KEY,
                   applied_at timestamptz NOT NULL DEFAULT now())"""
        )
        await conn.execute("ALTER TABLE schema_migrations ADD COLUMN IF NOT EXISTS checksum text")
        done = {
            r["version"]: r["checksum"]
            for r in await conn.fetch("SELECT version, checksum FROM schema_migrations")
        }
        for prefix, directory in sources:
            for path in sorted(directory.glob("*.sql")):
                version = f"{prefix}/{path.name}"
                sql = path.read_text()
                checksum = hashlib.sha256(sql.encode()).hexdigest()
                if version in done:
                    if done[version] is None:  # applied before checksums were recorded
                        await conn.execute(
                            "UPDATE schema_migrations SET checksum = $2 WHERE version = $1",
                            version,
                            checksum,
                        )
                    elif done[version] != checksum:
                        raise MigrationChangedError(
                            f"{version} changed after it was applied; add a new migration"
                        )
                    continue
                async with conn.transaction():
                    await conn.execute(sql)
                    await conn.execute(
                        "INSERT INTO schema_migrations (version, checksum) VALUES ($1, $2)",
                        version,
                        checksum,
                    )
                applied_now.append(version)
                log.info("migration_applied", version=version)
    finally:
        if locked:
            try:
                await conn.execute("SELECT pg_advisory_unlock($1)", _ADVISORY_LOCK_ID)
            except Exception:  # never hide the error that got us here
                log.exception("migration_unlock_failed")
        await conn.close()
    return applied_now
