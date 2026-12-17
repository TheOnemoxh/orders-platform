"""Operator CLI: ``python -m opkit.dlq replay <queue>`` re-drives dead-lettered messages."""

import argparse
import asyncio
import os

from opkit.messaging import Broker


async def _replay(url: str, queue: str, limit: int) -> None:
    broker = Broker(url, "dlq-replay")
    await broker.connect(attempts=3)
    try:
        moved = await broker.replay_dead_letters(queue, limit)
    finally:
        await broker.close()
    print(f"replayed {moved} message(s) from {queue}.dlq to {queue}")


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m opkit.dlq")
    sub = parser.add_subparsers(dest="command", required=True)
    replay = sub.add_parser("replay", help="move messages from <queue>.dlq back to <queue>")
    replay.add_argument("queue")
    replay.add_argument("--limit", type=int, default=1000)
    replay.add_argument(
        "--url", default=os.environ.get("RABBITMQ_URL", "amqp://guest:guest@localhost/")
    )
    args = parser.parse_args()
    asyncio.run(_replay(args.url, args.queue, args.limit))


if __name__ == "__main__":
    main()
