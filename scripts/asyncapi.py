"""Write docs/asyncapi.json from the message contracts in opkit.contracts.

uv run python scripts/asyncapi.py          # regenerate
uv run python scripts/asyncapi.py --check  # fail if the committed file is stale
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from opkit.contracts import COMMANDS, EVENTS

TARGET = Path(__file__).parents[1] / "docs" / "asyncapi.json"
CONSUMERS = {
    "inventory": "inventory-service",
    "payment": "payment-service",
    "shipping": "shipping-service",
}


def document() -> dict[str, Any]:
    channels: dict[str, Any] = {}
    operations: dict[str, Any] = {}
    messages: dict[str, Any] = {}
    shared: dict[str, Any] = {}
    for prefix, registry in (("cmd", COMMANDS), ("evt", EVENTS)):
        for type_, model in sorted(registry.items()):
            key = f"{prefix}.{type_}"
            name = key.replace(".", "_")
            service = type_.split(".")[0]
            if prefix == "cmd":
                summary = f"order-service asks {CONSUMERS[service]} to {type_.split('.')[1]}"
            elif service == "order":
                summary = f"order-service announces {type_}"
            else:
                summary = f"{CONSUMERS[service]} answers the orchestrator: {type_}"
            payload = model.model_json_schema(ref_template="#/components/schemas/{model}")
            shared.update(payload.pop("$defs", {}))  # nested models live in components
            messages[name] = {
                "name": key,
                "summary": summary,
                "contentType": "application/json",
                "payload": payload,
            }
            channels[name] = {
                "address": key,
                "description": "Routing key on the 'platform' topic exchange.",
                "messages": {name: {"$ref": f"#/components/messages/{name}"}},
            }
            operations[f"publish_{name}"] = {
                "action": "send",
                "channel": {"$ref": f"#/channels/{name}"},
                "summary": summary,
            }
    return {
        "asyncapi": "3.0.0",
        "info": {
            "title": "Orders Platform messages",
            "version": "1.0.0",
            "description": (
                "Every command and event on the bus. Generated from libs/opkit/opkit/contracts.py "
                "by scripts/asyncapi.py; do not edit by hand. Each message is wrapped in the "
                "Envelope (message_id, correlation_id = order id, causation_id, trace context)."
            ),
        },
        "defaultContentType": "application/json",
        "channels": channels,
        "operations": operations,
        "components": {
            "messages": messages,
            "schemas": {
                **shared,
                "Envelope": {
                    "type": "object",
                    "required": ["message_id", "kind", "type", "correlation_id", "source"],
                    "properties": {
                        "message_id": {"type": "string", "format": "uuid"},
                        "schema_version": {"type": "integer", "default": 1},
                        "kind": {"enum": ["cmd", "evt"]},
                        "type": {"type": "string"},
                        "correlation_id": {"type": "string", "format": "uuid"},
                        "causation_id": {"type": ["string", "null"], "format": "uuid"},
                        "source": {"type": "string"},
                        "occurred_at": {"type": "string", "format": "date-time"},
                        "trace": {"type": "object"},
                    },
                },
            },
        },
    }


def render() -> str:
    return json.dumps(document(), indent=2, sort_keys=True) + "\n"


if __name__ == "__main__":
    if "--check" in sys.argv:
        if not TARGET.exists() or TARGET.read_text() != render():
            sys.exit("docs/asyncapi.json is out of date: run python scripts/asyncapi.py")
    else:
        TARGET.write_text(render())
