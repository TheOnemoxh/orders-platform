#!/bin/sh
# Reset fault injection and restock the catalogue so the public demo always works.
while true; do
  sleep 900
  curl -fsS -X PUT http://payment:8000/admin/chaos -H 'Content-Type: application/json' -d '{}' >/dev/null
  curl -fsS -X PUT http://shipping:8000/admin/chaos -H 'Content-Type: application/json' -d '{}' >/dev/null
  for sku in KB-MECH-01 MS-ERGO-02 MN-27-4K HD-NC-700 CAM-HD-01 DSK-STAND CHR-ERGO-01; do
    curl -fsS -X PUT "http://inventory:8000/products/$sku/stock" -H 'Content-Type: application/json' \
      -d '{"stock_on_hand": 500}' >/dev/null || true
  done
  echo "demo reset at $(date -u +%FT%TZ)"
done
