#!/bin/sh
# Reset fault injection and restock the catalogue so the public demo always works.
# Runs inside the compose network, so it talks to the services directly (restocking is an
# admin route: ADMIN_API_KEY comes from the VM's .env).
call() {  # method url [json]
  code=$(curl -sS -o /tmp/body -w '%{http_code}' -X "$1" "$2" \
    -H 'Content-Type: application/json' -H "X-Admin-Key: $ADMIN_API_KEY" ${3:+-d "$3"}) || code=000
  case "$code" in 2*) return 0 ;; esac
  echo "reset failed: $1 $2 -> HTTP $code $(head -c 200 /tmp/body 2>/dev/null)"
  return 1
}

while true; do
  sleep 900
  failed=0
  call PUT http://payment:8000/admin/chaos '{}' || failed=1
  call PUT http://shipping:8000/admin/chaos '{}' || failed=1
  for sku in KB-MECH-01 MS-ERGO-02 MN-27-4K HD-NC-700 CAM-HD-01 DSK-STAND CHR-ERGO-01; do
    call PUT "http://inventory:8000/products/$sku/stock" '{"stock_on_hand": 500}' || failed=1
  done
  # The limited GPU has 3 units so visitors can watch buyers compete for the last one:
  # put 3 back on the shelf on top of whatever is reserved right now.
  if call GET http://inventory:8000/products/GPU-RTX-LTD; then
    reserved=$(sed -n 's/.*"reserved":\([0-9]*\).*/\1/p' /tmp/body)
    call PUT http://inventory:8000/products/GPU-RTX-LTD/stock \
      "{\"stock_on_hand\": $((${reserved:-0} + 3))}" || failed=1
  else
    failed=1
  fi
  if [ "$failed" = 0 ]; then echo "demo reset at $(date -u +%FT%TZ)"; fi
done
