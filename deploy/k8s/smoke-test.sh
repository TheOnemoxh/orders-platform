#!/usr/bin/env bash
# Deploy the dev overlay to a kind cluster and push one order through the whole saga.
#   kind create cluster --name orders && deploy/k8s/smoke-test.sh
set -euo pipefail
CLUSTER=${CLUSTER:-orders}
NS=orders-platform
cd "$(dirname "$0")/../.."

echo "==> building images"
for s in order inventory payment shipping notification; do
  docker build -q --build-arg SERVICE=$s -f docker/service.Dockerfile -t orders-platform/$s-service:dev . &
done
docker build -q -t orders-platform/dashboard:dev dashboard &
wait

echo "==> loading images into kind"
kind load docker-image --name "$CLUSTER" \
  orders-platform/{order,inventory,payment,shipping,notification}-service:dev orders-platform/dashboard:dev

echo "==> applying manifests"
kubectl apply -k deploy/k8s/overlays/dev
kubectl -n $NS rollout status statefulset/postgres --timeout=180s
kubectl -n $NS rollout status statefulset/rabbitmq --timeout=180s
for d in order inventory payment shipping notification dashboard; do
  kubectl -n $NS rollout status deployment/$d --timeout=240s
done

echo "==> placing an order through the dashboard's nginx"
kubectl -n $NS port-forward svc/dashboard 18080:80 >/dev/null 2>&1 &
PF=$!
trap 'kill $PF 2>/dev/null || true' EXIT
sleep 3
ID=$(curl -sf -X POST localhost:18080/api/orders/orders \
  -H 'Content-Type: application/json' -H "Idempotency-Key: smoke-$(date +%s)" \
  -d '{"customer_id":"smoke","items":[{"sku":"KB-MECH-01","quantity":1}],"shipping_address":{"line1":"Cra 7","city":"Bogota","country":"CO"}}' \
  | python3 -c 'import sys, json; print(json.load(sys.stdin)["id"])')
for _ in $(seq 1 60); do
  STATUS=$(curl -sf localhost:18080/api/orders/orders/$ID | python3 -c 'import sys, json; print(json.load(sys.stdin)["status"])')
  [ "$STATUS" != "PENDING" ] && break
  sleep 1
done
echo "order $ID: $STATUS"
[ "$STATUS" = "CONFIRMED" ]
