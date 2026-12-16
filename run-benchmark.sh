#!/usr/bin/env bash
set -euo pipefail

NET="$(docker compose ps -q etcd | xargs docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}')"
IMG="$(docker compose images -q pg1)"

echo "=== Software Versions ==="
docker compose exec -T pg1 postgres --version
docker compose exec -T pg1 patroni --version
docker compose exec -T bouncer1 pgbouncer --version | head -n 1
docker compose exec -T haproxy haproxy -v | head -n 1

echo ""
echo "=== Patroni Cluster Topology ==="
docker compose exec -T pg1 patronictl -c /tmp/patroni.yml list

echo ""
echo "=== Executing Multi-Scenario Failover Write Benchmark ==="
docker run --rm --network "$NET" \
  -v "$PWD/benchmark.py:/tmp/benchmark.py:ro" \
  --entrypoint python3 \
  "$IMG" /tmp/benchmark.py
