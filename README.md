# PostgreSQL + Patroni Failover Write-Path Benchmark

Reproducible 3-node Docker Compose benchmark (`PostgreSQL 17.12` + `Patroni 4.1.6` + `etcd v3.5.17` + `PgBouncer 1.26.1` + `HAProxy 3.0.32` + Python `psycopg` 3) used for **Postgres in Production (Part 4): Patroni Failover & Why Writes Still Fail** on [alekseialeinikov.com](https://www.alekseialeinikov.com/en/blog/topics/data/postgresql-patroni-failover-read-only-writes).

## What It Measures

Fires continuous `INSERT` probes every `50 ms` across five parallel client/routing architectures during live `patronictl switchover` transitions (`pg2 -> pg3` while `pg1` is an active streaming replica), recording write-recovery latency, `SQLSTATE 25006` (`ReadOnlySqlTransaction`) counts, and TCP session resets:

1. **HAProxy TCP check on PgBouncer (`:6432`)** — demonstrates why health-checking the pooler instead of Patroni's REST API pins writes to a read-only replica forever.
2. **HAProxy HTTP check `GET /primary` (`:8008`) without `on-marked-down shutdown-sessions`** — demonstrates how sidecar PgBouncer preserves client TCP sockets across primary demotion, trapping pooled sessions in `SQLSTATE 25006`.
3. **HAProxy HTTP check `GET /primary` (`:8008`) with `on-marked-down shutdown-sessions`** — severs stale TCP tunnels on demotion so standard application pools self-heal automatically.
4. **Direct `libpq` multi-host (`target_session_attrs=any`)** — shows why sequential host fallback gets stuck on the first online replica in the host list.
5. **Direct `libpq` multi-host (`target_session_attrs=read-write`) + `25006` socket eviction** — bypasses proxy polling intervals by probing writable session state directly.

## Run Locally

```bash
docker compose up -d --build
./run-benchmark.sh
docker compose down -v
```
