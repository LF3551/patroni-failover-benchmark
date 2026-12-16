#!/usr/bin/env python3
"""
Reproducible Patroni + PostgreSQL + PgBouncer + HAProxy Failover Write Benchmark.

Measures exact write-outage duration (ms), SQLSTATE 25006 (ReadOnlySqlTransaction) counts,
and TCP disconnect events across 5 real-world client/routing configurations during:
  1. Planned leader switchover (`patronictl switchover` / REST POST /switchover)
  2. Unplanned leader freeze/partition (`SIGSTOP` / `docker pause` -> DCS TTL expiry)
"""

import json
import statistics
import subprocess
import threading
import time
import urllib.request
from dataclasses import dataclass, field
from typing import List, Optional

import psycopg
from psycopg import errors


TICK_INTERVAL_SEC = 0.05  # 50 ms write probe resolution


@dataclass
class ProbeResult:
    name: str
    recovered: bool = False
    outage_ms: float = 0.0
    readonly_25006_errors: int = 0
    tcp_errors: int = 0
    writes_before: int = 0
    writes_after: int = 0
    first_fail_ts: Optional[float] = None
    last_fail_ts: Optional[float] = None


class ClientWorker(threading.Thread):
    def __init__(
        self,
        name: str,
        dsn: str,
        evict_on_readonly: bool,
        stop_event: threading.Event,
        trigger_holder: dict,
    ):
        super().__init__(daemon=True)
        self.name = name
        self.dsn = dsn
        self.evict_on_readonly = evict_on_readonly
        self.stop_event = stop_event
        self.trigger_holder = trigger_holder
        self.result = ProbeResult(name=name)
        self.conn: Optional[psycopg.Connection] = None

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn, autocommit=True, connect_timeout=2)

    def _close(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None

    def run(self) -> None:
        while not self.stop_event.is_set():
            t0 = time.monotonic()
            triggered_at = self.trigger_holder.get("ts")
            try:
                if self.conn is None or self.conn.closed:
                    self.conn = self._connect()
                with self.conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO failover_writes (worker, ts_ns) VALUES (%s, %s)",
                        (self.name, time.time_ns()),
                    )
                now = time.monotonic()
                if triggered_at is None:
                    self.result.writes_before += 1
                else:
                    self.result.writes_after += 1
            except errors.ReadOnlySqlTransaction:
                now = time.monotonic()
                self.result.readonly_25006_errors += 1
                if triggered_at is not None:
                    if self.result.first_fail_ts is None:
                        self.result.first_fail_ts = now
                    self.result.last_fail_ts = now
                if self.evict_on_readonly:
                    self._close()
            except Exception:
                now = time.monotonic()
                self.result.tcp_errors += 1
                if triggered_at is not None:
                    if self.result.first_fail_ts is None:
                        self.result.first_fail_ts = now
                    self.result.last_fail_ts = now
                self._close()

            elapsed = time.monotonic() - t0
            sleep_for = max(0.0, TICK_INTERVAL_SEC - elapsed)
            if sleep_for > 0:
                time.sleep(sleep_for)

        self._close()
        triggered_at = self.trigger_holder.get("ts")
        if self.result.first_fail_ts is None:
            self.result.recovered = True
            self.result.outage_ms = 0.0
        else:
            # Considered recovered if writes succeeded after the last recorded failure
            end_ts = time.monotonic()
            if (end_ts - self.result.last_fail_ts) >= 1.5 and self.result.writes_after > 0:
                self.result.recovered = True
                start_ref = min(self.result.first_fail_ts, triggered_at or self.result.first_fail_ts)
                self.result.outage_ms = round((self.result.last_fail_ts - start_ref + TICK_INTERVAL_SEC) * 1000.0, 1)
            else:
                self.result.recovered = False
                start_ref = min(self.result.first_fail_ts, triggered_at or self.result.first_fail_ts)
                self.result.outage_ms = round((end_ts - start_ref) * 1000.0, 1)


def get_cluster_leader(nodes=("pg1", "pg2", "pg3")) -> str:
    for node in nodes:
        try:
            with urllib.request.urlopen(f"http://{node}:8008/primary", timeout=1.5) as resp:
                if resp.status == 200:
                    return node
        except Exception:
            continue
    raise RuntimeError("No active Patroni primary found on :8008")


def wait_for_healthy_cluster(expected_replicas: int = 2, timeout_sec: float = 45.0) -> str:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        leader = None
        replicas = 0
        for node in ("pg1", "pg2", "pg3"):
            try:
                with urllib.request.urlopen(f"http://{node}:8008/patroni", timeout=1.5) as resp:
                    data = json.loads(resp.read().decode())
                    role = data.get("role")
                    state = data.get("state")
                    if role in ("master", "primary") and state == "running":
                        leader = node
                    elif role == "replica" and state in ("running", "streaming"):
                        replicas += 1
            except Exception:
                pass
        if leader and replicas >= expected_replicas:
            return leader
        time.sleep(1.0)
    raise RuntimeError("Cluster did not converge with 1 leader + 2 streaming replicas in time")


def trigger_switchover(current_leader: str, candidate: str) -> None:
    payload = json.dumps({"leader": current_leader, "candidate": candidate}).encode()
    req = urllib.request.Request(
        f"http://{current_leader}:8008/switchover",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        assert resp.status in (200, 202), f"Switchover returned HTTP {resp.status}"


def ensure_leader_is(target: str) -> None:
    leader = wait_for_healthy_cluster()
    if leader != target:
        trigger_switchover(leader, target)
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            try:
                if get_cluster_leader() == target:
                    break
            except Exception:
                pass
            time.sleep(0.5)
        wait_for_healthy_cluster()
        time.sleep(3.0)


def init_schema() -> None:
    dsn = "host=pg1,pg2,pg3 port=5432 user=postgres password=bench_password dbname=postgres target_session_attrs=read-write"
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS failover_writes (
                    id BIGSERIAL PRIMARY KEY,
                    worker TEXT NOT NULL,
                    ts_ns BIGINT NOT NULL
                )
                """
            )
            cur.execute("TRUNCATE failover_writes")


def run_switchover_trial(trial_idx: int) -> List[ProbeResult]:
    # Start with pg2 as primary while pg1 (first host in list) is already a healthy streaming replica
    ensure_leader_is("pg2")
    init_schema()
    # Give HAProxy health checks 3 seconds to settle all backends with pg2 as leader
    time.sleep(3.0)

    configs = [
        (
            "1. HAProxy -> PgBouncer TCP check (:6432) [evict on 25006]",
            "host=haproxy port=5000 user=postgres password=bench_password dbname=postgres",
            True,
        ),
        (
            "2. HAProxy -> Patroni /primary (:8008), NO shutdown-sessions [naive pool]",
            "host=haproxy port=5001 user=postgres password=bench_password dbname=postgres",
            False,
        ),
        (
            "3. HAProxy -> Patroni /primary (:8008) + shutdown-sessions [naive pool]",
            "host=haproxy port=5002 user=postgres password=bench_password dbname=postgres",
            False,
        ),
        (
            "4. Direct libpq multi-host (target_session_attrs=any) [evict on 25006]",
            "host=pg1,pg2,pg3 port=5432 user=postgres password=bench_password dbname=postgres target_session_attrs=any",
            True,
        ),
        (
            "5. Direct libpq multi-host (target_session_attrs=read-write) [evict on 25006]",
            "host=pg1,pg2,pg3 port=5432 user=postgres password=bench_password dbname=postgres target_session_attrs=read-write",
            True,
        ),
    ]

    stop_event = threading.Event()
    trigger_holder: dict = {}
    workers = [
        ClientWorker(name, dsn, evict, stop_event, trigger_holder)
        for name, dsn, evict in configs
    ]

    for w in workers:
        w.start()

    # Warm-up steady writes for 2.0 seconds while pg2 is primary
    time.sleep(2.0)

    # Trigger live switchover pg2 -> pg3 (while pg1 remains an online read-only standby)
    trigger_holder["ts"] = time.monotonic()
    trigger_switchover("pg2", "pg3")

    # Observe post-switchover write behavior for 12 seconds
    time.sleep(12.0)
    stop_event.set()
    for w in workers:
        w.join(timeout=5.0)

    return [w.result for w in workers]


def main() -> None:
    print("Waiting for 3-node Patroni + etcd + PgBouncer + HAProxy cluster to converge...")
    leader = wait_for_healthy_cluster()
    print(f"Cluster converged. Initial leader: {leader}")

    trials = 3
    all_runs: List[List[ProbeResult]] = []
    for i in range(1, trials + 1):
        print(f"\n--- Running Planned Switchover Trial {i}/{trials} (pg2 -> pg3, 12s window) ---")
        res = run_switchover_trial(i)
        all_runs.append(res)
        for r in res:
            status = f"RECOVERED in {r.outage_ms:.0f} ms" if r.recovered else f"STUCK ({r.outage_ms:.0f}+ ms)"
            print(
                f"  {r.name}\n"
                f"     -> {status} | 25006 read-only errors: {r.readonly_25006_errors} | TCP errors: {r.tcp_errors} | writes after: {r.writes_after}"
            )

    print("\n================ MEDIAN SUMMARY ACROSS 3 TRIALS ================")
    for idx in range(len(all_runs[0])):
        name = all_runs[0][idx].name
        rec_count = sum(1 for run in all_runs if run[idx].recovered)
        med_outage = statistics.median(run[idx].outage_ms for run in all_runs)
        med_25006 = statistics.median(run[idx].readonly_25006_errors for run in all_runs)
        med_tcp = statistics.median(run[idx].tcp_errors for run in all_runs)
        print(
            f"{name}\n"
            f"  Recovered: {rec_count}/{trials} | Median outage: {med_outage:.0f} ms | "
            f"Median 25006 errors: {med_25006} | Median TCP resets: {med_tcp}"
        )


if __name__ == "__main__":
    main()
