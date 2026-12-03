"""Orchestrates the decoupled-ingestion experiment. Runs inside the bench container (see ../run.sh).

    python run_experiment.py setup                       # create / check the exp_* tables in TEST_DB
    python run_experiment.py run --config /config/full.yaml [--experiment-id ID]
    python run_experiment.py resume <experiment_id>      # continue an interrupted experiment, skipping complete runs
    python run_experiment.py analyze /results/<experiment_id>

A run = one condition (mode x scenario x load model x level) x one repetition. For every run:
 1. seed the chart window (synthetic history) for every device;
 2. record whether the subscribers and the reconciler are running (containers and Redis NUMSUB);
 3. start the samplers (about once a second): backlog (stored vs completed), every container's CPU, memory,
    network, block I/O and processes, the host (/proc: CPU, load, memory, network), MariaDB status,
    Redis INFO and the Pub/Sub clients' output buffers, Apache busy/idle workers;
 4. run the scenario's fault, if any (skip the publish for a fraction of requests; stop the subscribers
    for a while in the middle of the load);
 5. run the load generator (separate process) and wait until every stored observation has its chart,
    or the drain timeout passes;
 6. keep everything: requests -> exp_request + requests.csv, samples -> exp_resource_sample / exp_sample
    + CSV, summary -> exp_run_summary + summary.json. Nothing is deleted.
Runs are executed in a shuffled order (fixed seed), so slow drifts on the host do not line up with one
condition.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import random
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import docker
import httpx
import pymysql
import redis as redislib
import yaml

import analyze
import synthetic

RESULTS = Path(os.environ.get("RESULTS_DIR", "/results"))
PROJECT = os.environ.get("COMPOSE_PROJECT", "acree-decoupling-exp")
TARGET = os.environ.get("TARGET_URL", "http://app").rstrip("/")
CHANNEL = "exp:observations"
HOST_PROC = Path("/host/proc")
# Remote mode (bench on another machine, stack on the server; see README "Running the bench from another machine"):
# Docker is reached through DOCKER_HOST, and the server's /proc through the `hostmon` container.
STACK_REMOTE = os.environ.get("STACK_REMOTE") == "1"
HOSTMON_SERVICE = "hostmon"


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


def dbconn(root: bool = False, database: str | None = "TEST_DB"):
    return pymysql.connect(host=os.environ.get("DB_HOST", "db"), port=int(os.environ.get("DB_PORT", "3306")),
                           user="root" if root else os.environ.get("DB_USER", "exp"),
                           password=os.environ["DB_ROOT_PASSWORD"] if root else os.environ["DB_PASSWORD"],
                           database=database, autocommit=True, cursorclass=pymysql.cursors.DictCursor, connect_timeout=10)


def rconn():
    return redislib.Redis(host=os.environ.get("REDIS_HOST", "redis"), port=int(os.environ.get("REDIS_PORT", "6379")), decode_responses=True)


def utcnow6() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")


# ---- setup: tables exist and have the expected columns ---------------------------------------------------------

EXPECTED = {
    "exp_run": {"run_id", "experiment_id", "mode", "scenario", "load_model", "level", "repetition", "n_requests", "warmup",
                "subscribers", "status", "started_at", "load_ended_at", "finished_at", "config"},
    "exp_observation": {"id", "run_id", "device_id", "seq", "is_seed", "observed_at", "payload", "client_sent_at", "received_at"},
    "exp_chart_output": {"observation_id", "run_id", "path", "worker", "started_at", "completed_at", "points", "bytes",
                         "series_sha256", "duplicate_attempts"},
    "exp_event": {"id", "run_id", "observation_id", "kind", "detail", "at"},
    "exp_sample": {"run_id", "t", "persisted", "completed", "backlog", "subscribers"},
    "exp_request": {"run_id", "seq", "warmup", "device_id", "scheduled_s", "start_s", "end_s", "latency_ms", "status",
                    "observation_id", "published", "error", "inflight_at_start", "fault_skip_publish"},
    "exp_resource_sample": {"run_id", "t", "source", "metric", "value"},
    "exp_run_summary": {"run_id", "summary", "created_at"},
    "exp_environment": {"experiment_id", "info", "created_at"},
}


def setup() -> None:
    sql = Path("/db/schema.sql").read_text()
    stmts = [s.strip() for s in re.split(r";\s*$", re.sub(r"--[^\n]*", "", sql), flags=re.M) if s.strip()]
    root = bool(os.environ.get("DB_ROOT_PASSWORD"))
    conn = dbconn(root=root, database=None)
    with conn.cursor() as c:
        for s in stmts:
            if not root and (s.upper().startswith("CREATE DATABASE") or s.upper().startswith("USE ")):
                continue   # without root: TEST_DB must exist and the user must have rights on it
            if not root and not s.upper().startswith("USE "):
                c.execute("USE TEST_DB")
            c.execute(s)
        c.execute("""SELECT TABLE_NAME t, COLUMN_NAME c FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'TEST_DB'
                     AND TABLE_NAME IN %s""", (tuple(EXPECTED),))
        have: dict[str, set] = {}
        for r in c.fetchall():
            have.setdefault(r["t"], set()).add(r["c"])
    bad = {t: sorted(cols - have.get(t, set())) for t, cols in EXPECTED.items() if cols - have.get(t, set())}
    if bad:
        sys.exit(f"TEST_DB tables are missing columns (an older table with the same name?): {bad}")
    log(f"TEST_DB: {len(EXPECTED)} exp_* tables present with the expected columns")


# ---- environment ----------------------------------------------------------------------------------------------

def environment(cfg: dict, exp_id: str, plan: list[dict]) -> dict:
    dk = docker.from_env()
    info = dk.info()
    containers = []
    for ct in dk.containers.list(all=True, filters={"label": f"com.docker.compose.project={PROJECT}"}):
        a = ct.attrs
        containers.append({
            "name": ct.name, "service": ct.labels.get("com.docker.compose.service"), "status": ct.status, "image": a["Config"]["Image"],
            "image_id": a["Image"], "cpus_limit": a["HostConfig"].get("NanoCpus"), "mem_limit": a["HostConfig"].get("Memory"),
            "env": {k: ("<set>" if "PASSWORD" in k else v) for k, v in (e.split("=", 1) for e in a["Config"]["Env"] if "=" in e)},
        })
    db = dbconn()
    with db.cursor() as c:
        c.execute("SELECT VERSION() v")
        version = c.fetchone()["v"]
        c.execute("""SHOW GLOBAL VARIABLES WHERE Variable_name IN ('max_connections','innodb_buffer_pool_size','innodb_flush_log_at_trx_commit',
                     'innodb_io_capacity','thread_handling','sync_binlog','log_bin')""")
        dbvars = {r["Variable_name"]: r["Value"] for r in c.fetchall()}
    r = rconn()
    try:
        health = httpx.get(f"{TARGET}/health.php", timeout=10).json()
    except Exception as e:   # noqa: BLE001
        health = {"error": str(e)}
    env = {
        "experiment_id": exp_id, "started": utcnow6(), "host_label": os.environ.get("HOST_LABEL", ""),
        "target_url": TARGET, "config": cfg, "plan": plan,
        "docker": {k: info.get(k) for k in ("Name", "ServerVersion", "OperatingSystem", "KernelVersion", "NCPU", "MemTotal", "Architecture")},
        "bench_and_stack_same_host": not STACK_REMOTE and TARGET.startswith("http://app"),
        "stack_remote": STACK_REMOTE,
        "bench_host": {"platform": platform.platform(), "cpus": os.cpu_count(), "label": os.environ.get("HOST_LABEL", "")},
        "clock": measure_clock(),
        "containers": containers, "app_health": health,
        "mariadb": {"version": version, "variables": dbvars},
        "redis": {"version": r.info("server").get("redis_version"),
                  "client_output_buffer_limit": r.config_get("client-output-buffer-limit"), "maxmemory": r.config_get("maxmemory")},
        "bench": {"python": platform.python_version(), "httpx": httpx.__version__, "pymysql": pymysql.__version__},
    }
    return env


# ---- samplers --------------------------------------------------------------------------------------------------

class Sampler:
    """Collects metrics about once a second until stopped; writes CSV files and TEST_DB rows."""

    MARIADB = ["Threads_connected", "Threads_running", "Questions", "Com_insert", "Com_select", "Innodb_row_lock_waits",
               "Innodb_row_lock_time", "Innodb_data_fsyncs", "Innodb_buffer_pool_wait_free", "Slow_queries", "Aborted_connects",
               "Connection_errors_max_connections", "Max_used_connections", "Bytes_received", "Bytes_sent"]
    MARIADB_COUNTERS = {"Questions", "Com_insert", "Com_select", "Innodb_row_lock_waits", "Innodb_row_lock_time", "Innodb_data_fsyncs",
                        "Slow_queries", "Aborted_connects", "Connection_errors_max_connections", "Bytes_received", "Bytes_sent"}
    REDIS = ["connected_clients", "blocked_clients", "pubsub_channels", "used_memory", "rejected_connections",
             "total_commands_processed", "instantaneous_ops_per_sec", "client_recent_max_output_buffer", "evicted_keys"]

    def __init__(self, run_id: str, run_dir: Path, interval: float):
        self.run_id, self.dir, self.interval = run_id, run_dir, interval
        self.stop_ev = threading.Event()
        self.lock = threading.Lock()
        self.rows: list[tuple] = []            # (t, source, metric, value)
        self.backlog: list[dict] = []
        self.prev: dict[str, tuple[float, float]] = {}
        self.threads: list[threading.Thread] = []
        self.dk = docker.from_env()

    def add(self, t: str, source: str, metric: str, value) -> None:
        with self.lock:
            self.rows.append((t, source, metric, None if value is None else float(value)))

    def rate(self, key: str, now: float, val: float) -> float | None:
        p = self.prev.get(key)
        self.prev[key] = (now, val)
        return (val - p[1]) / (now - p[0]) if p and now > p[0] else None

    def start(self) -> None:
        loops = [self.loop_backlog, self.loop_mariadb, self.loop_redis, self.loop_apache]
        if STACK_REMOTE:
            loops.append(lambda: self.loop_host("host", remote=True))         # the server
            loops.append(lambda: self.loop_host("bench_host", remote=False))  # this machine (the generator)
        else:
            loops.append(lambda: self.loop_host("host", remote=False))
        for ct in self.dk.containers.list(filters={"label": f"com.docker.compose.project={PROJECT}"}):
            loops.append(lambda ct=ct: self.loop_container(ct))
        for f in loops:
            th = threading.Thread(target=self.guard, args=(f,), daemon=True)
            th.start()
            self.threads.append(th)
        threading.Thread(target=self.flush_loop, daemon=True).start()

    def guard(self, f) -> None:
        try:
            f()
        except Exception as e:   # noqa: BLE001 - a sampler must never stop the run
            self.add(utcnow6(), "sampler", "error", 1)
            log(f"sampler {getattr(f, '__name__', 'container')} stopped: {e}")

    def every(self, f) -> None:
        while not self.stop_ev.is_set():
            t0 = time.time()
            try:
                f()
            except Exception as e:   # noqa: BLE001
                self.add(utcnow6(), "sampler", f"error_{getattr(f, '__name__', 'x')}", 1)
                if not getattr(self, "_warned", False):
                    log(f"sampler error: {e}")
                    self._warned = True
            self.stop_ev.wait(max(0.0, self.interval - (time.time() - t0)))

    def loop_backlog(self) -> None:
        conn, r = dbconn(), rconn()

        def once():
            with conn.cursor() as c:
                c.execute("SELECT COUNT(*) n FROM exp_observation WHERE run_id = %s AND is_seed = 0", (self.run_id,))
                p = int(c.fetchone()["n"])
                c.execute("SELECT COUNT(*) n FROM exp_chart_output WHERE run_id = %s", (self.run_id,))
                d = int(c.fetchone()["n"])
            ns = int(dict(r.pubsub_numsub(CHANNEL)).get(CHANNEL, 0))
            t = utcnow6()
            row = {"t": t, "t_epoch": time.time(), "persisted": p, "completed": d, "backlog": p - d, "subscribers": ns}
            with self.lock:
                self.backlog.append(row)
            with conn.cursor() as c:
                c.execute("INSERT IGNORE INTO exp_sample (run_id, t, persisted, completed, backlog, subscribers) VALUES (%s,%s,%s,%s,%s,%s)",
                          (self.run_id, t, p, d, p - d, ns))
        self.every(once)

    def loop_container(self, ct) -> None:
        svc = ct.labels.get("com.docker.compose.service", ct.name)
        src = f"container:{svc}#{ct.labels.get('com.docker.compose.container-number', '1')}"

        def once():
            s = ct.stats(stream=False)
            t, now = utcnow6(), time.time()
            cpu = s["cpu_stats"]["cpu_usage"]["total_usage"] - s["precpu_stats"]["cpu_usage"].get("total_usage", 0)
            sysd = s["cpu_stats"].get("system_cpu_usage", 0) - s["precpu_stats"].get("system_cpu_usage", 0)
            ncpu = s["cpu_stats"].get("online_cpus") or len(s["cpu_stats"]["cpu_usage"].get("percpu_usage") or [1])
            self.add(t, src, "cpu_pct", (cpu / sysd) * ncpu * 100 if sysd > 0 else 0.0)   # 100 = one full core
            mem = s.get("memory_stats", {})
            cache = mem.get("stats", {}).get("inactive_file", 0)
            self.add(t, src, "mem_mb", (mem.get("usage", 0) - cache) / 2**20)
            self.add(t, src, "mem_limit_mb", mem.get("limit", 0) / 2**20)
            nets = s.get("networks") or {}
            rx = sum(n["rx_bytes"] for n in nets.values())
            tx = sum(n["tx_bytes"] for n in nets.values())
            self.add(t, src, "net_rx_mb", rx / 2**20)
            self.add(t, src, "net_tx_mb", tx / 2**20)
            self.add(t, src, "net_rx_mbps", (self.rate(src + "rx", now, rx) or 0) * 8 / 1e6)
            self.add(t, src, "net_tx_mbps", (self.rate(src + "tx", now, tx) or 0) * 8 / 1e6)
            blk = (s.get("blkio_stats") or {}).get("io_service_bytes_recursive") or []
            self.add(t, src, "blk_read_mb", sum(b["value"] for b in blk if b.get("op", "").lower() == "read") / 2**20)
            self.add(t, src, "blk_write_mb", sum(b["value"] for b in blk if b.get("op", "").lower() == "write") / 2**20)
            self.add(t, src, "pids", (s.get("pids_stats") or {}).get("current"))
        self.every(once)

    def proc_reader(self, remote: bool):
        """Returns a function giving the texts of /proc/{stat,loadavg,meminfo,net/dev}: from this container's
        /host/proc, or from the server's hostmon container (host /proc, host network) through Docker."""
        if not remote:
            return lambda: {k: (HOST_PROC / f).read_text() for k, f in
                            (("stat", "stat"), ("loadavg", "loadavg"), ("meminfo", "meminfo"), ("net_dev", "net/dev"))}
        cts = service_containers(HOSTMON_SERVICE)
        if not cts:
            raise RuntimeError("hostmon container not found on the server (./run.sh up starts it)")
        ct = cts[0]

        def read():
            out = ct.exec_run(["sh", "-c", "cat /host/proc/stat; echo @@; cat /host/proc/loadavg; echo @@; cat /host/proc/meminfo; echo @@; cat /proc/net/dev"]).output.decode()
            parts = out.split("@@\n")
            return dict(zip(("stat", "loadavg", "meminfo", "net_dev"), parts))
        return read

    def loop_host(self, label: str = "host", remote: bool = False) -> None:
        """Host metrics. `host` is always the server (system under test); in remote mode the bench machine is
        sampled as `bench_host`."""
        if not remote and not HOST_PROC.exists():
            return
        read = self.proc_reader(remote)
        
        def once():
            t, now = utcnow6(), time.time()
            px = read()
            f = px["stat"].splitlines()[0].split()[1:]
            vals = list(map(int, f))
            idle, total = vals[3] + vals[4], sum(vals[:8])
            p = self.prev.get(label + "_cpu")
            self.prev[label + "_cpu"] = (idle, total)
            if p and total > p[1]:
                self.add(t, label, "cpu_pct", 100 * (1 - (idle - p[0]) / (total - p[1])))
                self.add(t, label, "iowait_pct", 100 * (vals[4] - self.prev.get(label + "_iow", (vals[4],))[0]) / (total - p[1]))
            self.prev[label + "_iow"] = (vals[4],)
            la = px["loadavg"].split()
            self.add(t, label, "load1", la[0])
            self.add(t, label, "load5", la[1])
            mi = {l.split(":")[0]: int(l.split()[1]) for l in px["meminfo"].splitlines() if len(l.split()) >= 2}
            self.add(t, label, "mem_total_mb", mi["MemTotal"] / 1024)
            self.add(t, label, "mem_available_mb", mi["MemAvailable"] / 1024)
            self.add(t, label, "mem_used_mb", (mi["MemTotal"] - mi["MemAvailable"]) / 1024)
            self.add(t, label, "swap_used_mb", (mi.get("SwapTotal", 0) - mi.get("SwapFree", 0)) / 1024)
            rx = tx = 0
            for line in px["net_dev"].splitlines()[2:]:
                if ":" not in line:
                    continue
                name, data = line.split(":", 1)
                if name.strip() == "lo" or name.strip().startswith(("veth", "br-", "docker")):
                    continue
                d = data.split()
                rx += int(d[0])
                tx += int(d[8])
            self.add(t, label, "net_rx_mbps", (self.rate(label + "_rx", now, rx) or 0) * 8 / 1e6)
            self.add(t, label, "net_tx_mbps", (self.rate(label + "_tx", now, tx) or 0) * 8 / 1e6)
        self.every(once)

    def loop_mariadb(self) -> None:
        conn = dbconn()

        def once():
            with conn.cursor() as c:
                c.execute("SHOW GLOBAL STATUS WHERE Variable_name IN %s", (tuple(self.MARIADB),))
                rows = c.fetchall()
            t, now = utcnow6(), time.time()
            for r in rows:
                k, v = r["Variable_name"], float(r["Value"])
                self.add(t, "mariadb", k, v)
                if k in self.MARIADB_COUNTERS:
                    self.add(t, "mariadb", f"{k}_per_s", self.rate("db_" + k, now, v))
        self.every(once)

    def loop_redis(self) -> None:
        r = rconn()

        def once():
            info = r.info()
            t, now = utcnow6(), time.time()
            for k in self.REDIS:
                if k in info:
                    self.add(t, "redis", k, info[k])
            self.add(t, "redis", "commands_per_s", self.rate("redis_cmd", now, float(info.get("total_commands_processed", 0))))
            subs = [c for c in r.client_list() if int(c.get("sub", 0)) > 0]
            self.add(t, "redis", "pubsub_clients", len(subs))
            self.add(t, "redis", "pubsub_omem_max_bytes", max((int(c.get("omem", 0)) for c in subs), default=0))
        self.every(once)

    def loop_apache(self) -> None:
        cl = httpx.Client(timeout=5)

        def once():
            txt = cl.get(f"{TARGET}/server-status?auto").text
            kv = dict(l.split(": ", 1) for l in txt.splitlines() if ": " in l)
            t, now = utcnow6(), time.time()
            for k, m in (("BusyWorkers", "busy_workers"), ("IdleWorkers", "idle_workers"), ("ReqPerSec", "req_per_s_since_start"),
                         ("CPULoad", "cpu_load")):
                if k in kv:
                    self.add(t, "apache", m, kv[k])
            if "Total Accesses" in kv:
                self.add(t, "apache", "requests_per_s", self.rate("ap_acc", now, float(kv["Total Accesses"])))
        self.every(once)

    def flush(self, conn) -> None:
        with self.lock:
            rows, self.rows = self.rows, []
        if not rows:
            return
        with conn.cursor() as c:
            c.executemany("INSERT INTO exp_resource_sample (run_id, t, source, metric, value) VALUES (%s,%s,%s,%s,%s)",
                          [(self.run_id, *r) for r in rows])
        new = not (self.dir / "resources.csv").exists()
        with open(self.dir / "resources.csv", "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["t", "source", "metric", "value"])
            w.writerows(rows)

    def flush_loop(self) -> None:
        conn = dbconn()
        while not self.stop_ev.is_set():
            self.stop_ev.wait(2)
            self.flush(conn)

    def stop(self) -> None:
        self.stop_ev.set()
        for th in self.threads:
            th.join(timeout=15)
        self.flush(dbconn())
        with open(self.dir / "samples.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["t", "t_epoch", "persisted", "completed", "backlog", "subscribers"])
            w.writeheader()
            w.writerows(self.backlog)


# ---- runs ------------------------------------------------------------------------------------------------------

def service_containers(service: str):
    return docker.from_env().containers.list(all=True, filters={"label": [f"com.docker.compose.project={PROJECT}",
                                                                          f"com.docker.compose.service={service}"]})


def ensure_workers(conn, run_id: str | None = None) -> int:
    """Subscribers and reconciler running before every run (an outage scenario stops them)."""
    for svc in ("subscriber", "reconciler"):
        for ct in service_containers(svc):
            if ct.status != "running":
                ct.start()
                log(f"started {ct.name}")
    deadline = time.time() + 30
    r = rconn()
    want = len(service_containers("subscriber"))
    while time.time() < deadline:
        n = int(dict(r.pubsub_numsub(CHANNEL)).get(CHANNEL, 0))
        if n >= want:
            return n
        time.sleep(0.5)
    return int(dict(r.pubsub_numsub(CHANNEL)).get(CHANNEL, 0))


def outage(run_id: str, at_s: float, for_s: float, stop: threading.Event) -> None:
    if stop.wait(at_s):
        return
    conn = dbconn()
    with conn.cursor() as c:
        c.execute("INSERT INTO exp_event (run_id, kind, detail) VALUES (%s, 'outage_start', %s)", (run_id, f"subscribers stopped for {for_s}s"))
    for ct in service_containers("subscriber"):
        ct.stop(timeout=2)
    log(f"  outage: subscribers stopped for {for_s:g} s")
    stop.wait(for_s)
    for ct in service_containers("subscriber"):
        ct.start()
    with conn.cursor() as c:
        c.execute("INSERT INTO exp_event (run_id, kind, detail) VALUES (%s, 'outage_end', 'subscribers started')", (run_id,))
    log("  outage: subscribers started again")


def measure_clock(samples: int = 7) -> dict:
    """Clock offset of the database server against this machine (ms, database minus bench), from the sample with
    the shortest round trip, and the HTTP round trip to the app. Completion latency combines the bench's send time
    with the database's completion time, so the analysis subtracts this offset."""
    best = None
    try:
        conn = dbconn()
        for _ in range(samples):
            t0 = time.time()
            with conn.cursor() as c:
                c.execute("SELECT UNIX_TIMESTAMP(NOW(6)) AS t")
                dbt = float(c.fetchone()["t"])
            t1 = time.time()
            rtt = t1 - t0
            if best is None or rtt < best[0]:
                best = (rtt, (dbt - (t0 + t1) / 2) * 1000)
    except Exception as e:   # noqa: BLE001
        return {"error": str(e)}
    http = []
    with httpx.Client(timeout=10) as cl:
        for _ in range(samples):
            t0 = time.perf_counter()
            try:
                cl.get(f"{TARGET}/health.php")
                http.append((time.perf_counter() - t0) * 1000)
            except httpx.HTTPError:
                pass
    http.sort()
    return {"db_minus_bench_ms": round(best[1], 3), "db_rtt_ms": round(best[0] * 1000, 3),
            "http_rtt_ms_min": round(http[0], 3) if http else None, "http_rtt_ms_median": round(http[len(http) // 2], 3) if http else None,
            "measured_at": utcnow6()}


def seed(conn, run_id: str, cfg: dict) -> None:
    rows = synthetic.seed_rows(cfg["seed"], synthetic.device_ids(cfg["devices"]), cfg["chart_window"])
    with conn.cursor() as c:
        for i in range(0, len(rows), 2000):
            c.executemany("INSERT INTO exp_observation (run_id, device_id, seq, is_seed, observed_at, payload) VALUES (%s,%s,NULL,1,%s,%s)",
                          [(run_id, d, t.strftime("%Y-%m-%d %H:%M:%S"), json.dumps(v)) for d, t, v in rows[i:i + 2000]])


def store_requests(conn, run_id: str, path: Path) -> None:
    rows = analyze.read_csv(path)
    with conn.cursor() as c:
        for i in range(0, len(rows), 2000):
            c.executemany("""REPLACE INTO exp_request (run_id, seq, warmup, device_id, scheduled_s, start_s, end_s, latency_ms, status,
                             observation_id, published, error, inflight_at_start, fault_skip_publish)
                             VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                          [(run_id, r["seq"], r["warmup"], r["device_id"], r["scheduled_s"], r["start_s"], r["end_s"], r["latency_ms"],
                            r["status"], r["observation_id"] or None, r["published"] or None, r["error"] or None,
                            r["inflight_at_start"], r["fault_skip_publish"]) for r in rows[i:i + 2000]])


def run_one(cfg: dict, exp_id: str, exp_dir: Path, spec: dict) -> dict:
    conn = dbconn()
    run_id = spec["run_id"]
    run_dir = exp_dir / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    subs = ensure_workers(conn)
    n, warm = spec["n"], spec["warmup"]
    with conn.cursor() as c:
        c.execute("""INSERT INTO exp_run (run_id, experiment_id, mode, scenario, load_model, level, repetition, n_requests, warmup,
                     subscribers, status, config) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'seeding',%s)""",
                  (run_id, exp_id, spec["mode"], spec["scenario"], spec["load_model"], spec["level"], spec["repetition"], n, warm,
                   subs, json.dumps({**spec, "devices": cfg["devices"], "chart_window": cfg["chart_window"], "seed": cfg["seed"]})))
    seed(conn, run_id, cfg)
    with conn.cursor() as c:
        c.execute("UPDATE exp_run SET status = 'running', started_at = NOW(6) WHERE run_id = %s", (run_id,))
    log(f"{run_id}: {spec['mode']} {spec['scenario']} {spec['load_model']}={spec['level']:g} rep {spec['repetition']} "
        f"({warm}+{n} requests, {subs} subscribers listening)")

    clock = measure_clock()
    (run_dir / "clock.json").write_text(json.dumps(clock, indent=2))
    sampler = Sampler(run_id, run_dir, cfg.get("sample_interval_s", 1.0))
    sampler.start()
    stop_fault = threading.Event()
    fault_thread = None
    if spec["scenario"] == "subscriber_outage":
        fault_thread = threading.Thread(target=outage, args=(run_id, cfg["outage"]["at_s"], cfg["outage"]["for_s"], stop_fault), daemon=True)
        fault_thread.start()

    args = [sys.executable, "loadgen.py", "--url", TARGET, "--run-id", run_id, "--mode", spec["mode"], "--n", str(n), "--warmup", str(warm),
            "--devices", str(cfg["devices"]), "--seed", str(cfg["seed"]), "--out", str(run_dir / "requests.csv"),
            "--timeout", str(cfg.get("request_timeout_s", 60))]
    args += ["--concurrency", str(int(spec["level"]))] if spec["load_model"] == "closed" else ["--rate", str(spec["level"])]
    if spec["scenario"] == "publish_skip":
        args += ["--skip-publish-rate", str(cfg["publish_skip_rate"])]
    with open(run_dir / "loadgen.log", "w") as lf:
        rc = subprocess.run(args, stdout=lf, stderr=subprocess.STDOUT, cwd=Path(__file__).parent).returncode
    with conn.cursor() as c:
        c.execute("UPDATE exp_run SET status = 'draining', load_ended_at = NOW(6) WHERE run_id = %s", (run_id,))

    # Wait for the downstream work: every stored observation of this run has its chart, or the timeout passes.
    deadline = time.time() + cfg.get("drain_timeout_s", 600)
    missing = None
    while time.time() < deadline:
        with conn.cursor() as c:
            c.execute("""SELECT COUNT(*) n FROM exp_observation o LEFT JOIN exp_chart_output out_ ON out_.observation_id = o.id
                          WHERE o.run_id = %s AND o.is_seed = 0 AND out_.observation_id IS NULL""", (run_id,))
            missing = int(c.fetchone()["n"])
        if missing == 0 and (fault_thread is None or not fault_thread.is_alive()):
            break
        time.sleep(1)
    stop_fault.set()
    if fault_thread:
        fault_thread.join(timeout=30)
    time.sleep(cfg.get("sample_interval_s", 1.0) * 2)   # a last sample after the end
    sampler.stop()
    status = "done" if rc == 0 else "failed"
    with conn.cursor() as c:
        c.execute("UPDATE exp_run SET status = %s, finished_at = NOW(6) WHERE run_id = %s", (status, run_id))
    store_requests(conn, run_id, run_dir / "requests.csv")
    with conn.cursor() as c:
        c.execute("SELECT * FROM exp_run WHERE run_id = %s", (run_id,))
        run = c.fetchone()
    s = analyze.summarize_run(conn, run, run_dir)
    log(f"  -> HTTP 200 {s['requests_http200']}/{s['requests_attempted']}, stored {s['persisted_records']}, charts {s['completed_outputs']} "
        f"(missing {s['missing_outputs_at_end']}, recovered {s['outputs_by_path'].get('recovery', {}).get('n', 0)}), "
        f"ack p95 {s['ack_latency_ms']['p95'] or 0:.0f} ms, completion p95 {s['completion_latency_ms']['p95'] or 0:.0f} ms, "
        f"{s['throughput_ack_rps']:.1f} acks/s, {s['throughput_completed_rps'] or 0:.1f} charts/s")
    return s


def verify(cfg: dict, exp_id: str, exp_dir: Path) -> dict:
    """Same synthetic data through both paths: every chart output must have the same hash (same work)."""
    v = cfg.get("verify", {"n": 100, "concurrency": 5})
    ids = {}
    for mode in ("sync", "async"):
        spec = {"run_id": free_run_id(exp_dir, f"{exp_id}-verify-{mode}"), "mode": mode, "scenario": "verify", "load_model": "closed",
                "level": v["concurrency"], "repetition": 0, "n": v["n"], "warmup": 0}
        run_one(cfg, exp_id, exp_dir, spec)
        ids[mode] = spec["run_id"]
    conn = dbconn()
    with conn.cursor() as c:
        c.execute("""SELECT a.seq, sa.series_sha256 sync_sha, sb.series_sha256 async_sha, sb.path async_path
                       FROM exp_observation a JOIN exp_chart_output sa ON sa.observation_id = a.id
                       LEFT JOIN exp_observation b ON b.run_id = %s AND b.seq = a.seq AND b.is_seed = 0
                       LEFT JOIN exp_chart_output sb ON sb.observation_id = b.id
                      WHERE a.run_id = %s AND a.is_seed = 0""", (ids["async"], ids["sync"]))
        rows = c.fetchall()
    same = sum(1 for r in rows if r["sync_sha"] == r["async_sha"])
    res = {"sync_run": ids["sync"], "async_run": ids["async"], "compared": len(rows), "identical": same,
           "different_or_missing": len(rows) - same, "passed": len(rows) == v["n"] and same == len(rows)}
    (exp_dir / "verification.json").write_text(json.dumps(res, indent=2))
    log(f"verification: {same}/{len(rows)} chart outputs identical on both paths -> {'PASSED' if res['passed'] else 'FAILED'}")
    return res


def build_plan(cfg: dict, exp_id: str) -> list[dict]:
    plan = []
    for block in cfg["conditions"]:
        for mode in block["modes"]:
            for level in block["levels"]:
                for rep in range(1, block["repetitions"] + 1):
                    plan.append({"mode": mode, "scenario": block["scenario"], "load_model": block["load_model"], "level": float(level),
                                 "repetition": rep, "n": block.get("n", cfg["n"]), "warmup": block.get("warmup", cfg["warmup"])})
    random.Random(cfg["seed"]).shuffle(plan)
    for i, p in enumerate(plan, 1):
        p["run_id"] = f"{exp_id}-{i:03d}-{p['mode']}-{p['scenario']}-{p['load_model'][0]}{p['level']:g}-r{p['repetition']}"
    return plan


def free_run_id(exp_dir: Path, base: str) -> str:
    """`base`, or `base-a2`, `base-a3`... if an earlier attempt (an interrupted run) already used it."""
    conn = dbconn()
    for k in range(1, 100):
        rid = base if k == 1 else f"{base}-a{k}"
        with conn.cursor() as c:
            c.execute("SELECT 1 FROM exp_run WHERE run_id = %s", (rid,))
            taken = c.fetchone() is not None
        if not taken and not (exp_dir / "runs" / rid).exists():
            return rid
    raise RuntimeError(f"no free run id for {base}")


def is_complete(exp_dir: Path, base: str) -> bool:
    """A run is complete when it wrote its summary.json (what analyze.aggregate reads), under its id or a retry's."""
    return any((d / "summary.json").exists() for d in [exp_dir / "runs" / base, *(exp_dir / "runs").glob(f"{base}-a*")])


def execute(cfg: dict, exp_id: str, exp_dir: Path, todo: list[tuple[int, dict]], total: int) -> None:
    for i, spec in todo:
        log(f"run {i}/{total}")
        try:
            run_one(cfg, exp_id, exp_dir, spec)
        except Exception as e:   # noqa: BLE001 - record and continue with the next run
            log(f"  run failed: {e}")
            with dbconn().cursor() as c:
                c.execute("UPDATE exp_run SET status = 'failed', finished_at = NOW(6) WHERE run_id = %s", (spec["run_id"],))
                c.execute("INSERT INTO exp_event (run_id, kind, detail) VALUES (%s, 'run_failed', %s)", (spec["run_id"], str(e)[:2000]))
        time.sleep(cfg.get("cooldown_s", 10))
    analyze.aggregate(exp_dir)
    log(f"done: {exp_dir}")


def resume(exp_id: str) -> None:
    """Continue an interrupted experiment with its stored configuration and plan (same order, same seeds).
    Complete runs are skipped. An interrupted run is kept, marked failed (event run_interrupted), and run again
    under a new id (<run_id>-a2): nothing is deleted."""
    exp_dir = RESULTS / exp_id
    if not (exp_dir / "plan.json").exists():
        raise SystemExit(f"{exp_dir}/plan.json not found: nothing to resume")
    cfg = json.loads((exp_dir / "environment.json").read_text())["config"]
    plan = json.loads((exp_dir / "plan.json").read_text())
    setup()
    with dbconn().cursor() as c:
        c.execute("""SELECT run_id, status FROM exp_run WHERE experiment_id = %s AND status IN ('seeding','running','draining')""", (exp_id,))
        for r in c.fetchall():
            c.execute("UPDATE exp_run SET status = 'failed', finished_at = COALESCE(finished_at, NOW(6)) WHERE run_id = %s", (r["run_id"],))
            c.execute("INSERT INTO exp_event (run_id, kind, detail) VALUES (%s, 'run_interrupted', %s)",
                      (r["run_id"], f"found in status {r['status']} when the experiment was resumed"))
            log(f"interrupted run marked failed: {r['run_id']} (was {r['status']})")
    stamp = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
    (exp_dir / f"environment-resume-{stamp}.json").write_text(json.dumps(environment(cfg, exp_id, plan), indent=2, default=str))
    if cfg.get("verify") and not (exp_dir / "verification.json").exists():
        verify(cfg, exp_id, exp_dir)
    todo = [(i, {**spec, "run_id": free_run_id(exp_dir, spec["run_id"])})
            for i, spec in enumerate(plan, 1) if not is_complete(exp_dir, spec["run_id"])]
    log(f"resuming experiment {exp_id}: {len(plan) - len(todo)}/{len(plan)} runs complete, {len(todo)} to go")
    execute(cfg, exp_id, exp_dir, todo, len(plan))


def run(cfg_path: str, exp_id: str | None) -> None:
    cfg = yaml.safe_load(Path(cfg_path).read_text())
    exp_id = exp_id or f"{cfg.get('name', 'exp')}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
    exp_dir = RESULTS / exp_id
    if (exp_dir / "plan.json").exists():
        raise SystemExit(f"experiment {exp_id} already exists: continue it with `./run.sh resume {exp_id}`")
    exp_dir.mkdir(parents=True, exist_ok=True)
    setup()
    plan = build_plan(cfg, exp_id)
    env = environment(cfg, exp_id, plan)
    (exp_dir / "environment.json").write_text(json.dumps(env, indent=2, default=str))
    (exp_dir / "plan.json").write_text(json.dumps(plan, indent=2))
    with dbconn().cursor() as c:
        c.execute("REPLACE INTO exp_environment (experiment_id, info) VALUES (%s, %s)", (exp_id, json.dumps(env, default=str)))
    log(f"experiment {exp_id}: {len(plan)} runs (shuffled), results in {exp_dir}")
    if cfg.get("verify"):
        verify(cfg, exp_id, exp_dir)
    execute(cfg, exp_id, exp_dir, list(enumerate(plan, 1)), len(plan))


def check() -> None:
    """Checks every connection the experiment needs and prints what it sees (nothing is changed)."""
    ok = True

    def line(name, good, detail):
        nonlocal ok
        ok = ok and good
        print(f"  [{'ok' if good else 'FAIL'}] {name}: {detail}", flush=True)

    print(f"mode: {'bench on another machine (remote stack)' if STACK_REMOTE else 'bench next to the stack'}; target {TARGET}")
    try:
        h = httpx.get(f"{TARGET}/health.php", timeout=10).json()
        line("app", bool(h.get("ok")), f"php {h.get('php')}, apache workers {h.get('apache_max_workers')}, checks {h.get('checks')}")
    except Exception as e:   # noqa: BLE001
        line("app", False, str(e))
    try:
        with dbconn().cursor() as c:
            c.execute("SELECT VERSION() v, (SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'TEST_DB' AND TABLE_NAME LIKE 'exp\\_%%') n")
            r = c.fetchone()
        line("database", True, f"MariaDB {r['v']}, {r['n']} exp_* tables in TEST_DB")
    except Exception as e:   # noqa: BLE001
        line("database", False, str(e))
    try:
        r = rconn()
        line("redis", bool(r.ping()), f"{int(dict(r.pubsub_numsub(CHANNEL)).get(CHANNEL, 0))} subscribers listening")
    except Exception as e:   # noqa: BLE001
        line("redis", False, str(e))
    try:
        dk = docker.from_env()
        info = dk.info()
        cts = dk.containers.list(all=True, filters={"label": f"com.docker.compose.project={PROJECT}"})
        states = ", ".join(sorted(f"{c.labels.get('com.docker.compose.service')}={c.status}" for c in cts))
        line("docker", bool(cts), f"{info.get('Name')}: {info.get('NCPU')} CPUs, {info.get('MemTotal', 0) / 2**30:.1f} GiB; {states or 'no stack containers'}")
        if STACK_REMOTE:
            px = Sampler("check", Path("/tmp"), 1).proc_reader(remote=True)()
            line("server /proc (hostmon)", "cpu" in px.get("stat", ""), f"load {px.get('loadavg', '').split()[:3]}")
    except Exception as e:   # noqa: BLE001
        line("docker", False, str(e))
    c = measure_clock()
    line("clock", "error" not in c, f"database - bench = {c.get('db_minus_bench_ms')} ms, db round trip {c.get('db_rtt_ms')} ms, "
                                     f"http round trip median {c.get('http_rtt_ms_median')} ms")
    print("all checks passed" if ok else "some checks failed", flush=True)
    if not ok:
        raise SystemExit(1)


def main() -> None:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("setup")
    sub.add_parser("check")
    r = sub.add_parser("run")
    r.add_argument("--config", required=True)
    r.add_argument("--experiment-id")
    sub.add_parser("resume").add_argument("experiment_id")
    a = sub.add_parser("analyze")
    a.add_argument("dir")
    args = p.parse_args()
    if args.cmd == "setup":
        setup()
    elif args.cmd == "check":
        check()
    elif args.cmd == "run":
        run(args.config, args.experiment_id)
    elif args.cmd == "resume":
        resume(args.experiment_id)
    else:
        analyze.aggregate(Path(args.dir))


if __name__ == "__main__":
    main()
