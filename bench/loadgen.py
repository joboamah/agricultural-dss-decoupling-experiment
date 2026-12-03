"""Load generator: sends one run's observations and records every request (no sampling).

Two load models:
- closed: `--concurrency C` clients each send the next request as soon as the previous one is answered
  (requested concurrency C);
- open:   `--rate R` requests per second on a fixed schedule regardless of answers (tests whether the
  system keeps pace with a given ingestion rate); lateness against the schedule is recorded, so
  generator saturation is visible.

Per request (CSV): seq, warm-up flag, device, scheduled/start/end time (s from run start), ack latency,
HTTP status, observation id, whether the event was published (async), transport error, the number of
requests in flight when it started (effective concurrency) and whether a fault was injected.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import random
import sys
import time
from datetime import datetime, timezone

import httpx

import synthetic


def fmt(t: datetime) -> str:
    return t.strftime("%Y-%m-%d %H:%M:%S.%f")


async def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--url", required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--mode", choices=["sync", "async"], required=True)
    p.add_argument("--n", type=int, required=True, help="measured requests")
    p.add_argument("--warmup", type=int, default=0)
    p.add_argument("--concurrency", type=int)
    p.add_argument("--rate", type=float)
    p.add_argument("--max-inflight", type=int, default=2000, help="open model: cap on requests in flight")
    p.add_argument("--devices", type=int, required=True)
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--skip-publish-rate", type=float, default=0.0, help="fault: fraction of async requests told to skip the publish")
    p.add_argument("--timeout", type=float, default=60.0)
    p.add_argument("--out", required=True)
    a = p.parse_args()
    if (a.concurrency is None) == (a.rate is None):
        sys.exit("give exactly one of --concurrency (closed) or --rate (open)")

    devices = synthetic.device_ids(a.devices)
    total = a.warmup + a.n
    endpoint = f"{a.url.rstrip('/')}/ingest_{a.mode}.php"
    fault_rng = random.Random(f"fault:{a.seed}:{a.run_id}")
    faults = {i for i in range(total) if a.mode == "async" and fault_rng.random() < a.skip_publish_rate}
    rows: list[list] = []
    inflight = 0
    t0 = time.perf_counter()
    limits = httpx.Limits(max_connections=a.concurrency or a.max_inflight, max_keepalive_connections=a.concurrency or a.max_inflight)

    async with httpx.AsyncClient(limits=limits, timeout=a.timeout) as client:
        async def one(seq: int, scheduled: float) -> None:
            nonlocal inflight
            device, observed, readings = synthetic.request_observation(a.seed, devices, seq)
            body = {"run_id": a.run_id, "device_id": device, "seq": seq, "observed_at": fmt(observed),
                    "client_sent_at": fmt(datetime.now(timezone.utc)), "readings": readings}
            headers = {"X-Exp-Fault": "skip-publish"} if seq in faults else {}
            inflight += 1
            at_start = inflight
            start = time.perf_counter() - t0
            status, obs_id, published, err = 0, "", "", ""
            try:
                r = await client.post(endpoint, json=body, headers=headers)
                status = r.status_code
                try:
                    j = r.json()
                    obs_id = j.get("id", "")
                    published = "" if a.mode == "sync" else int(bool(j.get("published")))
                except ValueError:
                    err = "non-json response"
            except httpx.HTTPError as e:
                err = f"{type(e).__name__}: {e}"[:200]
            end = time.perf_counter() - t0
            inflight -= 1
            rows.append([seq, int(seq < a.warmup), device, round(scheduled, 6), round(start, 6), round(end, 6),
                         round((end - start) * 1000, 3), status, obs_id, published, err, at_start, int(seq in faults)])

        if a.concurrency:
            counter = iter(range(total))

            async def client_loop() -> None:
                for seq in counter:
                    await one(seq, time.perf_counter() - t0)
            await asyncio.gather(*(client_loop() for _ in range(a.concurrency)))
        else:
            sem = asyncio.Semaphore(a.max_inflight)
            tasks = []

            async def gated(seq: int, scheduled: float) -> None:
                async with sem:
                    await one(seq, scheduled)
            for seq in range(total):
                scheduled = seq / a.rate
                delay = scheduled - (time.perf_counter() - t0)
                if delay > 0:
                    await asyncio.sleep(delay)
                tasks.append(asyncio.create_task(gated(seq, scheduled)))
            await asyncio.gather(*tasks)

    rows.sort(key=lambda r: r[0])
    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["seq", "warmup", "device_id", "scheduled_s", "start_s", "end_s", "latency_ms", "status",
                    "observation_id", "published", "error", "inflight_at_start", "fault_skip_publish"])
        w.writerows(rows)
    ok = sum(1 for r in rows if r[7] == 200)
    print(f"{a.run_id}: {len(rows)} requests, {ok} HTTP 200, {time.perf_counter() - t0:.1f} s", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
