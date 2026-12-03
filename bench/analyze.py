"""Per-run metrics and the summary over repetitions.

summarize_run(): one run -> summary.json, from the load generator's request log (client side), the
database (what was stored and what downstream work completed, on the database clock) and the samplers
(backlog, subscribers, container CPU/memory).

aggregate(): all runs of an experiment -> runs.csv (one row per run) and summary_by_condition.csv / summary_by_condition.md (per
condition: mean, standard deviation and 95 % confidence interval ACROSS RUNS; requests inside a run are
never treated as replicates).

    python analyze.py /results/<experiment_id>          # re-aggregate an experiment
"""
from __future__ import annotations

import csv
import json
import math
import statistics as st
import sys
from collections import defaultdict
from pathlib import Path

# Two-sided 95 % t critical values by degrees of freedom (1..30); beyond 30 the normal value.
T95 = [12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228, 2.201, 2.179, 2.160, 2.145, 2.131,
       2.120, 2.110, 2.101, 2.093, 2.086, 2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042]


def pct(vals: list[float], q: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    k = (len(s) - 1) * q
    lo, hi = math.floor(k), math.ceil(k)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def dist(vals: list[float]) -> dict:
    return {"n": len(vals), "mean": st.fmean(vals) if vals else None, "p50": pct(vals, .5), "p95": pct(vals, .95),
            "p99": pct(vals, .99), "max": max(vals) if vals else None}


def read_csv(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def summarize_run(conn, run: dict, run_dir: Path) -> dict:
    run_id = run["run_id"]
    reqs = read_csv(run_dir / "requests.csv")
    meas = [r for r in reqs if r["warmup"] == "0"]
    ok = [r for r in meas if r["status"] == "200"]
    start = min(float(r["start_s"]) for r in reqs) if reqs else 0.0
    end = max(float(r["end_s"]) for r in reqs) if reqs else 0.0
    # measured window: from the first measured request's start to the last measured answer
    m_start = min((float(r["start_s"]) for r in meas), default=0.0)
    m_end = max((float(r["end_s"]) for r in meas), default=0.0)
    m_dur = max(1e-9, m_end - m_start)
    lat = [float(r["latency_ms"]) for r in ok]
    answered = [r for r in meas if r["status"] != "0"]
    # Acknowledgment latency on three stated bases; each records how many requests it includes and excludes.
    ack_bases = {
        "http200_only": {**dist(lat), "included": len(ok), "excluded": len(meas) - len(ok),
                         "rule": "HTTP 200 only; non-200 answers and requests without an answer are excluded"},
        "all_answered": {**dist([float(r["latency_ms"]) for r in answered]), "included": len(answered),
                         "excluded": len(meas) - len(answered),
                         "rule": "every request that got an HTTP answer (any status); requests without an answer are excluded"},
        "all_attempts": {**dist([float(r["latency_ms"]) for r in meas]), "included": len(meas), "excluded": 0,
                         "rule": "every measured request; a timeout or connection error counts with the time until the error"},
    }
    lateness = [float(r["start_s"]) - float(r["scheduled_s"]) for r in meas] if run["load_model"] == "open" else []
    inflight = [int(r["inflight_at_start"]) for r in meas]
    warm = int(run["warmup"])

    with conn.cursor() as c:
        c.execute("""SELECT COUNT(*) n, SUM(seq >= %s) n_meas FROM exp_observation WHERE run_id = %s AND is_seed = 0""", (warm, run_id))
        persisted = c.fetchone()
        c.execute("""SELECT out_.path, COUNT(*) n, SUM(out_.duplicate_attempts) dup
                       FROM exp_chart_output out_ JOIN exp_observation o ON o.id = out_.observation_id
                      WHERE out_.run_id = %s AND o.seq >= %s GROUP BY out_.path""", (run_id, warm))
        by_path = {r["path"]: {"n": int(r["n"]), "duplicates": int(r["dup"] or 0)} for r in c.fetchall()}
        c.execute("""SELECT TIMESTAMPDIFF(MICROSECOND, o.client_sent_at, out_.completed_at) / 1000 AS e2e_ms,
                            TIMESTAMPDIFF(MICROSECOND, o.received_at, out_.completed_at) / 1000 AS lag_ms,
                            out_.path, UNIX_TIMESTAMP(out_.completed_at) AS done_s, UNIX_TIMESTAMP(o.client_sent_at) AS sent_s
                       FROM exp_chart_output out_ JOIN exp_observation o ON o.id = out_.observation_id
                      WHERE out_.run_id = %s AND o.seq >= %s""", (run_id, warm))
        outs = c.fetchall()
        c.execute("""SELECT kind, COUNT(*) n FROM exp_event WHERE run_id = %s GROUP BY kind""", (run_id,))
        events = {r["kind"]: int(r["n"]) for r in c.fetchall()}
        c.execute("""SELECT COUNT(*) n FROM exp_observation o LEFT JOIN exp_chart_output out_ ON out_.observation_id = o.id
                      WHERE o.run_id = %s AND o.is_seed = 0 AND o.seq >= %s AND out_.observation_id IS NULL""", (run_id, warm))
        missing = int(c.fetchone()["n"])
        c.execute("""SELECT COUNT(*) n FROM exp_event e JOIN exp_chart_output out_ ON out_.observation_id = e.observation_id
                       JOIN exp_observation o ON o.id = e.observation_id
                      WHERE e.run_id = %s AND e.kind = 'fault_publish_skipped' AND o.seq >= %s""", (run_id, warm))
        faults_recovered = int(c.fetchone()["n"])
        c.execute("""SELECT UNIX_TIMESTAMP(started_at) s, UNIX_TIMESTAMP(load_ended_at) l FROM exp_run WHERE run_id = %s""", (run_id,))
        rr = c.fetchone()

    completed = sum(v["n"] for v in by_path.values())
    # Completion latency mixes the bench's send time and the database's completion time. When the bench runs on
    # another machine, the measured clock offset (database minus bench, clock.json) is subtracted.
    clock = json.loads((run_dir / "clock.json").read_text()) if (run_dir / "clock.json").exists() else {}
    offset = float(clock.get("db_minus_bench_ms") or 0.0)
    e2e_raw = [float(o["e2e_ms"]) for o in outs]
    e2e = [v - offset for v in e2e_raw]
    lag = [float(o["lag_ms"]) for o in outs]
    rec_lag = [float(o["lag_ms"]) for o in outs if o["path"] == "recovery"]
    done = sorted(float(o["done_s"]) for o in outs)
    sent = [float(o["sent_s"]) for o in outs]
    proc_window = (done[-1] - min(sent)) if done else None
    load_end = float(rr["l"]) if rr and rr["l"] is not None else None

    samples = read_csv(run_dir / "samples.csv")
    during = [s for s in samples if load_end is None or float(s["t_epoch"]) <= load_end]
    backlog = [int(s["backlog"]) for s in during]
    slope = None
    if len(during) >= 3:   # backlog growth while load is applied (records/s): > 0 means not keeping pace
        xs = [float(s["t_epoch"]) for s in during]
        mx, my = st.fmean(xs), st.fmean(backlog)
        den = sum((x - mx) ** 2 for x in xs)
        slope = sum((x - mx) * (y - my) for x, y in zip(xs, backlog)) / den if den else None
    numsub = [int(s["subscribers"]) for s in during if s["subscribers"] not in ("", None)]

    # Every sampled resource metric: mean, max and last value per (source, metric) during the run.
    with conn.cursor() as c:
        c.execute("""SELECT source, metric, AVG(value) mean_, MAX(value) max_, MIN(value) min_, COUNT(*) n
                       FROM exp_resource_sample WHERE run_id = %s GROUP BY source, metric""", (run_id,))
        resource_rows = c.fetchall()
    resources_all = {f"{r['source']}|{r['metric']}": {"mean": r["mean_"], "min": r["min_"], "max": r["max_"], "n": int(r["n"])} for r in resource_rows}
    res: dict[str, dict] = defaultdict(dict)
    for r in resource_rows:   # per service (replicas summed per sample would need the raw rows; mean/max per replica here)
        if r["source"].startswith("container:"):
            svc = r["source"].split(":", 1)[1].split("#")[0]
            if r["metric"] == "cpu_pct":
                res[svc]["cpu_pct_mean"] = max(res[svc].get("cpu_pct_mean", 0.0), float(r["mean_"] or 0))
                res[svc]["cpu_pct_max"] = max(res[svc].get("cpu_pct_max", 0.0), float(r["max_"] or 0))
            elif r["metric"] == "mem_mb":
                res[svc]["mem_mb_max"] = max(res[svc].get("mem_mb_max", 0.0), float(r["max_"] or 0))

    n_att = len(meas)
    s = {
        "run_id": run_id, "mode": run["mode"], "scenario": run["scenario"], "load_model": run["load_model"],
        "level": float(run["level"]), "repetition": int(run["repetition"]), "subscribers_configured": int(run["subscribers"]),
        "requests_attempted": n_att, "requests_http200": len(ok),
        "requests_failed_http": sum(1 for r in meas if r["status"] not in ("200", "0")),
        "requests_transport_errors": sum(1 for r in meas if r["status"] == "0"),
        "async_published": sum(1 for r in ok if r["published"] == "1") if run["mode"] == "async" else None,
        "persisted_records": int(persisted["n_meas"] or 0),
        "completed_outputs": completed, "outputs_by_path": by_path, "missing_outputs_at_end": missing,
        "duplicate_completions": sum(v["duplicates"] for v in by_path.values()),
        "faults_injected": sum(1 for r in meas if r["fault_skip_publish"] == "1"), "faults_recovered": faults_recovered,
        "events": events,   # all events of the run, warm-up included
        "throughput_attempted_rps": n_att / m_dur,
        "throughput_ack_rps": len(ok) / m_dur,
        "throughput_completed_rps": (completed / proc_window) if proc_window else None,
        "ack_latency_ms": ack_bases["http200_only"],
        "ack_latency_bases": ack_bases,
        "statistics_basis": {
            "ack_latency_ms": "HTTP 200 only (see ack_latency_bases for all answered / all attempts)",
            "completion_latency_ms": "observations with a completed chart output; uncompleted ones are counted in missing_outputs_at_end; "
                                     "the database-minus-bench clock offset measured at the start of the run (clock.json) is subtracted",
            "throughput_attempted_rps": "all measured requests / measured window",
            "throughput_ack_rps": "HTTP 200 / measured window",
            "throughput_completed_rps": "completed chart outputs / (last completion - first send)",
            "warmup": f"first {warm} requests stored but excluded from every statistic",
        },
        "completion_latency_ms": dist(e2e),          # client send -> chart stored (clock offset removed)
        "completion_latency_raw_ms": dist(e2e_raw),  # without the clock correction
        "clock": clock,
        "processing_lag_ms": dist(lag),              # record stored -> chart stored
        "recovery_lag_ms": dist(rec_lag),
        "drain_s": (done[-1] - load_end) if done and load_end else None,   # after the last answer, until the last chart
        "backlog_max_during_load": max(backlog) if backlog else None,
        "backlog_slope_rps": slope,
        "subscribers_seen_min": min(numsub) if numsub else None, "subscribers_seen_max": max(numsub) if numsub else None,
        "effective_concurrency_mean": st.fmean(inflight) if inflight else None,
        "effective_concurrency_max": max(inflight) if inflight else None,
        "littles_law_concurrency": (len(ok) / m_dur) * (st.fmean(lat) / 1000) if lat else None,
        "schedule_lateness_s": dist(lateness) if lateness else None,
        "load_duration_s": end - start, "resources": dict(res), "resources_all": resources_all,
    }
    (run_dir / "summary.json").write_text(json.dumps(s, indent=2, default=str))
    with conn.cursor() as c:
        c.execute("REPLACE INTO exp_run_summary (run_id, summary) VALUES (%s, %s)", (run_id, json.dumps(s, default=str)))
    conn.commit()
    return s


# ---- across runs -----------------------------------------------------------------------------------------------

COLUMNS = [  # (label, getter) for runs.csv and the per-condition table
    ("attempted_rps", lambda s: s["throughput_attempted_rps"]),
    ("ack_rps", lambda s: s["throughput_ack_rps"]),
    ("completed_rps", lambda s: s["throughput_completed_rps"]),
    ("ack_p50_ms", lambda s: s["ack_latency_ms"]["p50"]),
    ("ack_p95_ms", lambda s: s["ack_latency_ms"]["p95"]),
    ("ack_mean_ms", lambda s: s["ack_latency_ms"]["mean"]),
    ("ack_all_attempts_p95_ms", lambda s: s["ack_latency_bases"]["all_attempts"]["p95"]),
    ("ack_excluded_n", lambda s: s["ack_latency_bases"]["http200_only"]["excluded"]),
    ("completion_p50_ms", lambda s: s["completion_latency_ms"]["p50"]),
    ("completion_p95_ms", lambda s: s["completion_latency_ms"]["p95"]),
    ("lag_p95_ms", lambda s: s["processing_lag_ms"]["p95"]),
    ("lag_max_ms", lambda s: s["processing_lag_ms"]["max"]),
    ("http200", lambda s: s["requests_http200"]),
    ("persisted", lambda s: s["persisted_records"]),
    ("completed", lambda s: s["completed_outputs"]),
    ("missing_at_end", lambda s: s["missing_outputs_at_end"]),
    ("recovered", lambda s: s["outputs_by_path"].get("recovery", {}).get("n", 0)),
    ("duplicates", lambda s: s["duplicate_completions"]),
    ("http_failures", lambda s: s["requests_failed_http"] + s["requests_transport_errors"]),
    ("faults_injected", lambda s: s["faults_injected"]),
    ("faults_recovered", lambda s: s["faults_recovered"]),
    ("events_to_no_subscriber", lambda s: s["events"].get("publish_no_subscriber", 0)),
    ("backlog_max", lambda s: s["backlog_max_during_load"]),
    ("backlog_slope_rps", lambda s: s["backlog_slope_rps"]),
    ("drain_s", lambda s: s["drain_s"]),
    ("eff_concurrency", lambda s: s["effective_concurrency_mean"]),
    ("subs_min", lambda s: s["subscribers_seen_min"]),
    ("app_cpu_mean_pct", lambda s: s["resources"].get("app", {}).get("cpu_pct_mean")),
    ("app_mem_max_mb", lambda s: s["resources"].get("app", {}).get("mem_mb_max")),
    ("db_mem_max_mb", lambda s: s["resources"].get("db", {}).get("mem_mb_max")),
    ("host_cpu_mean_pct", lambda s: (s["resources_all"].get("host|cpu_pct") or {}).get("mean")),
    ("host_load1_max", lambda s: (s["resources_all"].get("host|load1") or {}).get("max")),
    ("apache_busy_max", lambda s: (s["resources_all"].get("apache|busy_workers") or {}).get("max")),
    ("db_threads_running_max", lambda s: (s["resources_all"].get("mariadb|Threads_running") or {}).get("max")),
    ("db_cpu_mean_pct", lambda s: s["resources"].get("db", {}).get("cpu_pct_mean")),
    ("sub_cpu_mean_pct", lambda s: s["resources"].get("subscriber", {}).get("cpu_pct_mean")),
    ("bench_cpu_mean_pct", lambda s: s["resources"].get("bench", {}).get("cpu_pct_mean")),
]
SUMMARY_COLUMNS = ["attempted_rps", "ack_rps", "completed_rps", "ack_p50_ms", "ack_p95_ms", "ack_excluded_n", "ack_all_attempts_p95_ms", "completion_p50_ms", "completion_p95_ms",
          "lag_p95_ms", "http200", "persisted", "completed", "missing_at_end", "recovered", "duplicates", "faults_injected",
          "faults_recovered", "events_to_no_subscriber", "backlog_slope_rps", "eff_concurrency", "subs_min"]


def ci(vals: list[float]) -> tuple[float | None, float | None, float | None]:
    vals = [v for v in vals if v is not None]
    if not vals:
        return None, None, None
    m = st.fmean(vals)
    if len(vals) < 2:
        return m, None, None
    sd = st.stdev(vals)
    t = T95[len(vals) - 2] if len(vals) - 1 <= 30 else 1.96
    return m, sd, t * sd / math.sqrt(len(vals))


def num(v, nd=1) -> str:
    return "" if v is None else (f"{v:.{nd}f}" if isinstance(v, float) else str(v))


def aggregate(exp_dir: Path) -> None:
    sums = [json.loads(p.read_text()) for p in sorted(exp_dir.glob("runs/*/summary.json"))]
    sums = [s for s in sums if s["scenario"] != "verify"]
    if not sums:
        print("no run summaries yet")
        return
    with open(exp_dir / "runs.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["run_id", "mode", "scenario", "load_model", "level", "repetition"] + [c for c, _ in COLUMNS])
        for s in sums:
            w.writerow([s["run_id"], s["mode"], s["scenario"], s["load_model"], s["level"], s["repetition"]] + [num(g(s), 3) for _, g in COLUMNS])

    groups: dict[tuple, list] = defaultdict(list)
    for s in sums:
        groups[(s["scenario"], s["load_model"], s["level"], s["mode"])].append(s)
    getters = dict(COLUMNS)
    with open(exp_dir / "summary_by_condition.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["scenario", "load_model", "level", "mode", "runs"] + [f"{c}_{x}" for c, _ in COLUMNS for x in ("mean", "sd", "ci95")])
        for k in sorted(groups):
            row = list(k) + [len(groups[k])]
            for c, g in COLUMNS:
                row += [num(x, 3) for x in ci([g(s) for s in groups[k]])]
            w.writerow(row)

    lines = ["# Results by condition: mean ± 95 % CI across runs", "",
             "Each cell summarises independent runs (repetitions) of one condition; requests within a run are not treated as replicates.",
             "Acknowledgment latencies (ack_*) include HTTP 200 responses only; ack_excluded_n is the number of measured requests left out",
             "(non-200 or no answer); ack_all_attempts_p95_ms includes every attempt. Warm-up requests are excluded from all statistics.",
             "Completion latency is client send -> chart stored, over completed outputs; missing_at_end counts what never completed.", ""]
    for scen in sorted({k[0] for k in groups}):
        lines += [f"## Scenario: {scen}", "", "| load | level | mode | runs | " + " | ".join(SUMMARY_COLUMNS) + " |",
                  "|" + "---|" * (4 + len(SUMMARY_COLUMNS))]
        for k in sorted(k for k in groups if k[0] == scen):
            cells = []
            for c in SUMMARY_COLUMNS:
                m, _, h = ci([getters[c](s) for s in groups[k]])
                cells.append("" if m is None else (f"{m:.1f} ± {h:.1f}" if h is not None else f"{m:.1f}"))
            lines.append(f"| {k[1]} | {k[2]:g} | {k[3]} | {len(groups[k])} | " + " | ".join(cells) + " |")
        lines.append("")
    (exp_dir / "summary_by_condition.md").write_text("\n".join(lines))
    print(f"wrote {exp_dir/'runs.csv'}, {exp_dir/'summary_by_condition.csv'}, {exp_dir/'summary_by_condition.md'}")


if __name__ == "__main__":
    aggregate(Path(sys.argv[1]))
