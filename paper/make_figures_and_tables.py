"""Figures and tables for the December 2026 ingestion experiment (ACREE round 1 revision).

Reads the stored results of experiment full-20261203T025041 and writes:
  figures/  Fig_A..Fig_D as 300-dpi PNG and vector PDF, and the Figure 9 composite
  tables/   CSV tables used in the report

Run:  python3 make_figures_and_tables.py <results/full-20261203T025041> <output folder> <screenshot folder>
Nothing in the results folder is changed.
"""
import csv, json, sys, glob, os, statistics as st
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from PIL import Image, ImageDraw, ImageFont

RES, OUT, SHOTS = sys.argv[1], sys.argv[2], sys.argv[3]
FIG, TAB = os.path.join(OUT, "figures"), os.path.join(OUT, "tables")
os.makedirs(FIG, exist_ok=True); os.makedirs(TAB, exist_ok=True)

# Palette validated with the dataviz validator (light, all pairs): blue, orange, aqua.
C = {"async": "#257de0", "sync": "#f47230", "recovery": "#00b894"}
M = {"async": "o", "sync": "s"}
NAME = {"async": "Loosely coupled (async)", "sync": "Tightly coupled (sync)"}
INK, INK2, GRID = "#191919", "#666666", "#e3e3e3"
plt.rcParams.update({"font.family": "Arial", "font.size": 8, "axes.edgecolor": INK2, "axes.linewidth": 0.6,
                     "axes.labelcolor": INK, "xtick.color": INK2, "ytick.color": INK2, "text.color": INK,
                     "axes.spines.top": False, "axes.spines.right": False, "legend.frameon": False,
                     "pdf.fonttype": 42, "savefig.dpi": 300})

runs = list(csv.DictReader(open(os.path.join(RES, "runs.csv"))))
for r in runs:
    r["short"] = r["run_id"].replace("full-20261203T025041-", "")
    for k, v in r.items():
        if k not in ("run_id", "mode", "scenario", "load_model", "short"):
            try: r[k] = float(v)
            except (TypeError, ValueError): pass

def summ(run_id):
    return json.load(open(os.path.join(RES, "runs", run_id, "summary.json")))

def save(fig, name):
    fig.savefig(os.path.join(FIG, name + ".png"), bbox_inches="tight")
    fig.savefig(os.path.join(FIG, name + ".pdf"), bbox_inches="tight")
    plt.close(fig)

def med_rng(vals, fmt="{:,.0f}"):
    vals = sorted(v for v in vals if v == v)
    return f"{fmt.format(st.median(vals))} ({fmt.format(vals[0])}–{fmt.format(vals[-1])})"

# ---------------------------------------------------------------- tables
base = [r for r in runs if r["scenario"] == "baseline"]
groups = defaultdict(list)
for r in base: groups[(r["load_model"], int(r["level"]), r["mode"])].append(r)

rows = []
for (lm, lvl, mode), rs in sorted(groups.items(), key=lambda x: (x[0][0] != "open", x[0][1], x[0][2])):
    rows.append({
        "load model": "open (requests/s)" if lm == "open" else "closed (concurrent clients)",
        "level": lvl, "design": NAME[mode], "runs": len(rs),
        "acknowledged/s": med_rng([r["ack_rps"] for r in rs], "{:,.1f}"),
        "completed/s": med_rng([r["completed_rps"] for r in rs], "{:,.1f}"),
        "ack p50 (ms)": med_rng([r["ack_p50_ms"] for r in rs]),
        "ack p95 (ms)": med_rng([r["ack_p95_ms"] for r in rs]),
        "completion p95 (ms)": med_rng([r["completion_p95_ms"] for r in rs]),
        "no answer (of 3,000)": med_rng([r["ack_excluded_n"] for r in rs]),
        "max backlog": med_rng([max(r["backlog_max"], 0) for r in rs]),
        "missing at end (total)": int(sum(r["missing_at_end"] for r in rs)),
        "stored = HTTP 200 (all runs)": all(r["persisted"] == r["http200"] for r in rs),
    })
with open(os.path.join(TAB, "T1_baseline_by_condition_median_range.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)

frows = []
for r in [r for r in runs if r["scenario"] != "baseline"]:
    s = summ(r["run_id"])
    frows.append({"run": r["short"], "scenario": r["scenario"], "load": f"{r['load_model']} {int(r['level'])}",
                  "stored": int(r["persisted"]), "charts built": int(r["completed"]),
                  "built by subscribers": s["outputs_by_path"].get("async", {}).get("n", 0),
                  "built by reconciler": s["outputs_by_path"].get("recovery", {}).get("n", 0),
                  "skipped publishes (measured)": int(r["faults_injected"]),
                  "events reaching no subscriber": int(r["events_to_no_subscriber"]),
                  "missing at end": int(r["missing_at_end"]), "duplicate builds": int(r["duplicates"]),
                  "recovery lag p50 (s)": round(s["recovery_lag_ms"]["p50"] / 1000, 1),
                  "recovery lag max (s)": round(s["recovery_lag_ms"]["max"] / 1000, 1),
                  "ack p95 (ms)": round(r["ack_p95_ms"])})
with open(os.path.join(TAB, "T2_fault_scenarios_per_run.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(frows[0])); w.writeheader(); w.writerows(frows)

# Background load on the shared server: host CPU minus the test containers (8 cores; container 100 = 1 core).
brows = []
for r in runs:
    s = summ(r["run_id"]); ra = s.get("resources_all", {})
    host = ra.get("host|cpu_pct", {}).get("mean")
    cont = sum(v.get("mean", 0) for k, v in ra.items()
               if k.startswith("container:") and k.endswith("|cpu_pct") and "hostmon" not in k)
    if host is not None:
        brows.append({"run": r["short"], "host_cpu_pct": round(host, 1), "test_containers_cores": round(cont / 100, 2),
                      "other_load_pct_of_host": round(host - cont / 8, 1), "host_samples": ra["host|cpu_pct"]["n"]})
with open(os.path.join(TAB, "T3_server_background_load_per_run.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(brows[0])); w.writeheader(); w.writerows(brows)
open_low = [b["other_load_pct_of_host"] for b in brows if "-o10-" in b["run"] or "-o25-" in b["run"]]
print("background load (open 10/25 runs): median %.1f%% range %.1f–%.1f%%" % (st.median(open_low), min(open_low), max(open_low)))

with open(os.path.join(TAB, "T4_all_runs.csv"), "w", newline="") as f:
    keys = [k for k in runs[0] if k != "short"]
    w = csv.DictWriter(f, fieldnames=keys, extrasaction="ignore"); w.writeheader(); w.writerows(runs)

# ---------------------------------------------------------------- figure helpers
def strip(ax, data_key, model, levels, ylog=True, ylabel="", jitter=0.09):
    for i, lvl in enumerate(levels):
        for j, mode in enumerate(("sync", "async")):
            rs = groups[(model, lvl, mode)]
            x0 = i + (-0.17 if mode == "sync" else 0.17)
            ys = [r[data_key] for r in rs]
            xs = [x0 + (k - (len(ys) - 1) / 2) * jitter / 2 for k in range(len(ys))]
            ax.scatter(xs, ys, s=22, marker=M[mode], facecolor=C[mode], edgecolor="white", linewidth=0.6, zorder=3)
            ax.hlines(st.median(ys), x0 - 0.13, x0 + 0.13, color=INK, linewidth=1.2, zorder=4)
    ax.set_xticks(range(len(levels))); ax.set_xticklabels([str(l) for l in levels])
    ax.set_xlim(-0.6, len(levels) - 0.4)
    if ylog: ax.set_yscale("log")
    ax.set_ylabel(ylabel); ax.yaxis.grid(True, color=GRID, linewidth=0.5); ax.set_axisbelow(True)
    ax.tick_params(length=2.5, width=0.6)

legend_h = [Line2D([], [], marker=M[m], linestyle="", markerfacecolor=C[m], markeredgecolor="white", markersize=6,
                   label=NAME[m]) for m in ("sync", "async")] + \
           [Line2D([], [], color=INK, linewidth=1.2, label="Median of the 5 runs")]

def logfmt(ax):
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(
        lambda v, _: f"{v/1000:g} s" if v >= 1000 else f"{v:g} ms"))

# ---------------------------------------------------------------- Fig A: open model
fig, axs = plt.subplots(1, 2, figsize=(7.1, 2.9))
strip(axs[0], "ack_p95_ms", "open", [10, 25, 50, 100], ylabel="95th-percentile acknowledgment latency")
strip(axs[1], "completion_p95_ms", "open", [10, 25, 50, 100], ylabel="95th-percentile completion latency")
for ax, t in zip(axs, ("a", "b")):
    logfmt(ax); ax.set_ylim(50, 100000); ax.set_xlabel("Arrival rate (requests s$^{-1}$)")
    ax.set_title(t, loc="left", fontweight="bold", fontsize=9)
for rid, ax in ((("078", "085"), axs[0]),):
    pass
for r in base:
    if r["short"][:3] in ("078", "085"):
        i = [10, 25, 50, 100].index(int(r["level"]))
        axs[0].annotate(f"run {r['short'][:3]}", (i - 0.17, r["ack_p95_ms"]), xytext=(-34, -2), textcoords="offset points",
                        fontsize=6.5, color=INK2, ha="right", va="center",
                        arrowprops=dict(arrowstyle="-", color=INK2, linewidth=0.5))
fig.legend(handles=legend_h, loc="lower center", ncol=3, bbox_to_anchor=(0.5, -0.06), fontsize=7.5)
fig.tight_layout(rect=(0, 0.06, 1, 1))
save(fig, "Fig_A_open_model_latency")

# ---------------------------------------------------------------- Fig B: closed model throughput
fig, axs = plt.subplots(1, 2, figsize=(7.1, 2.9), sharey=True)
strip(axs[0], "ack_rps", "closed", [10, 50, 100, 200], ylog=False, ylabel="Requests s$^{-1}$")
strip(axs[1], "completed_rps", "closed", [10, 50, 100, 200], ylog=False)
for ax, t, sub in zip(axs, ("a", "b"), ("Acknowledged (HTTP 200)", "Completed (chart stored)")):
    ax.set_xlabel("Concurrent clients"); ax.set_ylim(0, 470)
    ax.set_title(f"{t}   {sub}", loc="left", fontweight="bold", fontsize=9)
    ax.axvspan(1.5, 3.6, color="#f2f2f2", zorder=0)
    ax.text(2.55, 455, "limited by the test path", ha="center", va="top", fontsize=6.5, color=INK2)
fig.legend(handles=legend_h, loc="lower center", ncol=3, bbox_to_anchor=(0.5, -0.06), fontsize=7.5)
fig.tight_layout(rect=(0, 0.06, 1, 1))
save(fig, "Fig_B_closed_model_throughput")

# ---------------------------------------------------------------- Fig C: fault recovery timelines
def series(run_short):
    d = glob.glob(os.path.join(RES, "runs", f"*-{run_short}-*"))[0]
    S = list(csv.DictReader(open(os.path.join(d, "samples.csv"))))
    t0 = float(S[0]["t_epoch"])
    return ([float(s["t_epoch"]) - t0 for s in S], [max(int(s["backlog"]), 0) for s in S],
            [int(s["subscribers"]) if s["subscribers"] not in ("", None) else None for s in S], d)

fig, axs = plt.subplots(1, 2, figsize=(7.1, 2.7))
for ax, rs, title in ((axs[0], "015", "a   Subscribers stopped for 30 s (open model, 25 requests s$^{-1}$)"),
                      (axs[1], "002", "b   5% of publishes skipped (closed model, 50 clients)")):
    t, bl, subs, d = series(rs)
    s = json.load(open(os.path.join(d, "summary.json")))
    ax.plot(t, bl, color=C["async"], linewidth=1.4)
    if rs == "015":
        off = [ti for ti, n in zip(t, subs) if n == 0]
        if off: ax.axvspan(min(off), max(off), color="#f2f2f2", zorder=0)
        ax.text((min(off) + max(off)) / 2, ax.get_ylim()[1] if False else max(bl) * 1.04, "no subscriber listening",
                ha="center", va="bottom", fontsize=6.5, color=INK2)
    rec = s["outputs_by_path"].get("recovery", {}).get("n", 0)
    tot = s["completed_outputs"]
    ax.text(0.98, 0.95, f"{tot - rec:,} charts by subscribers\n{rec:,} by the reconciler\n"
            f"{s['missing_outputs_at_end']} missing, {s['duplicate_completions']} duplicates",
            transform=ax.transAxes, ha="right", va="top", fontsize=6.8, color=INK)
    ax.set_xlabel("Time from start of run (s)"); ax.set_ylabel("Stored observations without a chart")
    ax.set_title(title, loc="left", fontweight="bold", fontsize=8)
    ax.set_ylim(0, max(bl) * 1.18); ax.yaxis.grid(True, color=GRID, linewidth=0.5); ax.set_axisbelow(True)
    ax.tick_params(length=2.5, width=0.6)
fig.tight_layout()
save(fig, "Fig_C_fault_recovery_backlog")

# ---------------------------------------------------------------- Figure 9 composite from the new screenshots
def load(name):
    return Image.open(glob.glob(os.path.join(SHOTS, name))[0]).convert("RGB")
panels = [load("App-Soil-moisture-Screenshot*"), load("App-AI-Insights-with-estimate-label-Screenshot*"),
          load("App-SPADE-Moisture-Report-Screenshot*")]
h = min(p.height for p in panels)
panels = [p.resize((round(p.width * h / p.height), h), Image.LANCZOS) if p.height != h else p for p in panels]
gap, top, side = 60, 110, 30
W = sum(p.width for p in panels) + gap * (len(panels) - 1) + 2 * side
canvas = Image.new("RGB", (W, h + top + 20), "white")
draw = ImageDraw.Draw(canvas)
try: font = ImageFont.truetype("/System/Library/Fonts/Supplemental/Arial Bold.ttf", 64)
except OSError: font = ImageFont.load_default()
x = side
for p, lab in zip(panels, "abc"):
    canvas.paste(p, (x, top)); draw.text((x + 10, 20), lab, fill=INK, font=font); x += p.width + gap
canvas.save(os.path.join(FIG, "Fig_9_SPADE_with_estimate_label.png"), dpi=(300, 300))
canvas.save(os.path.join(FIG, "Fig_9_SPADE_with_estimate_label.tif"), dpi=(300, 300), compression="tiff_lzw")
print("Figure 9 composite:", canvas.size, "px =", round(canvas.size[0] / 300, 2), "in wide at 300 dpi")
print("done")
