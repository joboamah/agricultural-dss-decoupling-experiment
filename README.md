# Decoupled ingestion benchmark

A self-contained benchmark that compares two ways of ingesting sensor observations and doing the work that
follows them (here: building a chart):

|                    | Tightly coupled (`sync`)                       | Loosely coupled (`async`)                                                             |
| ------------------ | ---------------------------------------------- | ------------------------------------------------------------------------------------- |
| Endpoint           | `POST /ingest_sync.php`                        | `POST /ingest_async.php`                                                              |
| During the request | store the observation, build its chart, answer | store the observation, publish an event on Redis Pub/Sub, answer                      |
| Chart built by     | the request itself                             | a subscriber process (or the reconciler, if the event was lost)                       |
| HTTP 200 means     | stored and chart built                         | stored; the body says whether the event was published and how many subscribers got it |

Both designs run the same chart builder: `build_chart()` in `app/src/lib.php`. The synchronous endpoint calls it
directly; the subscribers and the reconciler call the same function. Because they share it, the benchmark can
check that both designs produce identical outputs (see _Verification_).

The benchmark measures each stage separately: what was sent, what was acknowledged, what was stored and what
was fully processed, with the time each step took and the resources used. An HTTP 200 on its own is never
counted as successful processing.

## Contents

```
docker-compose.yml     the stack: MariaDB (TEST_DB), Redis, app (Apache + PHP), subscribers, reconciler, hostmon, bench
docker-compose.remote-bench.yml   the bench alone, for running it from another machine
run.sh                 start, run, analyse, stop
.env.example           settings (copied to .env on first use, with random passwords)
db/schema.sql          the exp_* tables (created only if missing; nothing is ever dropped)
app/                   endpoints, shared library (chart builder), subscriber and reconciler workers
bench/                 load generator, synthetic data, orchestrator with samplers, analysis
config/smoke.yaml      a quick check of every condition (~5 minutes)
config/full.yaml       every condition, 5 repetitions each (several hours)
results/               one folder per experiment (created on the first run)
```

## Quick start

Requirements: Docker 24+ with Compose v2, about 4 GB free memory, and at least 30–40 GB free disk space for the
full experiment. Nothing else is installed on the host.

**Disk space.** The database grows with every run, and all records are kept. On macOS and Windows, Docker Desktop
stores it in a disk image on the host (macOS: `~/Library/Containers/com.docker.docker/Data/vms/0/data/Docker.raw`),
which grows until the host disk is full. When that happens, the bench stops with `OSError: [Errno 28] No space
left on device` and Docker Desktop can stop responding. Check before a full run with `df -h .` and
`docker system df`. `docker builder prune` and `docker image prune` free space safely. Never use
`docker compose down -v` for this: it deletes the database volume, and with it every stored run.

If `./run.sh` fails with `permission denied`, the script has lost its execute bit (common after downloading a zip
or copying the files). Restore it once with `chmod +x run.sh`, or run it as `bash run.sh up` instead.

```bash
./run.sh up          # build and start the stack (creates .env with random passwords the first time)
./run.sh smoke       # a short run of every condition; results in results/smoke-<time>/
./run.sh full        # the full experiment
./run.sh run my.yaml # any configuration placed in ./config
./run.sh resume <experiment_id>    # continue an interrupted experiment (see below)
./run.sh analyze <experiment_id>   # recompute the summaries from stored runs
./run.sh status | logs | down      # `down` keeps the database volume, so all records stay
./run.sh check                     # connections, subscribers, clock offset and round trip
```

To run the bench from another machine against a stack on a server, see _Running the bench from another machine_.

If an experiment stops part way (disk full, Docker restarted, machine asleep), continue it with
`./run.sh resume <experiment_id>`, where the ID is the folder name under `results/`, e.g. `full-20261202T131349`.
It reuses the stored configuration and run order, and skips every run that already has a `summary.json`. A run
that was interrupted is kept in the database, marked `failed` with a `run_interrupted` event, and runs again
under a new ID ending in `-a2`. Nothing is deleted. Starting `./run.sh run` with an existing experiment ID is
refused and points you to `resume`.

`./run.sh setup` creates the `exp_*` tables in `TEST_DB` if they are missing and checks that existing ones have
the expected columns. It also runs automatically at the start of each experiment.

## How a run works

An experiment is a set of runs. Each run is one condition (design, scenario, load model, level) and one
repetition. Runs execute in a shuffled order with a fixed seed, so slow changes on the host don't line up with
one condition. For each run the orchestrator:

1. **Seeds the history:** stores 24 hours of synthetic history for every device, which is the chart window.
2. **Checks the workers:** makes sure the subscribers and the reconciler are running, and records how many
   subscribers are listening.
3. **Starts the samplers:** backlog and resource metrics, about once a second.
4. **Starts the scenario's fault,** if it has one.
5. **Runs the load generator** as a separate process, which records every request.
6. **Waits for the work to finish:** until every stored observation has its chart, or the drain timeout passes.
7. **Stores everything** and writes the run's summary.

The first requests of each run are a warm-up. They are stored but left out of all statistics.

### Load models

- **closed** (`level` = concurrency): `level` clients each send the next request as soon as the previous one is
  answered.
- **open** (`level` = requests per second): requests follow a fixed schedule whatever the answers. This shows
  whether a design keeps pace with a given arrival rate. If the generator itself falls behind, the lateness
  against the schedule is recorded.

### Scenarios

| Scenario            | What happens                                                                                                                                               |
| ------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `baseline`          | normal operation                                                                                                                                           |
| `publish_skip`      | for a fixed fraction of async requests the endpoint stores the observation and then skips the publish, as if the process had stopped between the two steps |
| `subscriber_outage` | the subscribers are stopped partway through the load and started again; events published meanwhile reach nobody                                            |
| `verify`            | identical data through both designs, to compare outputs (run once at the start of each experiment)                                                         |

## Behaviour of the asynchronous design

- **Delivery:** Redis Pub/Sub delivers each event at most once, and only to subscribers connected at that moment.
  Events published while no subscriber listens, or dropped when a slow subscriber's output buffer overflows, are
  lost. When a publish reaches nobody, the endpoint records a `publish_no_subscriber` event.
- **Write, then publish:** storing and publishing are separate steps. A failure between them leaves a stored
  observation with no event.
- **Reconciler:** every `RECONCILE_INTERVAL_S` (default 5 s) it looks for stored observations that have no chart
  after `RECONCILE_GRACE_S` (default 30 s) and builds the chart itself (path `recovery`). It works from the stored
  data only. Missed work is therefore completed after roughly grace + interval + build time.
- **One output per observation:** chart outputs are keyed by observation. Subscribers and the reconciler take a
  short Redis claim (`SET NX`, lifetime `CLAIM_TTL_S`) before working, so one worker does each job. Any repeat is
  counted in `duplicate_attempts`.
- **Not guaranteed:** ordering, or completion within a bound while the backlog grows faster than the subscribers
  can work. The open-model runs show where this happens.
- **Late versus lost:** if the backlog grows beyond the grace period, the reconciler also picks up work that was
  only late. That work appears with path `recovery`.

## Verification

At the start of each experiment the same synthetic observations go through both designs. Every chart output's
SHA-256 hash must match between the two (`verification.json`). This shows that both designs do the same work on
the same input.

## Synthetic data

`bench/synthetic.py` generates a field station that reports every 5 minutes. It is deterministic: the same seed
gives the same data on any machine.

- **Soil moisture (9 depths, 10–90 cm):** field capacity is 34 % near the surface and 30 % at depth. It dries
  down by day, and an irrigation every 3–4 days wets the top layers by 6–8 points, less and later with depth.
- **Soil temperature (10 cm):** a daily cycle of 20 ± 5 °C.
- **Air temperature and humidity:** 15–32 °C, with relative humidity moving opposite (30–90 %).
- **Battery:** 3.95–4.15 V, charging by day.
- **Rain:** occasional light showers.

The chart builder reads a device's 24-hour window plus the new reading. For each metric it computes the series, a
moving average, hourly min/mean/max and window statistics, with a z-score of the newest value.

## What is recorded

**Requests** (`requests.csv`, table `exp_request`): one row per request.

- Times: scheduled, start and end.
- Acknowledgment latency and HTTP status (0 means no answer: a timeout or connection error).
- The stored observation's id, whether the event was published, and any error.
- How many requests were in flight when it started, and whether a fault was injected.

**Processing** (tables `exp_observation`, `exp_chart_output`, `exp_event`; database clock):

- Every stored observation, and every chart with its path (`sync`, `async`, `recovery`), worker, start and
  completion time, hash and repeat count.
- Events: injected faults, publishes that reached nobody, detections by the reconciler, errors, worker starts and
  stops, outages.

**Backlog** (`samples.csv`, table `exp_sample`), every second: observations stored, charts completed, the
difference, and subscribers listening.

**Resources** (`resources.csv`, table `exp_resource_sample`), about every 1–2 seconds, one value per row:

| Source                                                               | Metrics                                                                                                                                                                          |
| -------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| every container (app, each subscriber, reconciler, db, redis, bench) | CPU (100 = one core), memory and limit, network totals and rate, block I/O, processes                                                                                            |
| host (`/proc`)                                                       | CPU %, iowait %, load (1 and 5 min), memory used/available, swap, network rate                                                                                                   |
| MariaDB (`SHOW GLOBAL STATUS`)                                       | connections, running threads, queries/inserts/selects and their rates, row-lock waits and time, fsyncs, buffer-pool waits, slow queries, aborted connects, max-connection errors |
| Redis (`INFO`, `CLIENT LIST`)                                        | clients, Pub/Sub clients and their largest output buffer, memory, commands per second, rejected connections, evictions                                                           |
| Apache (`server-status`)                                             | busy and idle workers, requests per second                                                                                                                                       |

One container reading takes about a second. A run shorter than a few seconds can therefore end between samples,
and its CPU figures are not meaningful.

**Environment** (`environment.json`, table `exp_environment`): host (CPUs, memory, kernel), Docker, image
versions, container limits, the app's worker limit, MariaDB and Redis settings, the configuration and the run
plan. Passwords are not stored.

## Results

Each experiment writes to `results/<experiment_id>/`:

| File                            | Content                                                                                           |
| ------------------------------- | ------------------------------------------------------------------------------------------------- |
| `environment.json`, `plan.json` | the environment and the shuffled run order                                                        |
| `verification.json`             | the output comparison between the two designs                                                     |
| `runs/<run_id>/`                | `requests.csv`, `samples.csv`, `resources.csv`, `summary.json`, `loadgen.log`                     |
| `runs.csv`                      | one row per run with its main metrics                                                             |
| `summary_by_condition.csv`      | per condition: mean, standard deviation and 95 % confidence interval of every metric, across runs |
| `summary_by_condition.md`       | the main metrics per condition as a readable table                                                |

All of it is also in `TEST_DB`, and nothing is deleted. Rows carry their `run_id`, and runs belong to an
`experiment_id` (table `exp_run`). Each run's summary is also stored in `exp_run_summary`.

### Metrics in each run's summary

| Metric                                                                                        | Meaning                                                                                                                |
| --------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `requests_attempted`, `requests_http200`, `requests_failed_http`, `requests_transport_errors` | requests sent (after warm-up), answered with 200, answered otherwise, not answered                                     |
| `persisted_records`                                                                           | observations stored                                                                                                    |
| `completed_outputs`, `outputs_by_path`                                                        | charts built, split by sync / async / recovery                                                                         |
| `missing_outputs_at_end`                                                                      | stored observations still without a chart after the drain timeout                                                      |
| `duplicate_completions`                                                                       | repeated chart work                                                                                                    |
| `faults_injected`, `faults_recovered`                                                         | `publish_skip` requests, and how many of them got their chart                                                          |
| `events`                                                                                      | counts of every event kind (for example `publish_no_subscriber`, `reconciler_detected`)                                |
| `throughput_attempted_rps`, `throughput_ack_rps`, `throughput_completed_rps`                  | sent, acknowledged and fully processed per second                                                                      |
| `ack_latency_ms`                                                                              | request start to answer                                                                                                |
| `completion_latency_ms`                                                                       | client send to chart stored                                                                                            |
| `processing_lag_ms`                                                                           | observation stored to chart stored                                                                                     |
| `recovery_lag_ms`                                                                             | the same, for charts built by the reconciler                                                                           |
| `backlog_max_during_load`, `backlog_slope_rps`, `drain_s`                                     | largest backlog, its growth while load is applied (above 0 means falling behind), time to finish after the last answer |
| `subscribers_seen_min` / `_max`                                                               | subscribers listening during the run                                                                                   |
| `effective_concurrency_mean` / `_max`, `littles_law_concurrency`                              | requests actually in flight                                                                                            |
| `schedule_lateness_s`                                                                         | open model: how far the generator fell behind its schedule                                                             |
| `resources`, `resources_all`                                                                  | per service and per metric: mean, minimum and maximum over the run                                                     |

Latency figures are given as the number of values (`n`), mean, p50, p95, p99 and maximum.

### Which requests each statistic includes

Each summary states its basis in `statistics_basis`. Acknowledgment latency is computed three ways, each with the
number of requests included and excluded:

| Basis                                     | Includes                                                      | Excludes                                     |
| ----------------------------------------- | ------------------------------------------------------------- | -------------------------------------------- |
| `http200_only` (default in the summaries) | HTTP 200 answers                                              | other answers and requests without an answer |
| `all_answered`                            | every request with an HTTP answer                             | requests without an answer                   |
| `all_attempts`                            | every request; a timeout counts with the time until the error | nothing                                      |

The condition summary lists `ack_excluded_n`, the requests left out of the default latency, and
`ack_all_attempts_p95_ms` next to the default values. Completion latency covers completed charts only; anything
that never completed is counted in `missing_outputs_at_end`. Warm-up requests are left out of every statistic.

Condition summaries treat each run as one observation. Means and confidence intervals are taken across
repetitions, never across the requests within a run.

## Configuration

**`.env`**, the stack settings, recorded with every experiment:

| Setting                                       | Default       | Meaning                                                                                    |
| --------------------------------------------- | ------------- | ------------------------------------------------------------------------------------------ |
| `APACHE_MAX_WORKERS` / `APACHE_START_WORKERS` | 150 / 20      | Apache worker limit and workers at start                                                   |
| `SUBSCRIBERS`                                 | 2             | subscriber processes                                                                       |
| `CHART_WINDOW`                                | 288           | readings per chart (24 h at 5 minutes); must match `chart_window` in the experiment config |
| `RECONCILE_INTERVAL_S` / `RECONCILE_GRACE_S`  | 5 / 30        | how often the reconciler looks, and how old unprocessed work must be                       |
| `CLAIM_TTL_S`                                 | 60            | lifetime of a work claim                                                                   |
| `APP_HOST_PORT` / `DB_HOST_PORT`              | 18080 / 13306 | host ports, bound to 127.0.0.1                                                             |

**`config/*.yaml`**, the experiment:

| Key                                                                       | Meaning                                                                   |
| ------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `seed`, `devices`, `chart_window`                                         | synthetic data                                                            |
| `n`, `warmup`                                                             | measured and warm-up requests per run (can be set per condition)          |
| `conditions`                                                              | list of `{scenario, load_model, modes, levels, repetitions}`              |
| `publish_skip_rate`                                                       | fraction of requests without a publish in `publish_skip`                  |
| `outage.at_s` / `outage.for_s`                                            | when the subscribers are stopped in `subscriber_outage`, and for how long |
| `verify`                                                                  | size of the output comparison                                             |
| `sample_interval_s`, `request_timeout_s`, `drain_timeout_s`, `cooldown_s` | sampling, request timeout, waiting for work to finish, pause between runs |

## Running the bench from another machine

On one machine the load generator shares CPU with the system under test; the bench container's CPU in
`resources.csv` shows how much. For cleaner measurements, run the stack on a server and the bench on another
machine (for example your computer).

Nothing on the server is opened to the network. The app, the database, Redis and the server's Docker API stay bound
to the server's localhost. One SSH connection from your machine forwards them, and the bench container reaches them
through `host.docker.internal`. The bench uses `docker-compose.remote-bench.yml`, which contains only the bench, so
nothing else starts on your machine.

```
 your machine                                    server
 ┌─────────────────────────┐   SSH tunnel    ┌──────────────────────────────────────────┐
 │ bench container          │ ─────────────▶ │ 127.0.0.1:18080 app      13306 MariaDB    │
 │  (load generator,        │                │ 127.0.0.1:16379 Redis    Docker API        │
 │   samplers, analysis)    │                │ subscribers, reconciler, hostmon           │
 │ results/ (local)         │                │ TEST_DB: every record                      │
 └─────────────────────────┘                └──────────────────────────────────────────┘
```

**On the server** (once, and after every code change):

```bash
./run.sh up        # stack + hostmon; all ports on 127.0.0.1 only
./run.sh check     # everything reachable, subscribers listening
```

**On your machine:**

1. **Same files:** use the same version of this folder as the server.
2. **Copy `.env`:** copy the server's `.env` into this folder. It holds the database passwords, and the bench
   must use the same ones. Keep it private (`chmod 600 .env`).
3. **Open the tunnel** in its own terminal and leave it open for the whole experiment:
   ```bash
   ./run.sh tunnel user@server
   ```
   The SSH user needs access to Docker on the server (root, or a member of the `docker` group). The tunnel
   forwards local ports 18080, 13306, 16379 and 23750 (Docker). If one of them is taken on your machine, change
   `APP_TUNNEL_PORT`, `DB_TUNNEL_PORT`, `REDIS_TUNNEL_PORT` or `DOCKER_TUNNEL_PORT` in `.env`.
4. **Check, then run:**
   ```bash
   ./run.sh remote-check            # app, database, Redis, server Docker and /proc, clock offset, round trip
   ./run.sh remote-smoke            # ~5 minutes
   ./run.sh remote-full             # the full experiment
   ./run.sh remote-resume <experiment_id>   # if it was interrupted (tunnel closed, laptop asleep, ...)
   ./run.sh remote-analyze <experiment_id>
   ```

**Linux:** on Docker Desktop (macOS, Windows), `host.docker.internal` reaches your machine's localhost, so the
default works. On Linux, the bench container reaches the host through the Docker bridge instead. Set
`TUNNEL_BIND=172.17.0.1` in `.env` (the address of `docker0`, see `ip addr show docker0`) before opening the
tunnel.

**What is recorded differently**

- **`host`** is always the server (system under test), read through the `hostmon` container. Your machine is
  recorded as **`bench_host`**. On Docker Desktop that is the Docker VM, not the whole computer.
- **Container metrics:** CPU, memory, network and I/O of the server's containers come from the server's Docker
  daemon through the tunnel. The bench container is local, so its load shows in `bench_host`.
- **Clock and round trip:** before every run, `clock.json` records the clock offset between the database and the
  bench, and the round-trip times to the database and the app. Completion latency (bench send time to database
  completion time) has that offset subtracted; the uncorrected values are in `completion_latency_raw_ms`. Keep both
  clocks synchronised (NTP) anyway.
- **Network path:** acknowledgment latency now includes the network path and the SSH tunnel. That is closer to
  real devices, which also send over a network. Report the round trip from `clock.json` with the results. The
  tunnel carries every request over one SSH connection; at very high request rates it can become the limit, which
  shows as a high `bench_host` CPU and as schedule lateness in the open model.
- **Where results are kept:** results files go to `results/` on your machine. Every record also stays in the
  server's `TEST_DB`.
- `environment.json` sets `stack_remote: true` and `bench_and_stack_same_host: false`, and includes the
  `bench_host` details.

**Security:** the tunnel forwards the server's Docker API, which is equivalent to root access on the server. It
listens only on your machine's localhost (or the Docker bridge on Linux) and only while the tunnel is open. Close it
when the experiment is done.

## Using an existing MariaDB

To write to an existing database (for example a `TEST_DB` schema on another server) instead of the bundled one,
set `DB_HOST`, `DB_PORT`, `DB_USER` and `DB_PASSWORD` in `.env`. The `exp_*` tables are created there if they are
missing. Without `DB_ROOT_PASSWORD`, `TEST_DB` must already exist and the user needs rights on it. All tables use
the `exp_` prefix, so they don't touch other tables in the schema.

## Results reported in the paper

`results/full-20261203T025041/` is the experiment reported in the ACREE paper (86 runs and 2 verification
runs, 3 December 2026, 02:50–20:34 UTC; stack on the server, bench on a separate machine). It is the only
results folder in the repository; other runs are kept locally and in `TEST_DB`. In its `environment*.json`
files the server's host name was replaced by `acree-production-vps`; nothing else was changed. The run
`071-async-baseline-o10-r5` was interrupted (the bench machine's disk filled) and repeated as `-a2`; both
folders are kept, and only `-a2` enters the summaries. `paper/` holds the script for the paper's figures and
tables.

## Limitations

- The chart builder is a fixed synthetic workload, not a production chart service.
- Pub/Sub plus a reconciler gives eventual completion, not guaranteed delivery. A durable log (for example Redis
  Streams with consumer groups, or a transactional outbox) would close the gap between storing and publishing,
  and stop lost events without polling.
- On a single machine, the generator, the app, the workers and the database compete for the same CPU and memory.
