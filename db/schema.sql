-- Decoupled-ingestion experiment: tables in the TEST_DB schema.
-- Idempotent: every statement only creates what is missing, nothing is dropped or emptied, so all
-- records of earlier runs are kept (each row carries its run_id). Applied by the MariaDB container on
-- first start and again by `./run.sh setup` (which also checks the columns), so the same file works
-- against an existing MariaDB such as the VPS's TEST_DB.

CREATE DATABASE IF NOT EXISTS TEST_DB CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE TEST_DB;

-- One row per experimental run (one condition x one repetition).
CREATE TABLE IF NOT EXISTS exp_run (
  run_id          VARCHAR(80)  NOT NULL PRIMARY KEY,
  experiment_id   VARCHAR(40)  NOT NULL,
  mode            ENUM('sync','async') NOT NULL,           -- tightly coupled / loosely coupled
  scenario        VARCHAR(40)  NOT NULL,                   -- baseline | publish_skip | subscriber_outage | verify
  load_model      ENUM('closed','open') NOT NULL,          -- fixed concurrency / fixed arrival rate
  level           DOUBLE       NOT NULL,                   -- concurrency (closed) or requests per second (open)
  repetition      INT          NOT NULL,
  n_requests      INT          NOT NULL,                   -- measured requests (after warm-up)
  warmup          INT          NOT NULL,                   -- warm-up requests (stored, excluded from statistics)
  subscribers     INT          NOT NULL,                   -- subscriber processes running at the start
  status          ENUM('seeding','running','draining','done','failed') NOT NULL,
  started_at      DATETIME(6)  NULL,
  load_ended_at   DATETIME(6)  NULL,
  finished_at     DATETIME(6)  NULL,
  config          LONGTEXT     NULL,                       -- JSON: full run configuration
  KEY (experiment_id),
  KEY (status, mode)
) ENGINE=InnoDB;

-- Every stored observation: seed history (is_seed = 1, the chart window) and ingested requests.
CREATE TABLE IF NOT EXISTS exp_observation (
  id              BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  run_id          VARCHAR(80)  NOT NULL,
  device_id       VARCHAR(40)  NOT NULL,
  seq             INT          NULL,                       -- request number within the run (NULL for seed rows)
  is_seed         TINYINT      NOT NULL DEFAULT 0,
  observed_at     DATETIME(6)  NOT NULL,                   -- the sensor's timestamp
  payload         LONGTEXT     NOT NULL,                   -- JSON: the readings
  client_sent_at  DATETIME(6)  NULL,                       -- load generator's send time
  received_at     DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),  -- persisted (database clock)
  KEY obs_run_seed (run_id, is_seed, id),
  KEY obs_window (run_id, device_id, is_seed, observed_at)
) ENGINE=InnoDB;

-- The downstream work: one chart output per ingested observation (idempotent on observation_id).
CREATE TABLE IF NOT EXISTS exp_chart_output (
  observation_id     BIGINT      NOT NULL PRIMARY KEY,
  run_id             VARCHAR(80) NOT NULL,
  path               ENUM('sync','async','recovery') NOT NULL,   -- inline / subscriber / reconciler
  worker             VARCHAR(80) NOT NULL,
  started_at         DATETIME(6) NOT NULL,
  completed_at       DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  points             INT         NOT NULL,
  bytes              INT         NOT NULL,
  series_sha256      CHAR(64)    NOT NULL,                       -- same input -> same hash on every path
  duplicate_attempts INT         NOT NULL DEFAULT 0,             -- extra completions of the same work
  KEY out_run (run_id, completed_at)
) ENGINE=InnoDB;

-- Events: failures, injected faults (ground truth, never read by the reconciler), worker starts/stops,
-- detections and outages.
CREATE TABLE IF NOT EXISTS exp_event (
  id              BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  run_id          VARCHAR(80)  NULL,
  observation_id  BIGINT       NULL,
  kind            VARCHAR(40)  NOT NULL,
  detail          TEXT         NULL,
  at              DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  KEY ev_run (run_id, kind)
) ENGINE=InnoDB;

-- Backlog over time, sampled about once a second during each run.
CREATE TABLE IF NOT EXISTS exp_sample (
  run_id          VARCHAR(80)  NOT NULL,
  t               DATETIME(6)  NOT NULL,
  persisted       INT          NOT NULL,                   -- ingested observations stored so far
  completed       INT          NOT NULL,                   -- chart outputs completed so far
  backlog         INT          NOT NULL,                   -- persisted - completed
  subscribers     INT          NULL,                       -- Redis PUBSUB NUMSUB on the channel
  PRIMARY KEY (run_id, t)
) ENGINE=InnoDB;

-- Every request the load generator sent (copied from requests.csv after each run).
CREATE TABLE IF NOT EXISTS exp_request (
  run_id             VARCHAR(80)  NOT NULL,
  seq                INT          NOT NULL,
  warmup             TINYINT      NOT NULL,
  device_id          VARCHAR(40)  NOT NULL,
  scheduled_s        DOUBLE       NOT NULL,                -- seconds from run start (open model: the schedule)
  start_s            DOUBLE       NOT NULL,
  end_s              DOUBLE       NOT NULL,
  latency_ms         DOUBLE       NOT NULL,                -- acknowledgment latency (until the answer or the error)
  status             INT          NOT NULL,                -- HTTP status; 0 = no answer (timeout, connection error)
  observation_id     BIGINT       NULL,
  published          TINYINT      NULL,                    -- async: event published
  error              VARCHAR(255) NULL,
  inflight_at_start  INT          NOT NULL,                -- effective concurrency seen by this request
  fault_skip_publish TINYINT      NOT NULL,
  PRIMARY KEY (run_id, seq)
) ENGINE=InnoDB;

-- Resource and server metrics sampled during each run (long format: one value per row). Sources:
-- container (docker stats per container), host (/proc), mariadb (SHOW GLOBAL STATUS), redis (INFO),
-- apache (server-status), bench (load generator process).
CREATE TABLE IF NOT EXISTS exp_resource_sample (
  run_id    VARCHAR(80)  NOT NULL,
  t         DATETIME(6)  NOT NULL,
  source    VARCHAR(60)  NOT NULL,                         -- e.g. container:app, host, mariadb, redis, apache
  metric    VARCHAR(80)  NOT NULL,
  value     DOUBLE       NULL,
  KEY rs_run (run_id, source, metric, t)
) ENGINE=InnoDB;

-- The computed summary of each run (also summary.json), and the environment of each experiment.
CREATE TABLE IF NOT EXISTS exp_run_summary (
  run_id     VARCHAR(80)  NOT NULL PRIMARY KEY,
  summary    LONGTEXT     NOT NULL,
  created_at DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS exp_environment (
  experiment_id VARCHAR(40) NOT NULL PRIMARY KEY,
  info          LONGTEXT    NOT NULL,                      -- JSON: host, versions, settings, plan
  created_at    DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;
