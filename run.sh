#!/usr/bin/env bash
# Decoupled-ingestion experiment. Needs Docker with Compose v2. Run from this directory.
#
#   ./run.sh up                 # build and start the stack (MariaDB TEST_DB, Redis, app, subscribers, reconciler)
#   ./run.sh setup              # create / check the exp_* tables in TEST_DB
#   ./run.sh smoke              # quick check of every condition (~5 min, too small for conclusions)
#   ./run.sh full               # the full experiment (config/full.yaml, several hours)
#   ./run.sh run <config.yaml>  # any configuration in ./config
#   ./run.sh resume <experiment_id>    # continue an interrupted experiment: complete runs are skipped
#   ./run.sh analyze <experiment_id>   # rebuild runs.csv / summary_by_condition.* from the stored runs
#   ./run.sh status | logs | down      # down keeps the database volume (all records); `down -v` would delete it
#   ./run.sh check              # connections, server, subscribers, clock offset and round trip
#
# Bench on another machine (stack on the server; README "Running the bench from another machine"):
#   ./run.sh tunnel user@server        # keep open in its own terminal: app, database, Redis, Docker over SSH
#   ./run.sh remote-check | remote-setup | remote-smoke | remote-full
#   ./run.sh remote-run <config.yaml> | remote-resume <experiment_id> | remote-analyze <experiment_id>
set -euo pipefail
cd "$(dirname "$0")"

if [[ ! -f .env && "${1:-}" == remote-* ]]; then
  echo "no .env: copy the server's .env (it holds the database passwords) to this directory first" >&2; exit 1
fi
if [[ ! -f .env ]]; then
  # no `sed -i`: its syntax differs between GNU (Linux) and BSD (macOS) sed
  (umask 077 && sed "s/^DB_PASSWORD=.*/DB_PASSWORD=$(head -c 18 /dev/urandom | base64 | tr -dc A-Za-z0-9)/; s/^DB_ROOT_PASSWORD=.*/DB_ROOT_PASSWORD=$(head -c 18 /dev/urandom | base64 | tr -dc A-Za-z0-9)/" .env.example > .env.tmp)
  mv .env.tmp .env
  echo "created .env with random database passwords"
fi
dc() { docker compose "$@"; }
bench() { dc --profile bench run --rm bench "$@"; }
rbench() { docker compose -f docker-compose.remote-bench.yml run --rm --build bench "$@"; }
env_get() { local v; v=$(sed -n "s/^$1=//p" .env 2>/dev/null | tail -1); echo "${v:-$2}"; }

case "${1:-}" in
  up)      dc up -d --build --wait db redis app && dc up -d --build subscriber reconciler hostmon && dc --profile bench build bench && dc ps ;;
  setup)   bench setup ;;
  smoke)   "$0" up && bench run --config /config/smoke.yaml ;;
  full)    "$0" up && bench run --config /config/full.yaml ;;
  run)     "$0" up && bench run --config "/config/$(basename "${2:?config file in ./config}")" ;;
  resume)  "$0" up && bench resume "$(basename "${2:?experiment id, e.g. full-20261202T131349}")" ;;
  analyze) bench analyze "/results/${2:?experiment id}" ;;
  check)   bench check ;;
  tunnel)
    # One SSH connection forwarding the stack's localhost ports and the server's Docker socket to this machine.
    # TUNNEL_BIND: 127.0.0.1 for Docker Desktop (macOS/Windows); on Linux use the Docker bridge address, e.g. 172.17.0.1.
    b="$(env_get TUNNEL_BIND 127.0.0.1)"
    echo "tunnel to ${2:?user@server} (Ctrl-C to close)"
    exec ssh -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=8 -o TCPKeepAlive=yes \
      -L "$b:$(env_get APP_TUNNEL_PORT 18080):127.0.0.1:$(env_get APP_HOST_PORT 18080)" \
      -L "$b:$(env_get DB_TUNNEL_PORT 13306):127.0.0.1:$(env_get DB_HOST_PORT 13306)" \
      -L "$b:$(env_get REDIS_TUNNEL_PORT 16379):127.0.0.1:$(env_get REDIS_HOST_PORT 16379)" \
      -L "$b:$(env_get DOCKER_TUNNEL_PORT 23750):/var/run/docker.sock" "$2" ;;
  remote-check)   rbench check ;;
  remote-setup)   rbench setup ;;
  remote-smoke)   rbench run --config /config/smoke.yaml ;;
  remote-full)    rbench run --config /config/full.yaml ;;
  remote-run)     rbench run --config "/config/$(basename "${2:?config file in ./config}")" ;;
  remote-resume)  rbench resume "$(basename "${2:?experiment id}")" ;;
  remote-analyze) rbench analyze "/results/${2:?experiment id}" ;;
  status)  dc ps ;;
  logs)    dc logs --tail 100 "${@:2}" ;;
  down)    dc down ;;
  *) sed -n '2,20p' "$0"; exit 2 ;;
esac
