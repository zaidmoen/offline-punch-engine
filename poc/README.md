# Offline punch clock POC (DynamoDB authoritative; custom sync vs PowerSync)

Synthetic data only. Every key is generated at startup; the admin key `local-admin-key-not-a-secret` exists only for
local use. Design: [docs/architecture.md](../docs/architecture.md).

## Layout

| Path | What |
|---|---|
| `backend/punchclock/` | Python API (FastAPI): auth, push/pull sync, DynamoDB store, CDC projector, reconciliation |
| `backend/sql/` | PostgreSQL projection schema, publication and role for PowerSync |
| `backend/tests/` | pytest + Hypothesis (needs DynamoDB Local + PostgreSQL) |
| `e2e/` | Tests over HTTP against the running stack, including PowerSync |
| `powersync/` | Self-hosted PowerSync service config and Sync Streams |
| `android/sync-core/` | Kotlin sync engine (JVM library) + tests |
| `android/powersync-check/` | Official PowerSync Kotlin SDK exercised against the local service (JVM) |
| `android/app/` | Android wiring: framework SQLite, Keystore token store, WorkManager, connectivity |
| `ios/PunchSync/` | Swift package: SQLite outbox, sync engine, iOS adapters (Keychain, BGTask, NWPathMonitor) |
| `ios/PowerSyncOption/` | PowerSync Swift connector sketch. **Not compiled.** |
| `load/` | Load harness, scenario runner, A/B runner, polling-vs-SSE comparison |
| `chaos/` | Real-infrastructure chaos tests (opt-in) |
| `shadow/` | Shadow replay and mismatch report |
| `observability/` | Prometheus scrape config and Grafana dashboard (optional profile) |

## Run

Requires Docker with Compose, plus Python 3.12 for the tests. Host ports default to 18000 (DynamoDB), 15434 (PG),
18080 (API) and 18090 (PowerSync); override them with `*_HOST_PORT` environment variables.

```sh
cd poc
scripts/up.sh --powersync        # DynamoDB Local, PostgreSQL, API, CDC runner, PowerSync; waits for health checks
pip install -r backend/requirements-dev.txt
export AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local AWS_DEFAULT_REGION=us-east-1
scripts/test.sh                  # backend + e2e
scripts/demo.sh                  # curl walk-through: enroll, offline batch, lost-response retry, pull, PowerSync stream
scripts/down.sh                  # stop and delete all data
```

Operations (inside the `api` container or with the same environment):

```sh
docker compose exec api python -m punchclock.cli status            # projection lag per location
docker compose exec api python -m punchclock.cli reconcile --repair
docker compose exec api python -m punchclock.cli backfill
docker compose exec api python -m punchclock.cli reset-checkpoints  # replay the stream from TRIM_HORIZON
```

## Phase II harnesses

```sh
ruff check .                                       # static analysis (backend, tests, harnesses)
CHAOS=1 python -m pytest -s chaos                  # kills / pauses / stops real containers; run on a disposable stack
python shadow/shadow_replay.py --seed 7            # shadow replay on an isolated shadow_* table (simulated reference model)
python load/loadtest.py --scenario devices-50      # one load scenario; see load/loadtest.py for the list
bash load/run_ab.sh                                # controlled A/B of the read-path optimization (restarts the API)
python load/notify_vs_poll.py                      # polling vs Server-Sent Events request volume and freshness
docker compose --profile observability up -d       # optional Prometheus (19090) + Grafana (13000)
curl http://127.0.0.1:18080/metrics                # API metrics; CDC metrics on :19101/metrics
```

Server knobs for experiments (environment, see `compose.yaml`): `BATCH_READS`, `CONTENTION_BASE_MS`,
`CONTENTION_CAP_MS`, `CONTENTION_MAX_ATTEMPTS`, `PUSH_RATE_PER_SECOND`.

## Native clients

The stack must be running. The commands use containers, so no local JDK or Swift toolchain is needed. On Linux, replace
`host.docker.internal` with `127.0.0.1` and add `--network host`.

```sh
# Kotlin engine tests (35, including live API, live SSE and OS-level process kills)
cd poc/android
docker run --rm -v "$PWD":/src -w /src --add-host=host.docker.internal:host-gateway \
  -e API_URL=http://host.docker.internal:18080 gradle:8.10.2-jdk17 gradle --no-daemon :sync-core:test

# Official PowerSync Kotlin SDK against the local PowerSync service
docker run --rm -v "$PWD":/src -w /src --add-host=host.docker.internal:host-gateway \
  -e API_URL=http://host.docker.internal:18080 -e POWERSYNC_URL=http://host.docker.internal:18090 \
  gradle:8.10.2-jdk17 gradle --no-daemon -q :powersync-check:run

# Swift engine tests on Linux
cd ../ios/PunchSync
docker run --rm -v "$PWD":/src:ro --add-host=host.docker.internal:host-gateway \
  -e API_URL=http://host.docker.internal:18080 swift:6.0 \
  bash -c 'apt-get update -qq && apt-get install -y -qq libsqlite3-dev && cp -r /src /w && cd /w && swift test'
```

### Still to verify on real platforms

**Android app** (needs the Android SDK, `ANDROID_HOME`):

1. `gradle :app:assembleDebug :app:lintDebug` builds and lints. This passed locally in a container; CI runs it too.
2. On an emulator: install, point it at `http://10.0.2.2:18080`, enroll, toggle airplane mode, punch, kill the app, and
   restore the network. Confirm that WorkManager uploads and the outbox drains.

**iOS** (needs macOS and Xcode 15+):

1. Open `ios/PunchSync/Package.swift`, then run `swift test` (which compiles the Keychain, BGTask and NWPathMonitor
   adapters).
2. Add the package to an app target. Register the `BGAppRefreshTask` identifier in `Info.plist`. Run on the simulator
   against `http://localhost:18080`, with an ATS exception for local development only.
3. To evaluate the PowerSync Swift option, add the `powersync-swift` package and compile `ios/PowerSyncOption`.
