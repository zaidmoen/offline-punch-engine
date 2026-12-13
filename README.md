# Offline Punch Engine

Engineering evaluation of offline-first punch clock sync with **DynamoDB as the source of truth**. It compares AWS
AppSync, PowerSync fed through a PostgreSQL projection, and a custom sync layer, using native Kotlin and Swift clients.
Synthetic data only. No company code, data or credentials.

**Recommendation:** build the custom sync layer on DynamoDB; do not adopt PowerSync for this use case. See
[final recommendation](docs/final-recommendation.md) and the [engineering review](docs/engineering-review.md).

| Document | |
|---|---|
| [Architecture](docs/architecture.md) | Options, system diagram, data model, invariants, SQS decision |
| [Authentication](docs/authentication-flow.md) | Tokens, refresh/revocation, tenant isolation, IdP integration |
| [Synchronization (write path)](docs/synchronization-flow.md) | The 12-step punch lifecycle, retries, duplicates |
| [Client data flow (read path)](docs/client-data-flow.md) | How clients receive data in Option C and Option B |
| [DynamoDB → PowerSync integration](docs/dynamodb-powersync-integration.md) | Streams, projection, checkpoints, replay, reconciliation |
| [Failure scenarios](docs/failure-scenarios.md) | 27 scenarios, each tied to a test |
| [Technology comparison](docs/technology-comparison.md) | A vs B vs C; documented vs verified |
| [Migration strategy](docs/migration-strategy.md) | Shadow, canary, rollback |
| [Testing report](docs/testing-report.md) | Results and raw logs in [docs/test-evidence](docs/test-evidence) |

### Phase II: architecture, reliability and scalability

| Document | |
|---|---|
| [Architecture hardening](docs/architecture-hardening.md) | Audit, before/after, ports and adapters, SOLID with code, design patterns |
| [ADRs 002–007](docs/adr) | Ports and adapters, outbox state machine, event-driven sync, observability, adaptive scheduling, contention |
| [Adaptive and event-driven sync](docs/adaptive-and-event-driven-sync.md) | Strategies, coordinator rules, SSE hints, polling vs SSE measurements |
| [Observability and runbook](docs/observability.md) | Metrics, logs, W3C trace context, troubleshooting |
| [Chaos testing](docs/chaos-testing.md) | Real container kill/pause/stop plus simulated faults |
| [Performance benchmarks](docs/performance-benchmarks.md) | Load harness, scenarios, A/B of the read-path optimization |
| [Shadow synchronization](docs/shadow-sync.md) | Safe replay and mismatch report (simulated reference model) |
| [Security review](docs/security-review.md) | Controls, tests, gaps |
| [Failure recovery](docs/failure-recovery.md) | Error classes, detectors, procedures |
| [Production readiness](docs/production-readiness.md) | What is ready, what is not, and what is next |

Run the POC: see [poc/README.md](poc/README.md) (`poc/scripts/up.sh --powersync && poc/scripts/test.sh`).

Repository history: [`experiments/powersync`](experiments/powersync) is the first PowerSync spike, superseded by `poc/`.
The TypeScript prototype below is kept as [ADR-001](docs/adr/ADR-001-typescript-prototype.md).

---

## TypeScript prototype (ADR-001)

A wall-mounted offline-first attendance tablet prototype using React Native + Expo, SQLite, Fastify and PostgreSQL,
with no AWS AppSync. It predates the DynamoDB evaluation and does not use native clients.

> Development status: implementation committed; dependency installation, CI and emulator/hardware verification must be checked before calling this production-ready. Synthetic data only.

### Local setup

Prerequisites: Node.js 22, pnpm 9, Docker with Compose, Android emulator or compatible Expo development environment.

```sh
corepack enable
pnpm install
docker compose up -d --wait
cp .env.example .env
set -a; . ./.env; set +a
pnpm dev
```

On Windows, set DATABASE_URL, HOST and PORT in PowerShell instead of sourcing .env. The API listens on loopback by default. For emulator connectivity, use HOST=0.0.0.0 on a trusted development network only. Android emulator URL: http://10.0.2.2:3000; iOS simulator: http://localhost:3000. For a physical device, use the development computer's reachable LAN address and configure a secure development tunnel where necessary.

```sh
EXPO_PUBLIC_API_URL=http://10.0.2.2:3000 pnpm tablet
```

Enroll location **demo** with synthetic secret **demo-enrollment**. Employee IDs 100 and 101 exist. Do not expose the demo service to the public internet. If SDK/native dependency versions drift, use Expo's dependency checker before testing on device.

### Verification

```sh
pnpm test
pnpm typecheck
pnpm test:integration
pnpm sim --runs 20
# Longer campaign (requires substantial time):
pnpm sim --runs 10000
```

Integration/simulation tests start disposable PostgreSQL containers; Docker is required. Simulation seed replay: `pnpm sim --runs 1 --seed 42`.

### Demo

1. Enroll while online, clock in employee 100, synchronize.
2. Confirm OPEN version 1.
3. Enable airplane mode, clock out. Confirm the pending observation is separate.
4. Force-stop and reopen the tablet; verify pending event survives.
5. Restore connectivity and press Sync now; verify CLOSED version 2 and empty outbox.
6. See integration and simulation tests for lost HTTP response and duplicate delivery cases.
7. Verify exactly two journal rows for the demo installation via PostgreSQL.

### Architecture

- [ADR and invariants](docs/adr/ADR-001-typescript-prototype.md)
- [Sequence diagram and FSM](docs/adr/ADR-001-sequence.md)

`packages/shared` contains schemas and pure FSM; `packages/client-core` owns SQLite transactions and the sync worker; `apps/server` contains the transactional API and immutable journal; `apps/tablet` is the Expo kiosk.

No real employee data, company code, or company credentials belong in this repository.
