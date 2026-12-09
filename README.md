# Offline Punch Engine

An independent engineering prototype for a wall-mounted offline-first attendance tablet. React Native + Expo, SQLite, Fastify and PostgreSQL. No AWS AppSync.

> Development status: implementation committed; dependency installation, CI and emulator/hardware verification must be checked before calling this production-ready. Synthetic data only.

## Local setup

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

## Verification

```sh
pnpm test
pnpm typecheck
pnpm test:integration
pnpm sim --runs 20
# Longer campaign (requires substantial time):
pnpm sim --runs 10000
```

Integration/simulation tests start disposable PostgreSQL containers; Docker is required. Simulation seed replay: `pnpm sim --runs 1 --seed 42`.

## Demo

1. Enroll while online, clock in employee 100, synchronize.
2. Confirm OPEN version 1.
3. Enable airplane mode, clock out. Confirm the pending observation is separate.
4. Force-stop and reopen the tablet; verify pending event survives.
5. Restore connectivity and press Sync now; verify CLOSED version 2 and empty outbox.
6. See integration and simulation tests for lost HTTP response and duplicate delivery cases.
7. Verify exactly two journal rows for the demo installation via PostgreSQL.

## Architecture

- [ADR and invariants](docs/architecture.md)
- [Sequence diagram and FSM](docs/diagrams/sync.md)

`packages/shared` contains schemas and pure FSM; `packages/client-core` owns SQLite transactions and the sync worker; `apps/server` contains the transactional API and immutable journal; `apps/tablet` is the Expo kiosk.

No real employee data, company code, or company credentials belong in this repository.
