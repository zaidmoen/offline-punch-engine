# PowerSync + DynamoDB feasibility spike

> **Superseded** by [`poc/`](../../poc) on branch `feat/offline-sync-final-validation`, which adds full auth, CDC checkpoints/replay/reconciliation, a running PowerSync service, native Kotlin/Swift engines and the final evaluation ([docs/final-recommendation.md](../../docs/final-recommendation.md)). Kept for history.
Independent synthetic engineering experiment. No production deployment, proprietary implementation, or real employee data. Existing prototype remains untouched.

## Architecture
```mermaid
flowchart LR
 A[Native SDK + SQLite] -->|immutable command| B[Authenticated write API]
 B -->|atomic state + receipt + sequence| C[(DynamoDB)]
 C --> D[DynamoDB Streams]
 D --> E[CDC consumer]
 E --> F[(PostgreSQL read projection)]
 F -->|logical replication| G[PowerSync Service]
 G -->|scoped changes| A
 F -. receipt and version visible .-> B
```
DynamoDB remains authoritative. PowerSync does not write to the source database itself.
The write API only returns 200 after both receipt and authoritative record revision are visible in PostgreSQL. This prevents the SDK managed checkpoint from racing an asynchronous CDC projection. A timeout returns 503 even if DynamoDB has committed; retry the identical command UUID. Business conflicts are terminal receipts (server wins); the original intent is preserved. Duplicate delivery is at-least-once; business effects are idempotent.

## Local setup
Python 3.11+, Docker Compose, OpenSSL. From this directory:
```sh
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait
cp dev.env.example dev.env
set -a; . ./dev.env; set +a
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out dev-private.pem
openssl pkey -in dev-private.pem -pubout -out dev-public.pem
export JWT_PUBLIC_KEY="$(cat dev-public.pem)"
python local.py
```
In another terminal activate the venv, source dev.env and export JWT_PUBLIC_KEY again, then:
```sh
uvicorn api:app --host 127.0.0.1 --port 8080
```
In a third terminal with the same environment:
```sh
python dev_token.py
pytest -q
RUN_POWERSYNC_INTEGRATION=1 pytest -q
```
Run the integration tests with the CDC poller stopped: tests deliberately simulate reordered images directly. Use a fresh disposable stack for manual end-to-end tests.
POST /commands with Bearer token and JSON containing id and record_id UUIDs, employee_id, action, wall_time with timezone, expected_version and seq (integers). Start seq at 1 for a fresh device; send the same UUID/body after a timeout. HTTP 200 contains terminal status and result_version; it does not imply the client already received the synced rows.

## Connect a real PowerSync instance
Provision a separate development instance using the official self-host demo or a cloud instance with a reachable disposable PostgreSQL source. Do not expose this local Docker stack publicly. Configure PostgreSQL logical replication and a dedicated least-privilege replication role; publication powersync already lists the two tables. Configure the instance's JWT issuer/audience and public verification JWKS (generate with python dev_token.py --jwks; serve only public keys via a trusted endpoint). Deploy sync-config.yaml through the dashboard/CLI; validate the stream configuration before connecting. Keep signing keys private.
Use native/contract.md and the connector scaffolds with the SDK versions selected by the mobile team. Existing auth integration, actual native HTTP transport, UI and physical device tests are not included in this spike.

## Go/no-go
- Validate PowerSync on both native SDKs, JWT renewal, tenant/location isolation and cache lifecycle.
- Verify actual SDK queue persistence on force-stop; no loss during response loss, replay, or power failure.
- Measure p50/p95/p99 CDC lag and catch-up time; compare cost and operational burden against AppSync.
- Validate CDC recovery beyond stream retention, initial backfill, deletion/tombstones, DLQ/alarms, replay and schema evolution.
- Prove checkpoint behavior under delayed/reordered replication and concurrent devices. Add employee authorization and real punch semantics; this demo uses one record ID per shift and synthetic employee IDs, not a full attendance system.
- Keep AppSync until the migration and rollback plan is proven. No production decision has been made.
- Local runner replays retained stream images on restart; it is not production-grade. AWS Lambda needs the event-source mapping and packaged dependencies, IAM, networking, monitoring and partial batch failure enabled.
- Invalid/malformed mutations intentionally halt the queue rather than discard punches; implement durable operator-facing quarantine/recovery before rollout.

## Sources
- https://powersync.com/sync-postgres
- https://powersync.com/blog/checkpoint-requests-client-synced-now
- https://github.com/powersync-ja
- https://docs.powersync.com/sync/streams/overview
