# Location-based synchronization demo

A focused, reproducible demonstration of how PowerSync scopes data by location and tenant. It uses the existing POC
unchanged, apart from one schema fix described below.

Everything in it is real:

- PostgreSQL 16 is the authoritative store;
- the self-hosted PowerSync Service v1.31.1 runs the repository's own [Sync Streams](../../pg-powersync/powersync/sync-config.yaml);
- each device runs the official **PowerSync Kotlin SDK 1.16.3** (JVM) with its **own SQLite file** and its **own JWT**.

Captured run: [evidence/location-demo.log](evidence/location-demo.log) (27 checks, all `[OK]`).
Code: [LocationDemo.kt](../../pg-powersync/clients/kotlin/src/main/kotlin/clock/scenarios/LocationDemo.kt).

## Run it (Windows PowerShell, from `pg-powersync/`)

```powershell
.\scripts\up.ps1
```

```powershell
.\scripts\location-demo.ps1
```

The script is re-runnable: it resets its own demo tenants `acme` and `globex` and leaves other data alone. It prints,
before and after every step:

- the PostgreSQL rows;
- each device's JWT claims;
- the Sync Streams configuration;
- each device's SQLite rows and the PowerSync buckets it holds (`ps_buckets`).

## Data

| Company (`tenant_id`) | `location_id` | Employees at start |
|---|---|---|
| acme | 1 | alice, bob |
| acme | 2 | carol, dave |
| globex | **1** (same id as acme's) | erin, frank |

The two streams involved (unchanged):

```yaml
location:
  query: SELECT * FROM locations WHERE tenant_id = auth.parameter('tenant_id') AND id = auth.parameter('location_id')
employees:
  query: SELECT * FROM employees WHERE tenant_id = auth.parameter('tenant_id') AND location_id = auth.parameter('location_id')
```

`auth.parameter()` reads the **signed JWT**. A device cannot supply its own tenant or location.

## What each step shows (from the captured run)

| Step | Action | Observed |
|---|---|---|
| 1 | Enroll device A (`acme`/`1`) and device B (`acme`/`2`) | Separate SQLite files. JWT claims `tenant_id=acme location_id=1` vs `location_id=2`. |
| 2 | Both connect | A holds {alice, bob} and buckets `employees\|0["acme","1"]`, `location\|0["acme","1"]`. B holds {carol, dave} and the `["acme","2"]` buckets. No foreign rows. |
| 3a | `INSERT` gina into acme/1 | A receives it; B unchanged 3 s later |
| 3b | `INSERT` hank into acme/2 | B receives it; A unchanged |
| 3c | `UPDATE` alice's name | A receives the update; B unchanged |
| 3d | `UPDATE employees SET location_id='2'` for bob | The row **leaves** A's SQLite and **appears** in B's: PowerSync moves it between buckets |
| 4 | A disconnects. While it is offline: insert ivy, update alice, delete gina, rename location 1 | A keeps showing its last synced state while offline. After reconnect it applies all four changes (incremental sync from its bucket positions). B is untouched. |
| 5a | A device connects with a **forged JWT** claiming `location_id=2`, signed with an attacker key | PowerSync answers `401 PSYNC_S2101 signature verification failed`; the device's SQLite stays empty |
| 5b | Device A uploads a punch for carol (a location 2 employee) | API rejects `EMPLOYEE_NOT_FOUND` (scope comes from A's token); no PostgreSQL row; A's optimistic local row is reverted by PowerSync |
| 6 | Device G (`globex`, **location `1`**) connects; insert gail into globex/1 | G holds only globex employees and A only acme, although both are location `1`. Gail reaches G only. Buckets are keyed by `["globex","1"]` vs `["acme","1"]`. |
| 7 | **Safe location switch**: A moves from acme/1 to acme/2 | Phase 1: uses the library guard `DeviceReassignment` (begin → drain → complete). Punches are refused from `begin()`; clearing requires an empty queue; same tenant, so local-only records are **kept** (`clearLocal = false`). A gets a location-2 token and holds zero location 1 synced rows. (Demo re-run pending: NOT RUN.) |

Timings in the log ("visible in its SQLite N ms after commit") are bounded by the demo's 200 ms polling interval on
a single local machine. They show that propagation is immediate, not what production latency will be.

## Points worth discussing

- **Isolation is enforced by the PowerSync Service, not the device.** The device never receives other locations'
  rows, so a compromised or buggy app cannot reveal them. Writes are enforced separately by the Clock API (5b).
- **Moving a row between locations works with no extra code** (3d): an `UPDATE` of the scoping column is a delete
  from one bucket and an insert into another.
- **Location switching must clear the local database.** Two reasons:
  1. Pending uploads made under the old location must be uploaded first; they are never discarded. Since Phase 1
     each punch also carries its capture scope, so an upload after a move is preserved for review, not rebooked.
  2. The library guard clears synced data only when the queue is empty. Local-only records survive a same-tenant
     switch; a cross-tenant switch also clears them, but only after records without a server copy were exported.

  This matches today's "clear local storage + subscribe new brand".
- **Revocation window:** a revoked device keeps reading its own location until its access token expires. This is
  covered in [authentication.md](authentication.md), not repeated here.

## Schema fix this demo required

Two companies with the same `location_id` were impossible before: `locations.id` was a global primary key, which
assumed brand ids are globally unique. The fix is minimal:

- `locations` primary key is now `(tenant_id, id)`, with an idempotent in-place upgrade in [01-schema.sql](../../pg-powersync/db/01-schema.sql).
- Employees, devices and the Sync Streams already filtered on both columns, so nothing else changed.

The inbound adapter no longer guesses a tenant from a bare `brand_id`: when two tenants share that id and the message
has no `group_id`, the message is ignored (`test_same_location_id_in_two_tenants_is_never_guessed`).

Regression after the change, all executed: backend tests 30 passed, end-to-end 11 passed, location demo 27/27.
The earlier Kotlin scenario log was not re-run after this change.
