# Lost response and crash recovery
```mermaid
sequenceDiagram
  participant E as Employee
  participant T as Tablet SQLite
  participant W as Sync Worker
  participant S as PostgreSQL Server
  E->>T: Clock in
  T->>T: T1 persist #1
  W->>T: T2 persist batch r1
  W->>S: POST /v1/sync r1 [1]
  S->>S: Commit OPEN version 1
  S-->>W: ACCEPTED + snapshot
  W->>T: T4 install and remove #1
  E->>T: Offline clock out
  T->>T: T1 persist #2
  W->>T: T2 persist r2 [2]
  Note over T,W: Restart while offline
  W->>S: Retry r2 [2]
  S->>S: Commit CLOSED version 2
  S--xW: Response lost
  W->>S: Retry r2 [2]
  S-->>W: DUPLICATE + snapshot
  W->>T: T4 atomic install
```
```mermaid
stateDiagram-v2
  [*] --> OFF
  OFF --> ON: CLOCK_IN / create OPEN
  ON --> OFF: CLOCK_OUT / close record
  ON --> ON: CLOCK_IN / EXTRA_IN
  OFF --> OFF: CLOCK_OUT / ORPHAN_OUT
```
