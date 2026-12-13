# ADR-002: Lightweight ports and adapters

**Status:** accepted (Phase II)

**Context.** The Phase I engines worked but depended on concrete classes. In Kotlin, `SyncEngine` took the
concrete `PunchStore`, `SyncApi` (auth and sync together) and `AuthManager`. In Python, `Store` mixed DynamoDB
access with authorization rules and retry timing, and `api.py` held orchestration. Testing scheduling and
failure behaviour meant real time and real infrastructure.

**Problem.** New scheduling and notification behaviour had to be added and tested deterministically
without risking the atomic write and reconcile steps.

**Alternatives considered.**

1. *Full hexagonal layout* (domain, application, ports and adapters packages per language). Rejected: lots of file
   moves for no new guarantee, and it would force identical trees on Python, Kotlin and Swift.
2. *Keep concrete classes and use mocks.* Rejected: it hides coupling instead of removing it, and mocks of
   concrete classes break on refactor.
3. **Selected:** introduce a port only where there are two real implementations or a test double, and keep
   each transactional unit of work inside one repository method.

**Decision.**

- Kotlin and Swift ports: `OutboxRepository`, `LocalReplica`, `SyncTransport`, `AuthTransport`, `TokenProvider`,
  `RetryPolicy`, `SyncObserver`, `SchedulingStrategy`, `TaskScheduler`.
- Python ports: `PunchJournal`, `Directory`, `ChangePublisher`.
- Composition roots: `PunchApp.kt` (Android) and `create_app` (server).

**Benefits.**

- Coordinator and strategy tests run in virtual time.
- The strategy contract test runs one scenario across four strategies.
- `PunchAuthorizer` can be tested without storage.

**Trade-offs.** There are more types: about 9 small interfaces per client. The Phase I constructor of
`SyncEngine` is kept for compatibility.

**Operational impact.** None at runtime.

**Validation evidence.**

- All Phase I tests pass unchanged. The exceptions are the transport fakes, which had to adopt the single
  `push` signature; see below.
- The live API test caught an LSP violation in the first design: a decorator overriding the old two-argument
  `push` was bypassed when the engine called a new three-argument overload. The fix was one method with an
  optional `traceparent`, so the compiler now forces every implementation to handle it.
