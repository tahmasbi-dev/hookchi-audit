# hookchi-audit

Audit outbox for Go services. A request writes its audit event to Postgres in
the same transaction as the business change. A background publisher sends the
events to the Audit Service over gRPC with at-least-once delivery and
idempotent consume.

No broker is needed. Postgres is the queue.

## Contents

1. [Install](#1-install)
2. [Migrations](#2-migrations)
3. [Wiring](#3-wiring)
4. [Audit Service contract](#4-audit-service-contract)
5. [Failure model](#5-failure-model)
6. [gRPC client configuration](#6-grpc-client-configuration)
7. [Non-goals](#7-non-goals)
8. [Upgrade notes](#8-upgrade-notes)
9. [Versioning](#9-versioning)

## 1. Install

```bash
go get github.com/tahmasbi-dev/hookchi-audit@v0.1.0
```

Requires Go 1.26 or newer, Postgres 14 or newer, and a `pgxpool.Pool`.

## 2. Migrations

The library never runs DDL. Apply `outbox/migrations` once, before the service
starts, with one of these three options.

**Option 1: in-process with golang-migrate (recommended).** The files are
embedded:

```go
src, err := iofs.New(outbox.Migrations, outbox.MigrationsDir)
if err != nil {
	return err
}
driver, err := migratepostgres.WithInstance(sqlDB, &migratepostgres.Config{})
if err != nil {
	return err
}
m, err := migrate.NewWithInstance("iofs", src, "postgres", driver)
if err != nil {
	return err
}
if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
	return err
}
```

**Option 2: golang-migrate CLI** from a checkout of this repository:

```bash
migrate -database "$DATABASE_URL" -path ./outbox/migrations up
```

**Option 3: plain psql:**

```bash
for f in outbox/migrations/*.up.sql; do
  psql "$DATABASE_URL" -f "$f"
done
```

Use the `.down.sql` files to roll back. They remove the claim columns, then
drop the table, so do not run them while unpublished events exist.

`NewPublisher` reads `information_schema` and refuses to start when
`outbox_events` or one of its 19 required columns is missing. The message tells
the operator to apply the migrations. It never repairs the schema itself.

## 3. Wiring

Write the event in the same transaction as the business change, then wake the
publisher after the commit:

```go
tx, err := pool.Begin(ctx)
if err != nil {
	return err
}
defer tx.Rollback(ctx)

// ... business writes through tx ...

eventID, err := outbox.Record(ctx, tx, outbox.Event{
	TenantID:     tenantID,
	ActorID:      userID,
	ActorType:    "user", // "user" | "system" | "api_key"
	Action:       "user.login",
	ResourceType: "session",
	ResourceID:   sessionID,
	IP:           ip,
	UserAgent:    ua,
})
if err != nil {
	return err
}
if err := tx.Commit(ctx); err != nil {
	return err
}

publisher.Wake()
```

Build the publisher once, at startup:

```go
client := zrpc.MustNewClient(cfg.AuditRPC) // see section 6
// auditv1 is github.com/tahmasbi-dev/hookchi-contracts/gen/go/audit/v1
sink := grpcsink.New(auditv1.NewAuditServiceClient(client.Conn()))

publisher, err := outbox.NewPublisher(pool, sink, outbox.Config{
	BatchSize:            200,
	SweepInterval:        2 * time.Second,
	MaxPublishAttempts:   10,
	ShutdownDrainTimeout: 15 * time.Second,
}, logger)
if err != nil {
	return err
}

go publisher.Run(ctx) // ctx is cancelled on shutdown
```

`Run` drains once at startup to recover rows stranded by a crash, then drains
on `Wake`, on each sweep tick, and once more during shutdown. A drain keeps
claiming while batches come back full, so a backlog moves at the speed of the
Audit Service and not at `BatchSize / SweepInterval`. A drain stops when the
queue is empty, when a publish fails, or when a batch has a rejection. Do not
start more than one `Run` per `Publisher`; you may run several `Publisher`
instances against the same table.

`WaitGroup` and error handling stay in your code:

```go
var wg sync.WaitGroup
wg.Add(1)
go func() {
	defer wg.Done()
	publisher.Run(ctx)
}()
// cancel ctx, then wg.Wait()
```

All `Config` fields are optional. Zero means the default:

| Field | Default | Meaning |
| --- | --- | --- |
| `BatchSize` | 100 | max rows claimed per batch; a full batch starts the next claim at once |
| `BatchBytes` | 1 MiB | max estimated payload per gRPC call |
| `SweepInterval` | 5s | poll interval when no `Wake` arrives |
| `PruneInterval` | 1h | how often published rows are deleted |
| `PruneAfter` | 168h (7d) | age at which published rows are deleted |
| `MaxPublishAttempts` | 10 | rejections before dead-lettering |
| `BackoffBase` | 1s | first retry delay |
| `BackoffMax` | 60s | retry delay cap |
| `ShutdownDrainTimeout` | 15s | bound for the final drain and DB work |
| `RPCTimeout` | 10s | bound for one `PublishBatch` RPC |
| `ClaimLease` | 1m | how long a claimed row stays reserved; must be >= `RPCTimeout` |

## 4. Audit Service contract

The service is defined once, in the shared contracts repo
`github.com/tahmasbi-dev/hookchi-contracts`: `proto/audit/v1/audit.proto`
(package `audit.v1`), generated to `gen/go/audit/v1` (package `auditv1`).
Every service imports that one module; this library ships no proto files.
The publisher calls `PublishBatch`.

The Audit Service must deduplicate on `event.id`. `event.id` is the
`outbox_events.id` UUID and is generated by Postgres. Use it as the primary key
or the unique key of `audit_log`:

```sql
INSERT INTO audit_log (id, tenant_id, actor_id, actor_type, action,
                       resource_type, resource_id, before, after, ip,
                       user_agent, occurred_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
ON CONFLICT (id) DO NOTHING;
```

This makes redelivery safe: a retried batch inserts nothing and still returns
the id as accepted.

Response rules:

- `accepted` lists the ids that are now stored (new or already present).
- `rejected` lists ids the service refuses for semantic reasons, with a short
  machine-readable `reason` (for example `invalid_json`, `unknown_tenant`).
- An id in neither list is treated as rejected with reason
  `missing from response`. The publisher never marks such a row as published.
- An RPC error (transport, timeout, non-OK status) means the service did not
  confirm the batch. The rows stay unpublished and are retried.
- Unknown or duplicate ids in `accepted`/`rejected` are ignored.

`batch_id` is a fresh UUID per attempt. It is for tracing only, not for
deduplication.

`before_json` and `after_json` carry opaque JSON bytes. The publisher forwards
the stored `jsonb` value unchanged. The service must accept invalid JSON in
these fields only by rejecting the event, never by failing the batch.

## 5. Failure model

- **At-least-once.** A row is marked published only after the service confirms
  it. A crash between the RPC and the status write causes a resend.
  Deduplication on `event.id` makes the resend harmless.
- **Claiming.** Each batch is claimed in one short transaction. The rows are
  selected with `FOR UPDATE SKIP LOCKED` and marked with `claimed_by` and
  `claimed_until = now() + ClaimLease`, then the transaction commits. Row
  locks last milliseconds; the lease keeps other publishers away during the
  RPC. No transaction or connection stays open across the network call.
- **Leases and orphans.** A live lease is skipped by other publishers. If a
  publisher dies, its lease expires and another instance takes the row. No
  cleanup job runs and no row stays stuck. If that process resumes later, its
  status write is guarded by `claimed_by` and changes nothing.
- **Duplicates after lease expiry.** If an RPC runs longer than the lease
  (only possible after a pause or a stall), another instance may send the same
  row; the Audit Service dedupes on `event.id`. `ClaimLease` must be at least
  `RPCTimeout`, and `NewPublisher` rejects a smaller value.
- **Ordering.** Rows are claimed in `created_at, id` order. There is no global
  ordering guarantee across batches or publishers.
- **Transport errors.** `publish_attempts` and `last_error` are recorded, the
  publisher backs off exponentially (with ±20% jitter), and the batch is
  retried later. The attempt counter is not incremented by backoff waits.
- **Semantic rejections.** The row stays unpublished. It is retried on each
  sweep and dead-lettered when `publish_attempts` reaches
  `MaxPublishAttempts`. Dead-lettered rows get `dead_lettered_at` and are never
  claimed again. Inspect them with:

  ```sql
  SELECT id, action, publish_attempts, last_error
  FROM outbox_events
  WHERE dead_lettered_at IS NOT NULL
  ORDER BY dead_lettered_at DESC;
  ```

- **Pruning.** Published rows older than `PruneAfter` are deleted on each
  `PruneInterval`. Unpublished and dead-lettered rows are never pruned.
- **Shutdown.** On context cancel, the in-flight RPC is allowed to finish (it
  is detached from the cancelled context and bounded by `RPCTimeout`), then one
  final drain runs inside `ShutdownDrainTimeout`. Rows not drained stay in
  Postgres.
- **Metrics** (registered on the default Prometheus registry):
  `outbox_unpublished_events`, `outbox_claimed_events`,
  `outbox_publish_batch_size`, `outbox_publish_duration_seconds`,
  `outbox_publish_errors_total{reason}`, `outbox_dead_lettered_total`,
  `outbox_wakes_total{outcome}`, `outbox_prune_deleted_total`.
  A claimed count that stays above zero with no running publisher means
  orphan leases; they clear themselves when the lease ends.
- **Logs** use `zerolog` with the component field `outbox-publisher`.

## 6. gRPC client configuration

`grpcsink` takes a generated client. Connection, timeouts, credentials and
interceptors belong to your `zrpc` configuration:

```yaml
AuditRPC:
  Target: audit-service:9090
  Timeout: 10000          # ms; the publisher also applies RPCTimeout
  KeepaliveTime: 30000
  NonBlock: true
  Middlewares:
    Breaker: false        # retry and backoff are the outbox's job
```

```go
client := zrpc.MustNewClient(cfg.AuditRPC,
	zrpc.WithUnaryClientInterceptor(myAuthInterceptor),
)
sink := grpcsink.New(auditv1.NewAuditServiceClient(client.Conn()))
```

- Set `Config.RPCTimeout` smaller than or equal to the zrpc `Timeout`.
- Send one unary call per batch, so a unary auth interceptor is enough.
- The sink does not retry, does not log, and does not attach credentials.
- The default gRPC message size limit is 4 MiB. Keep `BatchBytes` well below it
  (1 MiB by default).

## 7. Non-goals

- No Kafka, NATS, Redis, River or Temporal. Delivery uses Postgres and one
  goroutine.
- No HTTP transport, no `Query` implementation client-side (the proto defines
  `Query` for the Audit Service, the library does not call it).
- No authentication or TLS management.
- No schema migrations at runtime, no automatic repair.
- No exactly-once delivery. The Audit Service must deduplicate.
- No ordering guarantee across batches.
- No payload size enforcement beyond `BatchBytes`; oversized rows still pass
  one at a time.
- No multi-tenant isolation beyond `tenant_id` on every row.
- No admin UI, CLI or replay tool.

## 8. Upgrade notes

**v0.2.0.**

- Migration `000002_add_claim_lease` adds `claimed_by` and `claimed_until`.
  Apply it before you start the new binary. `NewPublisher` refuses to start
  until both columns exist.
- Claims are now short transactions with a lease, not a transaction that spans
  the RPC. Set `Config.ClaimLease` if you need a different lease length. It
  must be at least `RPCTimeout`.
- The public API is unchanged.

**v0.1.0 (initial release).**

- `outbox.Event` has an `ID uuid.UUID` field. The original API sketch had no
  id on the event, but the Audit Service needs `event.id` as the idempotency
  key. `Record` leaves `ID` zero and returns the generated id. The publisher
  fills it from the claimed row. Do not set `ID` yourself.
- `NewPublisher` performs a read-only schema check. If a future release adds a
  required column, start-up fails with the column name until the new migration
  runs. Apply migrations before deploying the new binary.
- Migration `000001` is additive and safe to apply to an existing table only
  when the table does not exist yet. Later releases will add new numbered
  migrations; never edit an applied file.
- Config defaults are frozen for the v0 series. New fields are additive and
  zero means the documented default.

## 9. Versioning

- Semantic Versioning. The module is `github.com/tahmasbi-dev/hookchi-audit`.
- `v0.x` may add exported fields and methods, and may change behavior in
  documented ways. Breaking changes bump the minor version and are listed in
  `CHANGELOG.md`.
- `v1.0.0` freezes the public API of `outbox` and `outbox/grpcsink`.
- The proto package `audit.v1` follows protobuf compatibility rules: field
  numbers are never reused or renumbered, removed fields are reserved.
- The contract and its generated code live in the contracts repo. Change the
  proto there, run `buf generate`, and release the contracts module. This
  library only imports the result and never edits `*.pb.go` by hand.

## Development

```bash
make test              # all tests; Postgres tests skip without OUTBOX_TEST_DATABASE_URL
make test-with-docker  # start Postgres on localhost:55432, run all tests
make lint
make check-deps        # assert that no broker dependency is present
```

GitHub Actions runs the same targets on every push and pull request. The test
job starts Postgres as a service, so the Postgres tests always run in CI.
