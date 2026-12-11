# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.2.1] - 2026-12-11

### Changed

- One drain now keeps claiming while batches come back full, instead of
  sending one batch per sweep tick. Before this, the default `BatchSize` 100
  and `SweepInterval` 5s moved about 20 events per second per publisher, so a
  large backlog grew. A drain stops on a publish failure or a rejection, so a
  failing Audit Service is not hit in a tight loop.

## [0.2.0] - 2026-12-11

### Changed

- The audit contract moved to the shared contracts module
  `github.com/tahmasbi-dev/hookchi-contracts` (`gen/go/audit/v1`, package
  `auditv1`). The library no longer ships `api/v1`; import the gRPC client
  from the contracts module, pinned at `v0.2.0`. Updates to the proto now
  happen in one place for every service.
- Claiming no longer holds a transaction or row locks during the gRPC call.
  A short transaction selects rows with `FOR UPDATE SKIP LOCKED` and marks
  them with a lease. The status write happens after the RPC, in another short
  transaction, and is guarded by the claim owner.

### Added

- `Config.ClaimLease` (default 1m, must be at least `RPCTimeout`).
- Migration `000002_add_claim_lease` with `claimed_by` and `claimed_until`.
- `outbox_claimed_events` gauge for rows with a live lease.
- Orphan recovery: an expired lease can be claimed by any publisher, so a
  crashed instance never blocks a row forever.

## [0.1.0] - 2026-12-11

### Added

- `outbox.Record` and `outbox.RecordMany`: insert audit events in the caller's
  transaction and return the generated ids.
- `outbox.Event` with validation: `TenantID`, `ActorType`, `Action` and
  `ResourceType` are required; optional text and JSON fields map to SQL NULL.
- `outbox.NewPublisher` and `Publisher.Run`: claim with `FOR UPDATE SKIP
  LOCKED`, publish one batch per transaction, exponential backoff with jitter,
  dead-lettering, pruning, graceful shutdown and manual `Wake`.
- `outbox.Sink` and `outbox.BatchResult` transport contract.
- `outbox/grpcsink`: default gRPC sink for `audit.v1.AuditService`, without
  retries or credentials.
- Embedded golang-migrate migrations (`outbox.Migrations`,
  `outbox.MigrationsDir`) and a read-only schema check at start-up.
- Prometheus metrics for unpublished rows, batch size, publish latency, publish
  errors, dead letters, wakes and pruned rows.
- `api/v1/audit.proto` and generated `auditv1` code.
- Real-Postgres tests (via `OUTBOX_TEST_DATABASE_URL`), a
  `docker-compose.yaml` for local runs, and the `Makefile`.

### Notes

- `outbox.Event` gained an `ID uuid.UUID` field that the original API sketch
  did not have. The Audit Service needs `event.id` as the idempotency key.
  Writers leave it zero; the publisher fills it from the outbox row.

[Unreleased]: https://github.com/tahmasbi-dev/hookchi-audit/compare/v0.2.1...HEAD
[0.2.1]: https://github.com/tahmasbi-dev/hookchi-audit/releases/tag/v0.2.1
[0.2.0]: https://github.com/tahmasbi-dev/hookchi-audit/releases/tag/v0.2.0
[0.1.0]: https://github.com/tahmasbi-dev/hookchi-audit/releases/tag/v0.1.0
