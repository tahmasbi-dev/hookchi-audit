# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed

- The audit contract moved to the shared contracts module
  `github.com/tahmasbi-dev/hookchi-contracts` (`gen/go/audit/v1`, package
  `auditv1`). The library no longer ships `api/v1`; import the gRPC client
  from the contracts module, pinned at `v0.2.0`. Updates to the proto now
  happen in one place for every service.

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

[Unreleased]: https://github.com/tahmasbi-dev/hookchi-audit/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/tahmasbi-dev/hookchi-audit/releases/tag/v0.1.0
