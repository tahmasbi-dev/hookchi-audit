package outbox

import "embed"

// Migrations is the embedded golang-migrate file source. The files are paired
// 000001_*.up.sql / 000001_*.down.sql and contain plain SQL.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// MigrationsDir is the subdirectory name inside the embed.FS.
// Consumers pass this to iofs.New(outbox.Migrations, outbox.MigrationsDir).
const MigrationsDir = "migrations"
