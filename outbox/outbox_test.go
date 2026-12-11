package outbox_test

import (
	"context"
	"database/sql"
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"github.com/tahmasbi-dev/hookchi-audit/outbox"
)

var expectedColumns = []string{
	"id", "tenant_id", "actor_id", "actor_type", "action", "resource_type",
	"resource_id", "before", "after", "ip", "user_agent", "occurred_at",
	"created_at", "published_at", "publish_attempts", "last_error",
	"claimed_by", "claimed_until", "dead_lettered_at",
}

func sampleEvent() outbox.Event {
	return outbox.Event{
		TenantID:     uuid.New(),
		ActorID:      uuid.NewString(),
		ActorType:    "user",
		Action:       "user.login",
		ResourceType: "session",
		ResourceID:   uuid.NewString(),
		Before:       map[string]any{"ok": false},
		After:        map[string]any{"ok": true, "roles": []string{"admin"}},
		IP:           "203.0.113.7",
		UserAgent:    "hookchi-test/1.0",
	}
}

func insertEvent(t *testing.T, db *testDB, e outbox.Event) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	tx, err := db.pool.Begin(ctx)
	require.NoError(t, err)
	id, err := outbox.Record(ctx, tx, e)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	return id
}

func columnsOf(t *testing.T, db *testDB) []string {
	t.Helper()
	rows, err := db.pool.Query(context.Background(),
		`SELECT column_name FROM information_schema.columns
		 WHERE table_schema = current_schema() AND table_name = 'outbox_events'`)
	require.NoError(t, err)
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		cols = append(cols, name)
	}
	require.NoError(t, rows.Err())
	return cols
}

func tablesOf(t *testing.T, db *testDB) []string {
	t.Helper()
	rows, err := db.pool.Query(context.Background(),
		`SELECT table_name FROM information_schema.tables
		 WHERE table_schema = current_schema() ORDER BY table_name`)
	require.NoError(t, err)
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err())
	return tables
}

// Criterion: Record writes exactly the documented fields and returns the id.
func TestRecordWritesRowAndReturnsID(t *testing.T) {
	db := newMigratedTestDB(t)
	e := sampleEvent()
	id := insertEvent(t, db, e)

	require.NotEqual(t, uuid.Nil, id)
	row := getOutboxRow(t, db, id)
	require.Nil(t, row.PublishedAt)
	require.Zero(t, row.PublishAttempts)
	require.Nil(t, row.LastError)
	require.Nil(t, row.DeadLetteredAt)
	require.Equal(t, e.ActorID, *row.ActorID)
	require.Equal(t, e.ResourceID, *row.ResourceID)
	require.Equal(t, e.IP, *row.IP)
	require.Equal(t, e.UserAgent, *row.UserAgent)
	require.False(t, row.BeforeIsNull)
	require.False(t, row.AfterIsNull)
	require.WithinDuration(t, time.Now(), row.CreatedAt, time.Minute)
}

// Criterion: optional fields become SQL NULL, not empty strings or JSON null.
func TestRecordNullsOptionalFields(t *testing.T) {
	db := newMigratedTestDB(t)
	e := outbox.Event{
		TenantID:     uuid.New(),
		ActorType:    "system",
		Action:       "system.boot",
		ResourceType: "node",
	}
	id := insertEvent(t, db, e)

	row := getOutboxRow(t, db, id)
	require.Nil(t, row.ActorID)
	require.Nil(t, row.ResourceID)
	require.Nil(t, row.IP)
	require.Nil(t, row.UserAgent)
	require.True(t, row.BeforeIsNull)
	require.True(t, row.AfterIsNull)

	// occurred_at defaults to now() at write.
	require.WithinDuration(t, time.Now(), row.OccurredAt, time.Minute)
}

func TestRecordKeepsOccurredAt(t *testing.T) {
	db := newMigratedTestDB(t)
	e := sampleEvent()
	e.OccurredAt = time.Date(2024, 3, 4, 5, 6, 7, 0, time.UTC)
	id := insertEvent(t, db, e)

	row := getOutboxRow(t, db, id)
	require.True(t, e.OccurredAt.Equal(row.OccurredAt))
}

func TestRecordValidation(t *testing.T) {
	db := newMigratedTestDB(t)
	ctx := context.Background()

	cases := []struct {
		name string
		edit func(*outbox.Event)
		want string
	}{
		{"missing tenant", func(e *outbox.Event) { e.TenantID = uuid.Nil }, "TenantID is required"},
		{"missing actor type", func(e *outbox.Event) { e.ActorType = "" }, "ActorType is required"},
		{"bad actor type", func(e *outbox.Event) { e.ActorType = "robot" }, "not one of user, system, api_key"},
		{"missing action", func(e *outbox.Event) { e.Action = "" }, "Action is required"},
		{"missing resource type", func(e *outbox.Event) { e.ResourceType = "" }, "ResourceType is required"},
		{"unmarshalable before", func(e *outbox.Event) { e.Before = func() {} }, "marshal JSON"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := sampleEvent()
			tc.edit(&e)
			tx, err := db.pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			_, err = outbox.Record(ctx, tx, e)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestRecordNilTransaction(t *testing.T) {
	_, err := outbox.Record(context.Background(), nil, sampleEvent())
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil transaction")
}

// Criterion: Record is transactional. A rollback leaves no row behind.
func TestRecordRollbackLeavesNoRow(t *testing.T) {
	db := newMigratedTestDB(t)
	ctx := context.Background()

	tx, err := db.pool.Begin(ctx)
	require.NoError(t, err)
	_, err = outbox.Record(ctx, tx, sampleEvent())
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(ctx))

	require.Zero(t, countOutbox(t, db, ""))
}

func TestRecordMany(t *testing.T) {
	db := newMigratedTestDB(t)
	ctx := context.Background()

	events := []outbox.Event{}
	wantTenants := []uuid.UUID{}
	for i := 0; i < 3; i++ {
		e := sampleEvent()
		e.Action = "user.action_" + string(rune('a'+i))
		events = append(events, e)
		wantTenants = append(wantTenants, e.TenantID)
	}

	tx, err := db.pool.Begin(ctx)
	require.NoError(t, err)
	ids, err := outbox.RecordMany(ctx, tx, events)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))

	require.Len(t, ids, 3)
	seen := map[uuid.UUID]bool{}
	for i, id := range ids {
		require.NotEqual(t, uuid.Nil, id)
		require.False(t, seen[id], "duplicate returned id")
		seen[id] = true

		var tenant uuid.UUID
		var action string
		require.NoError(t, db.pool.QueryRow(ctx,
			`SELECT tenant_id, action FROM outbox_events WHERE id = $1`, id).Scan(&tenant, &action))
		require.Equal(t, wantTenants[i], tenant)
		require.Equal(t, events[i].Action, action)
	}
	require.Equal(t, int64(3), countOutbox(t, db, ""))
}

func TestRecordManyEmpty(t *testing.T) {
	db := newMigratedTestDB(t)
	ctx := context.Background()

	tx, err := db.pool.Begin(ctx)
	require.NoError(t, err)
	ids, err := outbox.RecordMany(ctx, tx, nil)
	require.NoError(t, err)
	require.Empty(t, ids)
	require.NoError(t, tx.Commit(ctx))

	require.Zero(t, countOutbox(t, db, ""))
}

// Criterion: RecordMany is all-or-nothing. One invalid event stops the batch.
func TestRecordManyIsAtomic(t *testing.T) {
	db := newMigratedTestDB(t)
	ctx := context.Background()

	good := sampleEvent()
	bad := sampleEvent()
	bad.Action = ""

	tx, err := db.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = outbox.RecordMany(ctx, tx, []outbox.Event{good, bad})
	require.Error(t, err)

	require.NoError(t, tx.Rollback(ctx))
	require.Zero(t, countOutbox(t, db, ""))
}

// Criterion: the embedded migrations round-trip one step at a time: up, down
// to 000001, down to empty, up again, and Up again is a no-op.
func TestMigrationUpDownUp(t *testing.T) {
	db := newTestDB(t)
	sqlDB, err := sql.Open("pgx", db.url)
	require.NoError(t, err)
	defer sqlDB.Close()

	m := runUp(t, sqlDB)
	require.ElementsMatch(t, expectedColumns, columnsOf(t, db))

	require.True(t, errors.Is(m.Up(), migrate.ErrNoChange), "Up must be a no-op when already current")

	require.NoError(t, m.Steps(-1)) // revert 000002, the table stays
	withoutLease := columnsOf(t, db)
	require.Contains(t, withoutLease, "published_at")
	require.NotContains(t, withoutLease, "claimed_by")
	require.NotContains(t, withoutLease, "claimed_until")

	require.NoError(t, m.Steps(-1)) // revert 000001, the table is gone
	require.Empty(t, columnsOf(t, db))

	require.NoError(t, m.Up())
	require.ElementsMatch(t, expectedColumns, columnsOf(t, db))
}

func TestEmbeddedMigrationsFiles(t *testing.T) {
	up, err := outbox.Migrations.ReadFile(outbox.MigrationsDir + "/000001_create_outbox.up.sql")
	require.NoError(t, err)
	down, err := outbox.Migrations.ReadFile(outbox.MigrationsDir + "/000001_create_outbox.down.sql")
	require.NoError(t, err)

	require.Contains(t, string(up), "CREATE TABLE outbox_events")
	require.Contains(t, string(up), "idx_outbox_unpublished")
	require.Contains(t, string(down), "DROP TABLE IF EXISTS outbox_events")

	lease, err := outbox.Migrations.ReadFile(outbox.MigrationsDir + "/000002_add_claim_lease.up.sql")
	require.NoError(t, err)
	require.Contains(t, string(lease), "claimed_until")

	entries, err := outbox.Migrations.ReadDir(outbox.MigrationsDir)
	require.NoError(t, err)
	require.Len(t, entries, 4)
}

// Criterion: NewPublisher fails fast with an actionable message when the
// table is missing.
func TestNewPublisherMissingTable(t *testing.T) {
	db := newTestDB(t)
	_, err := outbox.NewPublisher(db.pool, newFakeSink(), outbox.Config{}, zerolog.Nop())
	require.Error(t, err)
	require.Contains(t, err.Error(), "table outbox_events not found")
	require.Contains(t, err.Error(), "golang-migrate")
}

// Criterion: NewPublisher fails fast when a required column is missing.
func TestNewPublisherMissingColumn(t *testing.T) {
	db := newMigratedTestDB(t)
	mustExec(t, db.pool, `ALTER TABLE outbox_events DROP COLUMN last_error`)

	_, err := outbox.NewPublisher(db.pool, newFakeSink(), outbox.Config{}, zerolog.Nop())
	require.Error(t, err)
	require.Contains(t, err.Error(), `missing column "last_error"`)
}

// Criterion: NewPublisher never runs DDL.
func TestNewPublisherRunsNoDDL(t *testing.T) {
	db := newMigratedTestDB(t)

	beforeTables := tablesOf(t, db)
	beforeCols := columnsOf(t, db)

	_, err := outbox.NewPublisher(db.pool, newFakeSink(), outbox.Config{}, zerolog.Nop())
	require.NoError(t, err)

	require.Equal(t, beforeTables, tablesOf(t, db))
	require.Equal(t, beforeCols, columnsOf(t, db))
}

func TestNewPublisherRejectsBadArgs(t *testing.T) {
	_, err := outbox.NewPublisher(nil, newFakeSink(), outbox.Config{}, zerolog.Nop())
	require.Error(t, err)

	_, err = outbox.NewPublisher(nil, nil, outbox.Config{}, zerolog.Nop())
	require.Error(t, err)

	_, err = outbox.NewPublisher(nil, newFakeSink(), outbox.Config{BatchSize: -1}, zerolog.Nop())
	require.Error(t, err)
	require.Contains(t, err.Error(), "BatchSize")

	// A lease shorter than the RPC timeout would let another instance take a
	// row while the owner is still waiting for the RPC.
	_, err = outbox.NewPublisher(nil, newFakeSink(), outbox.Config{
		ClaimLease: time.Second,
		RPCTimeout: time.Minute,
	}, zerolog.Nop())
	require.Error(t, err)
	require.Contains(t, err.Error(), "ClaimLease")
}

// Criterion: the module depends on Postgres and gRPC only. No broker or
// workflow engine is imported anywhere.
func TestNoBrokerDependencies(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go binary not in PATH")
	}

	cmd := exec.Command(goBin, "list", "-deps", "./...")
	cmd.Dir = ".."
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}

	forbidden := []string{
		"github.com/segmentio/kafka-go",
		"github.com/IBM/sarama",
		"github.com/twmb/franz-go",
		"github.com/nats-io/nats.go",
		"github.com/redis/go-redis",
		"github.com/riverqueue/river",
		"go.temporal.io/sdk",
	}
	deps := strings.Split(string(out), "\n")
	for _, dep := range deps {
		for _, bad := range forbidden {
			require.NotEqual(t, bad, dep, "forbidden dependency %s", bad)
		}
	}
}
