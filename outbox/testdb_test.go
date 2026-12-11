package outbox_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	migratepostgres "github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"github.com/tahmasbi-dev/hookchi-audit/outbox"
)

var (
	testAdminURL string
	testDBReason string
)

// TestMain connects to the Postgres named by OUTBOX_TEST_DATABASE_URL.
// `make test-with-docker` starts one and sets the variable. Without it the
// Postgres tests skip, unless OUTBOX_TEST_REQUIRE_DB=1 makes them fail.
func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	if raw := os.Getenv("OUTBOX_TEST_DATABASE_URL"); raw != "" {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		testAdminURL = raw
		if err := ping(ctx, raw); err != nil {
			testDBReason = fmt.Sprintf("OUTBOX_TEST_DATABASE_URL is not reachable: %v", err)
		}
	} else {
		testDBReason = "OUTBOX_TEST_DATABASE_URL is not set"
	}
	return m.Run()
}

func ping(ctx context.Context, dsn string) error {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	if err := conn.Close(ctx); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	return nil
}

// testDB is one isolated schema in a real Postgres database.
type testDB struct {
	pool *pgxpool.Pool
	url  string // DSN with search_path pointing at the schema
}

func requireTestDB(t *testing.T) {
	t.Helper()
	if testDBReason == "" {
		return
	}
	if os.Getenv("OUTBOX_TEST_REQUIRE_DB") == "1" {
		t.Fatalf("%s", testDBReason)
	}
	t.Skipf("skipping: %s (use make test-with-docker or set OUTBOX_TEST_DATABASE_URL)", testDBReason)
}

// newTestDB creates an empty schema without migrations.
func newTestDB(t *testing.T) *testDB {
	t.Helper()
	return newTestDBWithSchema(t, false)
}

// newMigratedTestDB creates an isolated schema and applies the embedded
// migrations.
func newMigratedTestDB(t *testing.T) *testDB {
	t.Helper()
	return newTestDBWithSchema(t, true)
}

func newTestDBWithSchema(t *testing.T, migrate bool) *testDB {
	t.Helper()
	requireTestDB(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	schema := "t_" + strings.ReplaceAll(uuid.NewString(), "-", "")

	admin, err := pgx.Connect(ctx, testAdminURL)
	require.NoError(t, err)
	_, err = admin.Exec(ctx, `CREATE SCHEMA "`+schema+`"`)
	require.NoError(t, err)

	cfg, err := pgxpool.ParseConfig(testAdminURL)
	require.NoError(t, err)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	require.NoError(t, pool.Ping(ctx))

	t.Cleanup(func() {
		pool.Close()
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		_, _ = admin.Exec(dropCtx, `DROP SCHEMA IF EXISTS "`+schema+`" CASCADE`)
		_ = admin.Close(dropCtx)
	})

	db := &testDB{pool: pool, url: withSearchPath(t, testAdminURL, schema)}
	if migrate {
		applyMigrations(t, db.url)
	}
	return db
}

func withSearchPath(t *testing.T, raw, schema string) string {
	t.Helper()
	u, err := url.Parse(raw)
	require.NoError(t, err, "OUTBOX_TEST_DATABASE_URL must be a postgres:// URL")
	q := u.Query()
	// The search_path is also set through the URL so that golang-migrate's own
	// database/sql connection uses the same schema.
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

// applyMigrations is the documented golang-migrate embedded-source flow.
func applyMigrations(t *testing.T, dsn string) {
	t.Helper()
	sqlDB, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	defer sqlDB.Close()

	runUp(t, sqlDB)
}

func runUp(t *testing.T, sqlDB *sql.DB) *migrate.Migrate {
	t.Helper()
	src, err := iofs.New(outbox.Migrations, outbox.MigrationsDir)
	require.NoError(t, err)
	driver, err := migratepostgres.WithInstance(sqlDB, &migratepostgres.Config{})
	require.NoError(t, err)
	m, err := migrate.NewWithInstance("iofs", src, "postgres", driver)
	require.NoError(t, err)
	err = m.Up()
	if err != nil && !errors.Is(err, migrate.ErrNoChange) {
		require.NoError(t, err)
	}
	return m
}

func mustExec(t *testing.T, pool *pgxpool.Pool, sqlText string, args ...any) {
	t.Helper()
	_, err := pool.Exec(context.Background(), sqlText, args...)
	require.NoError(t, err)
}

func countOutbox(t *testing.T, db *testDB, where string, args ...any) int64 {
	t.Helper()
	var n int64
	err := db.pool.QueryRow(context.Background(), "SELECT count(*) FROM outbox_events "+where, args...).Scan(&n)
	require.NoError(t, err)
	return n
}

type outboxRow struct {
	PublishedAt     *time.Time
	PublishAttempts int
	LastError       *string
	DeadLetteredAt  *time.Time
	ClaimedBy       *string
	ClaimedUntil    *time.Time
	OccurredAt      time.Time
	CreatedAt       time.Time
	ActorID         *string
	ResourceID      *string
	IP              *string
	UserAgent       *string
	BeforeIsNull    bool
	AfterIsNull     bool
}

func getOutboxRow(t *testing.T, db *testDB, id uuid.UUID) outboxRow {
	t.Helper()
	var r outboxRow
	err := db.pool.QueryRow(context.Background(), `
		SELECT published_at, publish_attempts, last_error, dead_lettered_at,
		       claimed_by, claimed_until,
		       occurred_at, created_at, actor_id, resource_id, ip, user_agent,
		       before IS NULL, after IS NULL
		FROM outbox_events WHERE id = $1`, id).Scan(
		&r.PublishedAt, &r.PublishAttempts, &r.LastError, &r.DeadLetteredAt,
		&r.ClaimedBy, &r.ClaimedUntil,
		&r.OccurredAt, &r.CreatedAt, &r.ActorID, &r.ResourceID, &r.IP, &r.UserAgent,
		&r.BeforeIsNull, &r.AfterIsNull)
	require.NoError(t, err)
	return r
}

func waitFor(t *testing.T, timeout time.Duration, interval time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(interval)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, what)
}
