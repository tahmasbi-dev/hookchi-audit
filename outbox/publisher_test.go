package outbox_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"github.com/tahmasbi-dev/hookchi-audit/outbox"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func fastConfig() outbox.Config {
	return outbox.Config{
		BatchSize:            10,
		BatchBytes:           1 << 20,
		SweepInterval:        10 * time.Millisecond,
		PruneInterval:        time.Hour,
		PruneAfter:           time.Hour,
		MaxPublishAttempts:   10,
		BackoffBase:          10 * time.Millisecond,
		BackoffMax:           20 * time.Millisecond,
		ShutdownDrainTimeout: 2 * time.Second,
		RPCTimeout:           500 * time.Millisecond,
	}
}

func newTestPublisher(t *testing.T, db *testDB, sink outbox.Sink, cfg outbox.Config) *outbox.Publisher {
	t.Helper()
	p, err := outbox.NewPublisher(db.pool, sink, cfg, zerolog.Nop())
	require.NoError(t, err)
	return p
}

// runPublisher starts Run in a goroutine. The returned stop function cancels
// the context and waits for Run to return. It is safe to call twice.
func runPublisher(t *testing.T, p *outbox.Publisher) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx)
	}()

	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(20 * time.Second):
				t.Error("publisher did not stop after context cancel")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func publishedCount(t *testing.T, db *testDB) int64 {
	t.Helper()
	return countOutbox(t, db, "WHERE published_at IS NOT NULL")
}

func eventsByID(batches [][]outbox.Event) map[uuid.UUID][]outbox.Event {
	out := make(map[uuid.UUID][]outbox.Event)
	for _, batch := range batches {
		for _, e := range batch {
			out[e.ID] = append(out[e.ID], e)
		}
	}
	return out
}

// Criterion: the publisher marks rows published, passes the full event, and
// stops cleanly without leaked goroutines.
func TestPublisherPublishesAndShutsDownCleanly(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()
	leaks := []goleak.Option{
		goleak.IgnoreCurrent(),
		// pgxpool starts this goroutine lazily, sometimes after IgnoreCurrent(),
		// and it sleeps most of the time, so match it anywhere in the stack.
		goleak.IgnoreAnyFunction("github.com/jackc/pgx/v5/pgxpool.(*Pool).triggerHealthCheck.func1"),
	}

	e := sampleEvent()
	id := insertEvent(t, db, e)

	p := newTestPublisher(t, db, sink, fastConfig())
	stop := runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "row published", func() bool {
		return publishedCount(t, db) == 1
	})

	row := getOutboxRow(t, db, id)
	require.NotNil(t, row.PublishedAt)
	require.Zero(t, row.PublishAttempts)
	require.Nil(t, row.LastError)
	require.Nil(t, row.ClaimedBy, "the lease must be cleared after success")
	require.Nil(t, row.ClaimedUntil)

	got := eventsByID(sink.Batches())[id]
	require.Len(t, got, 1, "event must be sent exactly once")
	require.Equal(t, id, got[0].ID, "the outbox id is the idempotency key")
	require.Equal(t, e.TenantID, got[0].TenantID)
	require.Equal(t, e.ActorType, got[0].ActorType)
	require.Equal(t, e.Action, got[0].Action)
	require.Equal(t, e.IP, got[0].IP)
	require.Equal(t, e.UserAgent, got[0].UserAgent)
	require.WithinDuration(t, time.Now(), got[0].OccurredAt, time.Minute)
	raw, ok := got[0].After.(json.RawMessage)
	require.True(t, ok, "publisher must forward stored JSON as raw bytes")
	require.JSONEq(t, `{"ok":true,"roles":["admin"]}`, string(raw))

	stop()
	goleak.VerifyNone(t, leaks...)
}

// Criterion: infrastructure errors are recorded and retried with backoff
// instead of hammering the Audit Service.
func TestPublisherBacksOffOnTransportError(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()
	sink.SetError(status.Error(codes.Unavailable, "audit service down"))

	cfg := fastConfig()
	cfg.BackoffBase = 300 * time.Millisecond
	cfg.BackoffMax = 300 * time.Millisecond

	id := insertEvent(t, db, sampleEvent())
	p := newTestPublisher(t, db, sink, cfg)
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "publish error recorded", func() bool {
		return getOutboxRow(t, db, id).LastError != nil
	})

	row := getOutboxRow(t, db, id)
	require.Nil(t, row.PublishedAt)
	require.Equal(t, 1, row.PublishAttempts)
	require.Contains(t, *row.LastError, "audit service down")
	require.Nil(t, row.ClaimedBy, "a failed batch must release its lease")
	require.Nil(t, row.ClaimedUntil)

	// The minimum jittered delay is 0.8 * 300ms = 240ms.
	calls := sink.Calls()
	time.Sleep(120 * time.Millisecond)
	require.Equal(t, calls, sink.Calls(), "publisher must not retry during backoff")
}

// Criterion: repeated rejections reach the dead-letter state after
// MaxPublishAttempts, and dead-lettered rows are never claimed again.
func TestPublisherDeadLettersRejectedEvents(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()
	sink.SetHandler(func(_ context.Context, events []outbox.Event) (outbox.BatchResult, error) {
		res := outbox.BatchResult{}
		for _, e := range events {
			res.Rejected = append(res.Rejected, outbox.RejectedEvent{ID: e.ID, Reason: "invalid json"})
		}
		return res, nil
	})

	cfg := fastConfig()
	cfg.MaxPublishAttempts = 2
	cfg.BackoffBase = time.Millisecond
	cfg.BackoffMax = 5 * time.Millisecond

	id := insertEvent(t, db, sampleEvent())
	p := newTestPublisher(t, db, sink, cfg)
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "event dead-lettered", func() bool {
		return getOutboxRow(t, db, id).DeadLetteredAt != nil
	})

	row := getOutboxRow(t, db, id)
	require.Nil(t, row.PublishedAt)
	require.GreaterOrEqual(t, row.PublishAttempts, 2)
	require.Equal(t, "invalid json", *row.LastError)
	require.Nil(t, row.ClaimedBy, "a dead-lettered row must release its lease")
	require.Nil(t, row.ClaimedUntil)

	calls := sink.Calls()
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, calls, sink.Calls(), "a dead-lettered row must not be published again")
}

// Criterion: accepted and rejected events in one batch are handled
// independently.
func TestPublisherHandlesPartialResult(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()

	rejectedID := insertEvent(t, db, sampleEvent())
	acceptedID := insertEvent(t, db, sampleEvent())

	sink.SetHandler(func(_ context.Context, events []outbox.Event) (outbox.BatchResult, error) {
		res := outbox.BatchResult{}
		for _, e := range events {
			if e.ID == rejectedID {
				res.Rejected = append(res.Rejected, outbox.RejectedEvent{ID: e.ID, Reason: "unknown tenant"})
				continue
			}
			res.Accepted = append(res.Accepted, e.ID)
		}
		return res, nil
	})

	cfg := fastConfig()
	cfg.SweepInterval = time.Hour // one drain only, so the row state stays stable

	p := newTestPublisher(t, db, sink, cfg)
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "accepted row published", func() bool {
		return getOutboxRow(t, db, acceptedID).PublishedAt != nil
	})

	rejected := getOutboxRow(t, db, rejectedID)
	require.Nil(t, rejected.PublishedAt)
	require.Nil(t, rejected.DeadLetteredAt)
	require.Nil(t, rejected.ClaimedBy, "a rejection must release its lease")
	require.Equal(t, 1, rejected.PublishAttempts)
	require.Equal(t, "unknown tenant", *rejected.LastError)
}

// Criterion: ids missing from both response lists are not silently marked
// published.
func TestPublisherTreatsMissingFromResponseAsRejected(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()
	sink.SetHandler(func(context.Context, []outbox.Event) (outbox.BatchResult, error) {
		return outbox.BatchResult{}, nil
	})

	cfg := fastConfig()
	cfg.SweepInterval = time.Hour

	id := insertEvent(t, db, sampleEvent())
	p := newTestPublisher(t, db, sink, cfg)
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "missing event recorded", func() bool {
		r := getOutboxRow(t, db, id)
		return r.LastError != nil && *r.LastError == "missing from response"
	})

	row := getOutboxRow(t, db, id)
	require.Nil(t, row.PublishedAt)
	require.Nil(t, row.DeadLetteredAt)
	require.Equal(t, 1, row.PublishAttempts)
}

// Criterion: unknown or duplicate ids in the response are ignored.
func TestPublisherIgnoresForeignIDsInResponse(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()
	sink.SetHandler(func(_ context.Context, events []outbox.Event) (outbox.BatchResult, error) {
		res := outbox.BatchResult{}
		for _, e := range events {
			res.Accepted = append(res.Accepted, e.ID, e.ID, uuid.New())
		}
		res.Rejected = append(res.Rejected, outbox.RejectedEvent{ID: uuid.New(), Reason: "foreign"})
		return res, nil
	})

	id := insertEvent(t, db, sampleEvent())
	p := newTestPublisher(t, db, sink, fastConfig())
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "row published", func() bool {
		return getOutboxRow(t, db, id).PublishedAt != nil
	})
	require.Zero(t, countOutbox(t, db, "WHERE dead_lettered_at IS NOT NULL"))
}

// Criterion: Wake drains immediately, without waiting for the sweep tick.
func TestPublisherWakeDrainsImmediately(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()

	cfg := fastConfig()
	cfg.SweepInterval = time.Hour

	first := insertEvent(t, db, sampleEvent())
	p := newTestPublisher(t, db, sink, cfg)
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "startup drain", func() bool {
		return getOutboxRow(t, db, first).PublishedAt != nil
	})

	second := insertEvent(t, db, sampleEvent())
	time.Sleep(30 * time.Millisecond)
	require.Nil(t, getOutboxRow(t, db, second).PublishedAt, "no sweep tick is due yet")

	p.Wake()
	waitFor(t, 5*time.Second, 10*time.Millisecond, "wake drain", func() bool {
		return getOutboxRow(t, db, second).PublishedAt != nil
	})
}

// Criterion: one drain keeps claiming while batches come back full. A backlog
// larger than one batch must not wait for the next sweep tick.
func TestPublisherDrainsFullBatchesUntilEmpty(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()

	cfg := fastConfig()
	cfg.BatchSize = 2
	cfg.SweepInterval = time.Hour // only the drain loop can move these rows

	for i := 0; i < 7; i++ {
		insertEvent(t, db, sampleEvent())
	}

	runPublisher(t, newTestPublisher(t, db, sink, cfg))

	waitFor(t, 10*time.Second, 20*time.Millisecond, "backlog drained without a sweep tick", func() bool {
		return publishedCount(t, db) == 7
	})

	batches := sink.Batches()
	require.Len(t, batches, 4, "2+2+2 rows are full batches, then 1 row ends the drain")
	require.Len(t, eventsByID(batches), 7, "each row is sent once")
}

// Criterion: BatchBytes limits a batch. The first row is always kept.
func TestPublisherRespectsBatchBytes(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()

	cfg := fastConfig()
	cfg.BatchBytes = 1 // one row per batch, but progress is guaranteed
	ids := []uuid.UUID{
		insertEvent(t, db, sampleEvent()),
		insertEvent(t, db, sampleEvent()),
		insertEvent(t, db, sampleEvent()),
	}

	p := newTestPublisher(t, db, sink, cfg)
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "all rows published", func() bool {
		return publishedCount(t, db) == int64(len(ids))
	})

	batches := sink.Batches()
	require.GreaterOrEqual(t, len(batches), len(ids))
	for i, batch := range batches {
		require.Len(t, batch, 1, "batch %d must hold one event", i)
	}
	for _, got := range eventsByID(batches) {
		require.Len(t, got, 1)
	}
}

// Criterion: BatchSize caps a batch, and rows are sent in created_at order.
func TestPublisherBatchSizeAndOrder(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()

	actions := []string{"first", "second", "third"}
	ids := make([]uuid.UUID, len(actions))
	for i := range actions {
		e := sampleEvent()
		e.Action = actions[i]
		ids[i] = insertEvent(t, db, e)
		// Force a total order, independent of clock resolution and uuid order.
		mustExec(t, db.pool,
			`UPDATE outbox_events SET created_at = now() - make_interval(secs => $2) WHERE id = $1`,
			ids[i], float64(len(actions)-i)*60)
	}

	cfg := fastConfig()
	cfg.BatchSize = 2

	p := newTestPublisher(t, db, sink, cfg)
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "all rows published", func() bool {
		return publishedCount(t, db) == int64(len(ids))
	})

	batches := sink.Batches()
	require.Len(t, batches, 2, "sink must see two batches")
	require.Len(t, batches[0], 2, "BatchSize must cap the first batch")
	require.Equal(t, []string{"first", "second"}, []string{batches[0][0].Action, batches[0][1].Action})
	require.Len(t, batches[1], 1)
	require.Equal(t, "third", batches[1][0].Action)
}

// Criterion: an in-flight batch is allowed to finish during shutdown, and the
// rows are marked before Run returns.
func TestPublisherFinishesInFlightBatchOnShutdown(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	sink.SetHandler(func(ctx context.Context, events []outbox.Event) (outbox.BatchResult, error) {
		once.Do(func() { close(started) })
		select {
		case <-release:
			return outbox.BatchResult{Accepted: eventIDs(events)}, nil
		case <-ctx.Done():
			return outbox.BatchResult{}, ctx.Err()
		}
	})

	cfg := fastConfig()
	cfg.SweepInterval = time.Hour

	id := insertEvent(t, db, sampleEvent())
	p := newTestPublisher(t, db, sink, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx)
	}()

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("publisher did not start publishing")
	}

	cancel() // shutdown while the RPC is blocked
	close(release)

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after shutdown")
	}

	row := getOutboxRow(t, db, id)
	require.NotNil(t, row.PublishedAt, "the in-flight batch must be committed during shutdown")
}

// Criterion: a claimed row carries a lease while the RPC runs, and the lease
// is cleared when the row is published.
func TestPublisherLeasesRowsWhilePublishing(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	sink.SetHandler(func(ctx context.Context, events []outbox.Event) (outbox.BatchResult, error) {
		once.Do(func() { close(started) })
		select {
		case <-release:
			return outbox.BatchResult{Accepted: eventIDs(events)}, nil
		case <-ctx.Done():
			return outbox.BatchResult{}, ctx.Err()
		}
	})

	cfg := fastConfig()
	cfg.SweepInterval = time.Hour

	id := insertEvent(t, db, sampleEvent())
	p := newTestPublisher(t, db, sink, cfg)
	runPublisher(t, p)

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("publisher did not start publishing")
	}

	claim := getOutboxRow(t, db, id)
	require.NotNil(t, claim.ClaimedBy, "the row must be leased during the RPC")
	require.NotNil(t, claim.ClaimedUntil)
	require.True(t, claim.ClaimedUntil.After(time.Now()), "the lease must end in the future")
	require.Nil(t, claim.PublishedAt)

	close(release)
	waitFor(t, 10*time.Second, 20*time.Millisecond, "row published", func() bool {
		return getOutboxRow(t, db, id).PublishedAt != nil
	})

	done := getOutboxRow(t, db, id)
	require.Nil(t, done.ClaimedBy)
	require.Nil(t, done.ClaimedUntil)
}

// Criterion: a row with a live lease is skipped by another publisher, and no
// row is sent twice.
func TestPublisherSkipsLiveLease(t *testing.T) {
	db := newMigratedTestDB(t)

	blocked := newFakeSink()
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	blocked.SetHandler(func(ctx context.Context, events []outbox.Event) (outbox.BatchResult, error) {
		once.Do(func() { close(started) })
		select {
		case <-release:
			return outbox.BatchResult{Accepted: eventIDs(events)}, nil
		case <-ctx.Done():
			return outbox.BatchResult{}, ctx.Err()
		}
	})
	other := newFakeSink()

	// Force a total order: the first row is older.
	firstID := insertEvent(t, db, sampleEvent())
	mustExec(t, db.pool, `UPDATE outbox_events SET created_at = now() - interval '2 minutes' WHERE id = $1`, firstID)
	secondID := insertEvent(t, db, sampleEvent())
	mustExec(t, db.pool, `UPDATE outbox_events SET created_at = now() - interval '1 minute' WHERE id = $1`, secondID)

	cfg1 := fastConfig()
	cfg1.BatchSize = 1
	cfg1.SweepInterval = time.Hour
	runPublisher(t, newTestPublisher(t, db, blocked, cfg1))

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("first publisher did not start publishing")
	}
	require.NotNil(t, getOutboxRow(t, db, firstID).ClaimedBy, "the first row must be leased")

	cfg2 := fastConfig()
	cfg2.SweepInterval = time.Hour
	runPublisher(t, newTestPublisher(t, db, other, cfg2))

	waitFor(t, 10*time.Second, 20*time.Millisecond, "second row published", func() bool {
		return getOutboxRow(t, db, secondID).PublishedAt != nil
	})

	_, sentLeasedRow := eventsByID(other.Batches())[firstID]
	require.False(t, sentLeasedRow, "a live lease must be skipped")
	require.Nil(t, getOutboxRow(t, db, firstID).PublishedAt)

	close(release)
	waitFor(t, 10*time.Second, 20*time.Millisecond, "leased row published by its owner", func() bool {
		return getOutboxRow(t, db, firstID).PublishedAt != nil
	})
	require.Len(t, eventsByID(blocked.Batches())[firstID], 1)
	require.Len(t, eventsByID(other.Batches())[secondID], 1)
}

// Criterion: an orphan lease, left by a dead publisher, is reclaimed after it
// expires.
func TestPublisherReclaimsExpiredLease(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()

	id := insertEvent(t, db, sampleEvent())
	mustExec(t, db.pool,
		`UPDATE outbox_events SET claimed_by = 'dead-instance', claimed_until = now() - interval '1 minute' WHERE id = $1`, id)

	cfg := fastConfig()
	cfg.SweepInterval = time.Hour
	runPublisher(t, newTestPublisher(t, db, sink, cfg))

	waitFor(t, 10*time.Second, 20*time.Millisecond, "expired lease reclaimed", func() bool {
		return getOutboxRow(t, db, id).PublishedAt != nil
	})

	row := getOutboxRow(t, db, id)
	require.Nil(t, row.ClaimedBy)
	require.Nil(t, row.ClaimedUntil)
}

// Criterion: a publisher that lost its lease cannot write the row status. A
// resumed process must not overwrite the new owner.
func TestPublisherStaleOwnerDoesNotOverwrite(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	sink.SetHandler(func(ctx context.Context, events []outbox.Event) (outbox.BatchResult, error) {
		once.Do(func() { close(started) })
		select {
		case <-release:
			return outbox.BatchResult{Accepted: eventIDs(events)}, nil
		case <-ctx.Done():
			return outbox.BatchResult{}, ctx.Err()
		}
	})

	cfg := fastConfig()
	cfg.SweepInterval = time.Hour

	id := insertEvent(t, db, sampleEvent())
	runPublisher(t, newTestPublisher(t, db, sink, cfg))

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("publisher did not start publishing")
	}

	// Another instance takes the row after the lease expired.
	mustExec(t, db.pool,
		`UPDATE outbox_events SET claimed_by = 'thief', claimed_until = now() + interval '10 minutes' WHERE id = $1`, id)

	close(release)
	waitFor(t, 10*time.Second, 20*time.Millisecond, "first sink call", func() bool {
		return sink.Calls() >= 1
	})
	time.Sleep(300 * time.Millisecond) // let the guarded status write run

	row := getOutboxRow(t, db, id)
	require.Nil(t, row.PublishedAt, "a stale owner must not mark the row published")
	require.Nil(t, row.LastError)
	require.NotNil(t, row.ClaimedBy)
	require.Equal(t, "thief", *row.ClaimedBy)
}

// Criterion: published rows are pruned; unpublished and dead-lettered rows stay.
func TestPublisherPrunesOnlyPublishedRows(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()

	publishedID := insertEvent(t, db, sampleEvent())
	mustExec(t, db.pool, `UPDATE outbox_events SET published_at = now() - interval '2 hours' WHERE id = $1`, publishedID)

	deadID := insertEvent(t, db, sampleEvent())
	mustExec(t, db.pool, `UPDATE outbox_events SET dead_lettered_at = now() - interval '2 hours' WHERE id = $1`, deadID)

	cfg := fastConfig()
	cfg.PruneInterval = 30 * time.Millisecond
	cfg.PruneAfter = time.Hour

	p := newTestPublisher(t, db, sink, cfg)
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "published row pruned", func() bool {
		return countOutbox(t, db, "WHERE id = $1", publishedID) == 0
	})

	require.Zero(t, countOutbox(t, db, "WHERE id = $1", publishedID))
	require.Equal(t, int64(1), countOutbox(t, db, "WHERE id = $1", deadID))
}

// Criterion: several publishers can run against one table without publishing
// the same row twice.
func TestPublisherConcurrentInstances(t *testing.T) {
	db := newMigratedTestDB(t)
	sinkA := newFakeSink()
	sinkB := newFakeSink()

	for i := 0; i < 5; i++ {
		insertEvent(t, db, sampleEvent())
	}

	cfg := fastConfig()
	cfg.BatchSize = 1

	runPublisher(t, newTestPublisher(t, db, sinkA, cfg))
	runPublisher(t, newTestPublisher(t, db, sinkB, cfg))

	waitFor(t, 15*time.Second, 20*time.Millisecond, "all rows published", func() bool {
		return publishedCount(t, db) == 5
	})

	sent := eventsByID(append(sinkA.Batches(), sinkB.Batches()...))
	require.Len(t, sent, 5, "each row must be sent once")
	for id, got := range sent {
		require.Len(t, got, 1, "row %s sent %d times", id, len(got))
	}
}

// Criterion: the documented metrics are registered and updated.
func TestPublisherMetrics(t *testing.T) {
	db := newMigratedTestDB(t)
	sink := newFakeSink()
	sink.SetError(status.Error(codes.Unavailable, "down"))

	cfg := fastConfig()
	cfg.BackoffBase = time.Second
	cfg.BackoffMax = time.Second

	id := insertEvent(t, db, sampleEvent())
	p := newTestPublisher(t, db, sink, cfg)
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "publish error recorded", func() bool {
		return getOutboxRow(t, db, id).LastError != nil
	})
	p.Wake()

	for _, name := range []string{
		"outbox_unpublished_events",
		"outbox_claimed_events",
		"outbox_publish_batch_size",
		"outbox_publish_duration_seconds",
		"outbox_dead_lettered_total",
		"outbox_wakes_total",
		"outbox_prune_deleted_total",
	} {
		require.NotNil(t, metricFamily(t, name), "metric %s must be registered", name)
	}

	require.GreaterOrEqual(t, sampleCount(t, "outbox_publish_batch_size"), uint64(1))
	require.GreaterOrEqual(t, sampleCount(t, "outbox_publish_duration_seconds"), uint64(1))
	require.GreaterOrEqual(t, sampleValue(t, "outbox_unpublished_events", nil), 1.0)
	require.GreaterOrEqual(t, sampleValue(t, "outbox_publish_errors_total", map[string]string{"reason": "unavailable"}), 1.0)
	require.GreaterOrEqual(t, sampleValue(t, "outbox_wakes_total", nil), 1.0)
}

// metricFamily returns a registered metric family by name.
func metricFamily(t *testing.T, name string) *dto.MetricFamily {
	t.Helper()
	fams, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, f := range fams {
		if f.GetName() == name {
			return f
		}
	}
	return nil
}

func sampleCount(t *testing.T, name string) uint64 {
	t.Helper()
	var total uint64
	for _, m := range metricFamily(t, name).GetMetric() {
		total += m.GetHistogram().GetSampleCount()
	}
	return total
}

// sampleValue returns the first sample that has the given labels, or 0.
func sampleValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	fam := metricFamily(t, name)
	if fam == nil {
		return 0
	}
	for _, m := range fam.GetMetric() {
		if !hasLabels(m, labels) {
			continue
		}
		switch {
		case m.GetCounter() != nil:
			return m.GetCounter().GetValue()
		case m.GetGauge() != nil:
			return m.GetGauge().GetValue()
		case m.GetHistogram() != nil:
			return float64(m.GetHistogram().GetSampleCount())
		}
	}
	return 0
}

func hasLabels(m *dto.Metric, labels map[string]string) bool {
	for k, want := range labels {
		found := false
		for _, lp := range m.GetLabel() {
			if lp.GetName() == k && lp.GetValue() == want {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
