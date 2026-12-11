package outbox_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/tahmasbi-dev/hookchi-audit/outbox"
)

// Criterion: several publisher instances, running at the same time against one
// real Postgres table, deliver every event exactly once. The lease claim is
// the only thing that separates the instances.
func TestPublisherStressExactlyOnce(t *testing.T) {
	db := newMigratedTestDB(t)

	const (
		publishers = 6
		rows       = 300
		batchSize  = 10
	)

	ids := make([]uuid.UUID, rows)
	for i := range ids {
		ids[i] = insertEvent(t, db, sampleEvent())
	}

	// One sink records the deliveries of every publisher. The barrier holds
	// the first call of each publisher until all of them are inside the RPC,
	// so all leases are live at the same moment.
	var inFlight atomic.Int32
	release := make(chan struct{})
	shared := newFakeSink()
	shared.SetHandler(func(ctx context.Context, events []outbox.Event) (outbox.BatchResult, error) {
		if inFlight.Add(1) == publishers {
			close(release)
		}
		select {
		case <-release:
		case <-ctx.Done():
			return outbox.BatchResult{}, ctx.Err()
		}
		return outbox.BatchResult{Accepted: eventIDs(events)}, nil
	})

	cfg := fastConfig()
	cfg.BatchSize = batchSize
	cfg.SweepInterval = 5 * time.Millisecond
	cfg.RPCTimeout = 20 * time.Second // wide enough for the barrier

	stops := make([]func(), publishers)
	for i := range stops {
		stops[i] = runPublisher(t, newTestPublisher(t, db, shared, cfg))
	}

	waitFor(t, 60*time.Second, 20*time.Millisecond, "all rows published", func() bool {
		return publishedCount(t, db) == rows
	})
	for _, stop := range stops {
		stop()
	}

	delivered := eventsByID(shared.Batches())
	require.Len(t, delivered, rows, "the sink must see every row")
	for _, id := range ids {
		require.Len(t, delivered[id], 1, "event %s must be sent exactly once", id)
	}

	require.EqualValues(t, rows, countOutbox(t, db, "WHERE published_at IS NOT NULL"))
	require.Zero(t, countOutbox(t, db, "WHERE publish_attempts <> 0"), "no row may be retried")
	require.Zero(t, countOutbox(t, db, "WHERE claimed_by IS NOT NULL"), "no lease may survive the run")
	require.Zero(t, countOutbox(t, db, "WHERE dead_lettered_at IS NOT NULL"))
}
