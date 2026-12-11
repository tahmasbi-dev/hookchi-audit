package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const missingFromResponse = "missing from response"

// requiredColumns is the frozen outbox_events contract. NewPublisher refuses to
// start when any of them is missing.
var requiredColumns = []string{
	"id", "tenant_id", "actor_id", "actor_type", "action", "resource_type",
	"resource_id", "before", "after", "ip", "user_agent", "occurred_at",
	"created_at", "published_at", "publish_attempts", "last_error",
	"claimed_by", "claimed_until", "dead_lettered_at",
}

// Publisher claims unpublished rows from outbox_events and pushes them to the
// Audit Service through a Sink. One Publisher must be run as one goroutine;
// several Publisher instances may run against the same database.
type Publisher struct {
	pool   *pgxpool.Pool
	sink   Sink
	cfg    Config
	logger zerolog.Logger
	m      metrics

	wake chan struct{}

	// nextDrain is only touched by the Run goroutine.
	nextDrain time.Time
}

// NewPublisher validates the schema and returns a ready-to-run Publisher.
// Returns an error if outbox_events is missing a required column.
//
// NewPublisher never runs DDL. Apply the embedded migrations with
// golang-migrate before the service starts.
func NewPublisher(pool *pgxpool.Pool, sink Sink, cfg Config, logger zerolog.Logger) (*Publisher, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if pool == nil {
		return nil, errors.New("outbox: nil pgxpool")
	}
	if sink == nil {
		return nil, errors.New("outbox: nil Sink")
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.RPCTimeout)
	defer cancel()
	if err := checkSchema(ctx, pool); err != nil {
		return nil, err
	}

	return &Publisher{
		pool:   pool,
		sink:   sink,
		cfg:    cfg,
		logger: logger.With().Str("component", "outbox-publisher").Logger(),
		m:      registerMetrics(),
		wake:   make(chan struct{}, 1),
	}, nil
}

// checkSchema reads information_schema only. It must never change the database.
func checkSchema(ctx context.Context, pool *pgxpool.Pool) error {
	const q = `SELECT coalesce(array_agg(column_name), '{}')
	           FROM information_schema.columns
	           WHERE table_schema = current_schema() AND table_name = 'outbox_events'`
	var found []string
	if err := pool.QueryRow(ctx, q).Scan(&found); err != nil {
		return fmt.Errorf("outbox: schema check: %w", err)
	}
	if len(found) == 0 {
		return fmt.Errorf("outbox: table outbox_events not found: run migrations with golang-migrate before starting (see outbox.Migrations)")
	}

	present := make(map[string]bool, len(found))
	for _, col := range found {
		present[col] = true
	}
	for _, col := range requiredColumns {
		if !present[col] {
			return fmt.Errorf("outbox: outbox_events is missing column %q: run migrations with golang-migrate before starting (see outbox.Migrations)", col)
		}
	}
	return nil
}

// Wake asks the publisher to drain immediately. It never blocks: concurrent
// calls coalesce into at most one pending signal.
func (p *Publisher) Wake() {
	select {
	case p.wake <- struct{}{}:
		p.m.wakes.WithLabelValues("delivered").Inc()
	default:
		p.m.wakes.WithLabelValues("coalesced").Inc()
	}
}

// Run blocks until ctx is cancelled. It drains once at startup to recover rows
// stranded by a previous crash, then drains on Wake, on every sweep tick, and
// once more (best effort) during shutdown.
//
// One drain keeps claiming while batches come back full, so a backlog larger
// than one batch does not wait for the next sweep tick.
//
// Run must be called from one goroutine. Use one Publisher per goroutine.
func (p *Publisher) Run(ctx context.Context) {
	p.drainOnce(ctx)

	ticker := time.NewTicker(p.cfg.SweepInterval)
	pruneTicker := time.NewTicker(p.cfg.PruneInterval)
	defer ticker.Stop()
	defer pruneTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			drainCtx, cancel := context.WithTimeout(context.Background(), p.cfg.ShutdownDrainTimeout)
			p.drainOnce(drainCtx)
			cancel()
			p.logger.Info().Msg("outbox: publisher stopped")
			return
		case <-ticker.C:
		case <-p.wake:
		case <-pruneTicker.C:
			p.prune(ctx)
			continue
		}
		p.drainOnce(ctx)
	}
}

// drainOnce publishes batches until the queue is empty. A full batch means
// more rows probably wait, so the next batch is claimed at once. A failed or
// rejected batch ends the drain; the sweep tick or Wake starts the next try.
func (p *Publisher) drainOnce(ctx context.Context) {
	if p.inBackoff() {
		p.logger.Debug().Msg("outbox: drain skipped, backoff active")
		return
	}
	for ctx.Err() == nil {
		full, err := p.drain(ctx)
		if err != nil {
			if ctx.Err() != nil {
				p.logger.Debug().Err(err).Msg("outbox: drain stopped because context ended")
				return
			}
			p.logger.Error().Err(err).Msg("outbox: drain failed")
			return
		}
		if !full {
			break
		}
	}
	// Best effort: a cancelled context makes this a no-op debug log.
	p.refreshGauges(ctx)
}

// drain claims one batch with a short lease and publishes it. No transaction
// or row lock stays open during the RPC. It reports whether the claim was full
// and clean, which means the caller can claim again right away.
func (p *Publisher) drain(ctx context.Context) (bool, error) {
	owner := uuid.NewString()

	claimCtx, claimCancel := context.WithTimeout(context.WithoutCancel(ctx), p.cfg.ShutdownDrainTimeout)
	defer claimCancel()

	rows, full, err := p.claimBatch(claimCtx, owner)
	if err != nil {
		return false, err
	}
	if len(rows) == 0 {
		return false, nil
	}

	events := make([]Event, len(rows))
	for i, r := range rows {
		events[i] = toEvent(r)
	}

	// Detach from ctx so an in-flight batch is not aborted by shutdown; the
	// RPC timeout still bounds it.
	publishCtx, publishCancel := context.WithTimeout(context.WithoutCancel(ctx), p.cfg.RPCTimeout)
	start := time.Now()
	res, publishErr := p.sink.PublishBatch(publishCtx, events)
	publishCancel()
	p.m.publishLatency.Observe(time.Since(start).Seconds())
	p.m.publishBatch.Observe(float64(len(events)))

	dbCtx, dbCancel := context.WithTimeout(context.WithoutCancel(ctx), p.cfg.ShutdownDrainTimeout)
	defer dbCancel()

	if publishErr != nil {
		if err := p.recordFailure(dbCtx, rows, owner, publishErr); err != nil {
			return false, err
		}
		next := p.setBackoff(maxAttempts(rows) + 1)
		reason := errorReason(publishErr)
		p.m.publishErrors.WithLabelValues(reason).Inc()
		p.logger.Warn().
			Err(publishErr).
			Str("reason", reason).
			Int("events", len(events)).
			Time("next_attempt_at", next).
			Msg("outbox: publish failed, backing off")
		return false, nil
	}

	accepted, rejected := reconcile(rows, res)
	if err := p.recordSuccess(dbCtx, accepted, rejected, owner); err != nil {
		return false, err
	}
	p.clearBackoff()

	p.logger.Debug().
		Int("events", len(events)).
		Int("accepted", len(accepted)).
		Int("rejected", len(rejected)).
		Dur("duration", time.Since(start)).
		Msg("outbox: batch published")

	// A rejection means the Audit Service is refusing events. One more claim
	// would hit the same rows again, so end the drain and let the next tick
	// retry them.
	return full && len(rejected) == 0, nil
}

// claimBatch selects rows, trims the batch, marks the kept rows with this
// owner and a lease, then commits. The select locks rows only for these few
// statements; after the commit the lease keeps other publishers away.
//
// full reports that the select returned BatchSize rows, so more rows are
// probably waiting. The bytes limit may trim the returned rows below that.
func (p *Publisher) claimBatch(ctx context.Context, owner string) ([]claimRow, bool, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("outbox: begin claim: %w", err)
	}
	defer rollback(tx)

	rows, err := claim(ctx, tx, p.cfg.BatchSize)
	if err != nil {
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	full := len(rows) == p.cfg.BatchSize

	rows = limitBatch(rows, p.cfg.BatchBytes)
	if err := markClaimed(ctx, tx, rows, owner, p.cfg.ClaimLease); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("outbox: commit claim: %w", err)
	}
	return rows, full, nil
}

// recordFailure stores a transport error and releases the lease, but only for
// rows this owner still holds.
func (p *Publisher) recordFailure(ctx context.Context, rows []claimRow, owner string, publishErr error) error {
	ids := make([]uuid.UUID, len(rows))
	for i, r := range rows {
		ids[i] = r.ID
	}

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("outbox: begin failure update: %w", err)
	}
	defer rollback(tx)

	if _, err := tx.Exec(ctx,
		`UPDATE outbox_events
		 SET publish_attempts = publish_attempts + 1,
		     last_error = $1,
		     claimed_by = NULL,
		     claimed_until = NULL
		 WHERE id = ANY($2) AND claimed_by = $3`,
		publishErr.Error(), ids, owner); err != nil {
		return fmt.Errorf("outbox: record publish failure: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("outbox: commit publish failure: %w", err)
	}
	return nil
}

// recordSuccess stores the per-event result in one short transaction. Rows
// that another publisher took over after lease expiry are left untouched.
func (p *Publisher) recordSuccess(ctx context.Context, accepted []uuid.UUID, rejected []RejectedEvent, owner string) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("outbox: begin result update: %w", err)
	}
	defer rollback(tx)

	if len(accepted) > 0 {
		if _, err := tx.Exec(ctx,
			`UPDATE outbox_events
			 SET published_at = now(),
			     last_error = NULL,
			     claimed_by = NULL,
			     claimed_until = NULL
			 WHERE id = ANY($1) AND claimed_by = $2`, accepted, owner); err != nil {
			return fmt.Errorf("outbox: mark published: %w", err)
		}
	}

	for _, rej := range rejected {
		if err := p.recordRejection(ctx, tx, rej, owner); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("outbox: commit published batch: %w", err)
	}
	return nil
}

func rollback(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx) // a no-op after Commit
}

// recordRejection counts one semantic rejection and dead-letters the row when
// it reaches MaxPublishAttempts. It only touches rows this owner still holds.
func (p *Publisher) recordRejection(ctx context.Context, tx pgx.Tx, rej RejectedEvent, owner string) error {
	var deadLettered bool
	err := tx.QueryRow(ctx,
		`UPDATE outbox_events
		 SET publish_attempts = publish_attempts + 1,
		     last_error = $2,
		     dead_lettered_at = CASE WHEN publish_attempts + 1 >= $3 THEN now() ELSE dead_lettered_at END,
		     claimed_by = NULL,
		     claimed_until = NULL
		 WHERE id = $1 AND claimed_by = $4
		 RETURNING publish_attempts >= $3`,
		rej.ID, rej.Reason, p.cfg.MaxPublishAttempts, owner).Scan(&deadLettered)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("outbox: record rejection for %s: %w", rej.ID, err)
	}
	if deadLettered {
		p.m.deadLettered.Inc()
		p.logger.Warn().
			Str("event_id", rej.ID.String()).
			Str("last_error", rej.Reason).
			Msg("outbox: event dead-lettered")
	}
	return nil
}

func (p *Publisher) prune(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	tag, err := p.pool.Exec(ctx,
		`DELETE FROM outbox_events WHERE published_at IS NOT NULL
		 AND published_at < now() - make_interval(secs => $1)`,
		p.cfg.PruneAfter.Seconds())
	if err != nil {
		if ctx.Err() == nil {
			p.logger.Error().Err(err).Msg("outbox: prune failed")
		}
		return
	}
	if n := tag.RowsAffected(); n > 0 {
		p.m.pruneDeleted.Add(float64(n))
		p.logger.Debug().Int64("deleted", n).Msg("outbox: pruned published rows")
	}
}

// refreshGauges updates the backlog size and the number of live leases.
func (p *Publisher) refreshGauges(ctx context.Context) {
	var unpublished, claimed int64
	err := p.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE published_at IS NULL AND dead_lettered_at IS NULL),
		       count(*) FILTER (WHERE published_at IS NULL AND dead_lettered_at IS NULL
		                        AND claimed_until > now())
		FROM outbox_events`).Scan(&unpublished, &claimed)
	if err != nil {
		p.logger.Debug().Err(err).Msg("outbox: count rows failed")
		return
	}
	p.m.unpublished.Set(float64(unpublished))
	p.m.claimed.Set(float64(claimed))
}

// limitBatch drops trailing rows that would exceed maxBytes. The first row is
// always kept so one oversized event cannot block the queue.
func limitBatch(rows []claimRow, maxBytes int) []claimRow {
	size := 0
	for i, r := range rows {
		size += rowSize(r)
		if i > 0 && size > maxBytes {
			return rows[:i]
		}
	}
	return rows
}

func rowSize(r claimRow) int {
	n := 64 + len(r.ActorType) + len(r.Action) + len(r.ResourceType) + len(r.Before) + len(r.After)
	for _, s := range []*string{r.ActorID, r.ResourceID, r.IP, r.UserAgent} {
		if s != nil {
			n += len(*s)
		}
	}
	return n
}

func toEvent(r claimRow) Event {
	return Event{
		ID:           r.ID,
		TenantID:     r.TenantID,
		ActorID:      deref(r.ActorID),
		ActorType:    r.ActorType,
		Action:       r.Action,
		ResourceType: r.ResourceType,
		ResourceID:   deref(r.ResourceID),
		Before:       jsonBytes(r.Before),
		After:        jsonBytes(r.After),
		IP:           deref(r.IP),
		UserAgent:    deref(r.UserAgent),
		OccurredAt:   r.OccurredAt,
	}
}

// jsonBytes keeps the column payload as raw JSON. When the event is
// re-serialized by the sink it stays byte-identical to the stored value.
func jsonBytes(b []byte) any {
	if b == nil {
		return nil
	}
	return json.RawMessage(b)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func maxAttempts(rows []claimRow) int {
	max := 0
	for _, r := range rows {
		if r.PublishAttempts > max {
			max = r.PublishAttempts
		}
	}
	return max
}

// reconcile maps a Sink response to the claimed rows. Ids that are not in the
// batch are ignored. Events missing from both response lists are rejected.
func reconcile(rows []claimRow, res BatchResult) ([]uuid.UUID, []RejectedEvent) {
	inBatch := make(map[uuid.UUID]bool, len(rows))
	for _, r := range rows {
		inBatch[r.ID] = true
	}

	seen := make(map[uuid.UUID]bool, len(rows))
	accepted := make([]uuid.UUID, 0, len(res.Accepted))
	for _, id := range res.Accepted {
		if !inBatch[id] || seen[id] {
			continue
		}
		seen[id] = true
		accepted = append(accepted, id)
	}

	rejected := make([]RejectedEvent, 0, len(res.Rejected))
	for _, r := range res.Rejected {
		if !inBatch[r.ID] || seen[r.ID] {
			continue
		}
		seen[r.ID] = true
		reason := r.Reason
		if reason == "" {
			reason = "rejected"
		}
		rejected = append(rejected, RejectedEvent{ID: r.ID, Reason: reason})
	}

	for _, r := range rows {
		if !seen[r.ID] {
			rejected = append(rejected, RejectedEvent{ID: r.ID, Reason: missingFromResponse})
		}
	}
	return accepted, rejected
}

func errorReason(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "network"
	}
	switch status.Code(err) {
	case codes.Unavailable:
		return "unavailable"
	case codes.DeadlineExceeded, codes.Canceled:
		return "network"
	default:
		return "unknown"
	}
}

// backoff(n) = min(BackoffBase * 2^(n-1), BackoffMax) * (1 + rand(-0.2, +0.2)).
func (p *Publisher) backoff(n int) time.Duration {
	if n < 1 {
		n = 1
	}
	d := p.cfg.BackoffBase
	for i := 1; i < n && d < p.cfg.BackoffMax; i++ {
		d *= 2
	}
	if d > p.cfg.BackoffMax {
		d = p.cfg.BackoffMax
	}
	jitter := 1 + (rand.Float64()*0.4 - 0.2) //nolint:gosec // jitter is not security-sensitive
	return time.Duration(float64(d) * jitter)
}

func (p *Publisher) setBackoff(attempt int) time.Time {
	p.nextDrain = time.Now().Add(p.backoff(attempt))
	return p.nextDrain
}

func (p *Publisher) inBackoff() bool {
	return time.Now().Before(p.nextDrain)
}

func (p *Publisher) clearBackoff() {
	p.nextDrain = time.Time{}
}
