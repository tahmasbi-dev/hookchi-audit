package outbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Record inserts one outbox row into the caller's transaction.
// Returns the row's id (which becomes the audit_log.id on the Audit Service side).
//
// Record only writes to Postgres. It does not touch the network and does not
// wake the publisher; call Publisher.Wake after the transaction commits.
func Record(ctx context.Context, tx pgx.Tx, e Event) (uuid.UUID, error) {
	ids, err := RecordMany(ctx, tx, []Event{e})
	if err != nil {
		return uuid.Nil, err
	}
	return ids[0], nil
}

// RecordMany inserts N rows in one INSERT statement inside the caller's
// transaction and returns their ids in the same order.
func RecordMany(ctx context.Context, tx pgx.Tx, events []Event) ([]uuid.UUID, error) {
	if tx == nil {
		return nil, errors.New("outbox: RecordMany called with a nil transaction")
	}
	if len(events) == 0 {
		return []uuid.UUID{}, nil
	}

	args := make([]any, 0, len(events)*11)
	var q strings.Builder
	q.WriteString(`INSERT INTO outbox_events
    (tenant_id, actor_id, actor_type, action, resource_type, resource_id, before, after, ip, user_agent, occurred_at)
VALUES `)

	for i, e := range events {
		if err := validateEvent(e); err != nil {
			return nil, err
		}
		before, err := marshalJSON(e.Before)
		if err != nil {
			return nil, fmt.Errorf("outbox: event %d: before: %w", i, err)
		}
		after, err := marshalJSON(e.After)
		if err != nil {
			return nil, fmt.Errorf("outbox: event %d: after: %w", i, err)
		}
		occurredAt := e.OccurredAt
		if occurredAt.IsZero() {
			occurredAt = time.Now()
		}

		if i > 0 {
			q.WriteString(", ")
		}
		base := i * 11
		fmt.Fprintf(&q, "($%d, $%d, $%d, $%d, $%d, $%d, $%d, $%d, $%d, $%d, $%d)",
			base+1, base+2, base+3, base+4, base+5, base+6, base+7, base+8, base+9, base+10, base+11)

		args = append(args,
			e.TenantID,
			nullIfEmpty(e.ActorID),
			e.ActorType,
			e.Action,
			e.ResourceType,
			nullIfEmpty(e.ResourceID),
			before,
			after,
			nullIfEmpty(e.IP),
			nullIfEmpty(e.UserAgent),
			occurredAt,
		)
	}
	q.WriteString(" RETURNING id")

	rows, err := tx.Query(ctx, q.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("outbox: insert events: %w", err)
	}
	defer rows.Close()

	ids := make([]uuid.UUID, 0, len(events))
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("outbox: scan inserted id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: read inserted ids: %w", err)
	}
	if len(ids) != len(events) {
		return nil, fmt.Errorf("outbox: inserted %d rows, expected %d", len(ids), len(events))
	}
	return ids, nil
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
