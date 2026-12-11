package outbox

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// claimRow is one claimed outbox row.
type claimRow struct {
	ID              uuid.UUID
	TenantID        uuid.UUID
	ActorID         *string
	ActorType       string
	Action          string
	ResourceType    string
	ResourceID      *string
	Before          []byte
	After           []byte
	IP              *string
	UserAgent       *string
	OccurredAt      time.Time
	PublishAttempts int
}

// claim selects up to limit unpublished rows and locks them for the duration
// of tx. Rows locked by another publisher are skipped, so several instances
// can run safely.
func claim(ctx context.Context, tx pgx.Tx, limit int) ([]claimRow, error) {
	const q = `
SELECT id, tenant_id, actor_id, actor_type, action, resource_type, resource_id,
       before, after, ip, user_agent, occurred_at, publish_attempts
FROM outbox_events
WHERE published_at IS NULL AND dead_lettered_at IS NULL
ORDER BY created_at, id
LIMIT $1
FOR UPDATE SKIP LOCKED`

	rows, err := tx.Query(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("outbox: claim rows: %w", err)
	}
	defer rows.Close()

	var out []claimRow
	for rows.Next() {
		var r claimRow
		if err := rows.Scan(
			&r.ID,
			&r.TenantID,
			&r.ActorID,
			&r.ActorType,
			&r.Action,
			&r.ResourceType,
			&r.ResourceID,
			&r.Before,
			&r.After,
			&r.IP,
			&r.UserAgent,
			&r.OccurredAt,
			&r.PublishAttempts,
		); err != nil {
			return nil, fmt.Errorf("outbox: scan row: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: read claimed rows: %w", err)
	}
	return out, nil
}
