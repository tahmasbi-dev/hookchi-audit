package outbox

import (
	"context"

	"github.com/google/uuid"
)

// RejectedEvent is one event the Audit Service refused for semantic reasons
// (for example invalid JSON or an unknown tenant). It is not an infrastructure
// failure and must not be retried as-is forever.
type RejectedEvent struct {
	ID     uuid.UUID
	Reason string
}

// BatchResult is the per-event outcome of a PublishBatch call.
type BatchResult struct {
	Accepted []uuid.UUID
	Rejected []RejectedEvent
}

// Sink is the transport. Implementations must return an error only for
// infrastructure failures (network, timeout, service unavailable). Per-event
// semantic failures go in BatchResult.Rejected.
type Sink interface {
	PublishBatch(ctx context.Context, events []Event) (BatchResult, error)
}
