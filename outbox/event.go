package outbox

import (
	"time"

	"github.com/google/uuid"
)

// Event is one audit event to be written to the outbox and later published to
// the Audit Service.
//
// TenantID is required. Before and After are optional values that must be
// JSON-marshalable (or json.RawMessage); nil is stored as SQL NULL. OccurredAt
// defaults to time.Now() when it is the zero time.
type Event struct {
	// ID is the outbox row id and the Audit Service idempotency key. It is set
	// by the Publisher when it converts a claimed row. Leave it zero when
	// calling Record; Postgres generates it.
	ID           uuid.UUID
	TenantID     uuid.UUID
	ActorID      string
	ActorType    string // "user" | "system" | "api_key"
	Action       string
	ResourceType string
	ResourceID   string
	Before       any
	After        any
	IP           string
	UserAgent    string
	OccurredAt   time.Time // zero means time.Now() at write
}
