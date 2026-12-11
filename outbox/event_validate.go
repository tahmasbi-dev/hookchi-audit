package outbox

import (
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
)

const (
	actorTypeUser   = "user"
	actorTypeSystem = "system"
	actorTypeAPIKey = "api_key"
)

// validateEvent checks the fields the outbox schema requires to be non-null.
func validateEvent(e Event) error {
	if e.TenantID == uuid.Nil {
		return fmt.Errorf("outbox: TenantID is required")
	}
	if e.ActorType == "" {
		return fmt.Errorf("outbox: ActorType is required")
	}
	switch e.ActorType {
	case actorTypeUser, actorTypeSystem, actorTypeAPIKey:
	default:
		return fmt.Errorf("outbox: ActorType %q is not one of user, system, api_key", e.ActorType)
	}
	if e.Action == "" {
		return fmt.Errorf("outbox: Action is required")
	}
	if e.ResourceType == "" {
		return fmt.Errorf("outbox: ResourceType is required")
	}
	return nil
}

// marshalJSON returns SQL NULL (nil) for a nil value instead of the JSON
// literal null.
func marshalJSON(v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("outbox: marshal JSON: %w", err)
	}
	return b, nil
}
