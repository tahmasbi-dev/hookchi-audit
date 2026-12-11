package outbox

import (
	"fmt"
	"time"
)

// Config controls the Publisher. Zero values are replaced by the defaults
// shown. Invalid values are rejected by NewPublisher.
type Config struct {
	BatchSize            int           // default 100
	BatchBytes           int           // default 1 << 20 (1 MiB)
	SweepInterval        time.Duration // default 5 * time.Second
	PruneInterval        time.Duration // default 1 * time.Hour
	PruneAfter           time.Duration // default 7 * 24 * time.Hour
	MaxPublishAttempts   int           // default 10
	BackoffBase          time.Duration // default 1 * time.Second
	BackoffMax           time.Duration // default 60 * time.Second
	ShutdownDrainTimeout time.Duration // default 15 * time.Second
	RPCTimeout           time.Duration // default 10 * time.Second
	// ClaimLease is how long a claimed row stays reserved for this publisher.
	// Must be at least RPCTimeout. Default 1 * time.Minute.
	ClaimLease time.Duration
}

// DefaultConfig returns the configuration used for every zero field.
func DefaultConfig() Config {
	return Config{
		BatchSize:            100,
		BatchBytes:           1 << 20,
		SweepInterval:        5 * time.Second,
		PruneInterval:        time.Hour,
		PruneAfter:           7 * 24 * time.Hour,
		MaxPublishAttempts:   10,
		BackoffBase:          time.Second,
		BackoffMax:           60 * time.Second,
		ShutdownDrainTimeout: 15 * time.Second,
		RPCTimeout:           10 * time.Second,
		ClaimLease:           time.Minute,
	}
}

// withDefaults fills zero fields and validates the result.
func (c Config) withDefaults() (Config, error) {
	d := DefaultConfig()
	if c.BatchSize == 0 {
		c.BatchSize = d.BatchSize
	}
	if c.BatchBytes == 0 {
		c.BatchBytes = d.BatchBytes
	}
	if c.SweepInterval == 0 {
		c.SweepInterval = d.SweepInterval
	}
	if c.PruneInterval == 0 {
		c.PruneInterval = d.PruneInterval
	}
	if c.PruneAfter == 0 {
		c.PruneAfter = d.PruneAfter
	}
	if c.MaxPublishAttempts == 0 {
		c.MaxPublishAttempts = d.MaxPublishAttempts
	}
	if c.BackoffBase == 0 {
		c.BackoffBase = d.BackoffBase
	}
	if c.BackoffMax == 0 {
		c.BackoffMax = d.BackoffMax
	}
	if c.ShutdownDrainTimeout == 0 {
		c.ShutdownDrainTimeout = d.ShutdownDrainTimeout
	}
	if c.RPCTimeout == 0 {
		c.RPCTimeout = d.RPCTimeout
	}
	if c.ClaimLease == 0 {
		c.ClaimLease = d.ClaimLease
	}

	switch {
	case c.BatchSize < 0:
		return Config{}, fmt.Errorf("outbox: BatchSize must be positive, got %d", c.BatchSize)
	case c.BatchBytes < 0:
		return Config{}, fmt.Errorf("outbox: BatchBytes must be positive, got %d", c.BatchBytes)
	case c.SweepInterval < 0:
		return Config{}, fmt.Errorf("outbox: SweepInterval must be positive, got %s", c.SweepInterval)
	case c.PruneInterval < 0:
		return Config{}, fmt.Errorf("outbox: PruneInterval must be positive, got %s", c.PruneInterval)
	case c.PruneAfter < 0:
		return Config{}, fmt.Errorf("outbox: PruneAfter must be positive, got %s", c.PruneAfter)
	case c.MaxPublishAttempts < 0:
		return Config{}, fmt.Errorf("outbox: MaxPublishAttempts must be positive, got %d", c.MaxPublishAttempts)
	case c.BackoffBase < 0:
		return Config{}, fmt.Errorf("outbox: BackoffBase must be positive, got %s", c.BackoffBase)
	case c.BackoffMax < 0:
		return Config{}, fmt.Errorf("outbox: BackoffMax must be positive, got %s", c.BackoffMax)
	case c.BackoffMax < c.BackoffBase:
		return Config{}, fmt.Errorf("outbox: BackoffMax (%s) must not be smaller than BackoffBase (%s)", c.BackoffMax, c.BackoffBase)
	case c.ShutdownDrainTimeout < 0:
		return Config{}, fmt.Errorf("outbox: ShutdownDrainTimeout must be positive, got %s", c.ShutdownDrainTimeout)
	case c.RPCTimeout < 0:
		return Config{}, fmt.Errorf("outbox: RPCTimeout must be positive, got %s", c.RPCTimeout)
	case c.ClaimLease < 0:
		return Config{}, fmt.Errorf("outbox: ClaimLease must be positive, got %s", c.ClaimLease)
	case c.ClaimLease < c.RPCTimeout:
		return Config{}, fmt.Errorf("outbox: ClaimLease (%s) must not be smaller than RPCTimeout (%s)", c.ClaimLease, c.RPCTimeout)
	}
	return c, nil
}
