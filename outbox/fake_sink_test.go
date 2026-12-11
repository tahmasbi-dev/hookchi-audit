package outbox_test

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/tahmasbi-dev/hookchi-audit/outbox"
)

// fakeSink is the test seam. It never imports outbox/grpcsink.
type fakeSink struct {
	mu        sync.Mutex
	calls     int
	batches   [][]outbox.Event
	times     []time.Time
	err       error
	onPublish func(context.Context, []outbox.Event) (outbox.BatchResult, error)
}

func newFakeSink() *fakeSink { return &fakeSink{} }

func (f *fakeSink) PublishBatch(ctx context.Context, events []outbox.Event) (outbox.BatchResult, error) {
	f.mu.Lock()
	f.calls++
	f.times = append(f.times, time.Now())
	f.batches = append(f.batches, append([]outbox.Event(nil), events...))
	handler := f.onPublish
	err := f.err
	f.mu.Unlock()

	if handler != nil {
		return handler(ctx, events)
	}
	if err != nil {
		return outbox.BatchResult{}, err
	}
	return outbox.BatchResult{Accepted: eventIDs(events)}, nil
}

func (f *fakeSink) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeSink) Batches() [][]outbox.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]outbox.Event, len(f.batches))
	copy(out, f.batches)
	return out
}

func (f *fakeSink) Batch(i int) []outbox.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]outbox.Event, len(f.batches[i]))
	copy(out, f.batches[i])
	return out
}

func (f *fakeSink) AttemptTimes() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]time.Time, len(f.times))
	copy(out, f.times)
	return out
}

func (f *fakeSink) SetError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakeSink) SetHandler(h func(context.Context, []outbox.Event) (outbox.BatchResult, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onPublish = h
}

func eventIDs(events []outbox.Event) []uuid.UUID {
	ids := make([]uuid.UUID, len(events))
	for i, e := range events {
		ids[i] = e.ID
	}
	return ids
}
