package outbox_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"github.com/tahmasbi-dev/hookchi-audit/outbox"
	"github.com/tahmasbi-dev/hookchi-audit/outbox/grpcsink"
	auditv1 "github.com/tahmasbi-dev/hookchi-contracts/gen/go/audit/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// recordingAuditServer is a small Audit Service for the end-to-end test. It
// stores each event once, like ON CONFLICT (id) DO NOTHING.
type recordingAuditServer struct {
	auditv1.UnimplementedAuditServiceServer

	mu       sync.Mutex
	batches  []*auditv1.PublishBatchRequest
	stored   map[string]*auditv1.AuditEvent
	failNext int
	calls    []time.Time
}

func (s *recordingAuditServer) PublishBatch(_ context.Context, req *auditv1.PublishBatchRequest) (*auditv1.PublishBatchResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls = append(s.calls, time.Now())
	s.batches = append(s.batches, req)
	if s.failNext > 0 {
		s.failNext--
		return nil, fmt.Errorf("recording server: %w", status.Error(codes.Unavailable, "audit service down"))
	}
	resp := &auditv1.PublishBatchResponse{}
	for _, e := range req.GetEvents() {
		if _, ok := s.stored[e.GetId()]; !ok {
			s.stored[e.GetId()] = e
		}
		resp.Accepted = append(resp.Accepted, e.GetId())
	}
	return resp, nil
}

func (s *recordingAuditServer) callTimes() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.calls...)
}

func (s *recordingAuditServer) snapshot() ([]*auditv1.PublishBatchRequest, map[string]*auditv1.AuditEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()

	batches := append([]*auditv1.PublishBatchRequest(nil), s.batches...)
	stored := make(map[string]*auditv1.AuditEvent, len(s.stored))
	for id, e := range s.stored {
		stored[id] = e
	}
	return batches, stored
}

// Criterion: the whole path works. An outbox row is claimed, sent through
// grpcsink over a real TCP connection, and stored by the Audit Service with
// every proto field filled in.
func TestEndToEndGRPCPublish(t *testing.T) {
	db := newMigratedTestDB(t)

	auditSrv := &recordingAuditServer{stored: map[string]*auditv1.AuditEvent{}}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcSrv := grpc.NewServer()
	auditv1.RegisterAuditServiceServer(grpcSrv, auditSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(func() {
		grpcSrv.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	e := sampleEvent()
	e.OccurredAt = time.Date(2026, 5, 6, 7, 8, 9, 123456000, time.UTC)
	id := insertEvent(t, db, e)

	cfg := fastConfig()
	cfg.SweepInterval = time.Hour

	p, err := outbox.NewPublisher(db.pool, grpcsink.New(auditv1.NewAuditServiceClient(conn)), cfg, zerolog.Nop())
	require.NoError(t, err)
	runPublisher(t, p)

	waitFor(t, 10*time.Second, 20*time.Millisecond, "row published", func() bool {
		return getOutboxRow(t, db, id).PublishedAt != nil
	})

	batches, stored := auditSrv.snapshot()
	require.Len(t, batches, 1, "one drain must make one RPC")
	require.NotEmpty(t, batches[0].GetBatchId())
	_, err = uuid.Parse(batches[0].GetBatchId())
	require.NoError(t, err, "batch_id must be a UUID")

	require.Len(t, stored, 1)
	got := stored[id.String()]
	require.NotNil(t, got, "the Audit Service must store the outbox id")

	require.Equal(t, id.String(), got.GetId())
	require.Equal(t, e.TenantID.String(), got.GetTenantId())
	require.Equal(t, e.ActorID, got.GetActorId())
	require.Equal(t, e.ActorType, got.GetActorType())
	require.Equal(t, e.Action, got.GetAction())
	require.Equal(t, e.ResourceType, got.GetResourceType())
	require.Equal(t, e.ResourceID, got.GetResourceId())
	require.Equal(t, e.IP, got.GetIp())
	require.Equal(t, e.UserAgent, got.GetUserAgent())
	require.JSONEq(t, `{"ok":false}`, string(got.GetBeforeJson()))
	require.JSONEq(t, `{"ok":true,"roles":["admin"]}`, string(got.GetAfterJson()))
	require.True(t, e.OccurredAt.Equal(got.GetOccurredAt().AsTime()),
		"occurred_at must survive the round trip")
}

// Criterion: an Unavailable status from the real gRPC server is recorded, the
// publisher waits for the backoff, then the retry publishes the row.
func TestEndToEndGRPCRetryAfterUnavailable(t *testing.T) {
	db := newMigratedTestDB(t)

	const backoff = 300 * time.Millisecond

	auditSrv := &recordingAuditServer{stored: map[string]*auditv1.AuditEvent{}, failNext: 1}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcSrv := grpc.NewServer()
	auditv1.RegisterAuditServiceServer(grpcSrv, auditSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(func() {
		grpcSrv.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	e := sampleEvent()
	id := insertEvent(t, db, e)

	cfg := fastConfig()
	cfg.BackoffBase = backoff
	cfg.BackoffMax = backoff

	p, err := outbox.NewPublisher(db.pool, grpcsink.New(auditv1.NewAuditServiceClient(conn)), cfg, zerolog.Nop())
	require.NoError(t, err)
	runPublisher(t, p)

	// The first RPC fails with Unavailable and the error is stored on the row.
	waitFor(t, 10*time.Second, 20*time.Millisecond, "publish error recorded", func() bool {
		return getOutboxRow(t, db, id).LastError != nil
	})
	failed := getOutboxRow(t, db, id)
	require.Nil(t, failed.PublishedAt)
	require.Equal(t, 1, failed.PublishAttempts)
	require.Contains(t, *failed.LastError, "audit service down")

	// The second RPC succeeds and the row is published.
	waitFor(t, 10*time.Second, 20*time.Millisecond, "row published after retry", func() bool {
		return getOutboxRow(t, db, id).PublishedAt != nil
	})

	done := getOutboxRow(t, db, id)
	require.Nil(t, done.LastError, "success must clear last_error")
	require.Equal(t, 1, done.PublishAttempts)

	batches, stored := auditSrv.snapshot()
	require.Len(t, batches, 2, "one failed attempt and one retry")
	require.NotEqual(t, batches[0].GetBatchId(), batches[1].GetBatchId(),
		"every attempt must carry a fresh batch_id")
	require.Len(t, stored, 1)
	require.NotNil(t, stored[id.String()])

	times := auditSrv.callTimes()
	require.Len(t, times, 2)
	gap := times[1].Sub(times[0])
	require.GreaterOrEqual(t, gap, 200*time.Millisecond,
		"retry must wait for the jittered backoff, got %s", gap)
}
