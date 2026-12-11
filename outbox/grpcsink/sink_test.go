package grpcsink_test

import (
	"context"
	"encoding/json"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/tahmasbi-dev/hookchi-audit/outbox"
	"github.com/tahmasbi-dev/hookchi-audit/outbox/grpcsink"
	auditv1 "github.com/tahmasbi-dev/hookchi-contracts/gen/go/audit/v1"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type stubServer struct {
	auditv1.UnimplementedAuditServiceServer

	mu   sync.Mutex
	req  *auditv1.PublishBatchRequest
	resp *auditv1.PublishBatchResponse
	err  error
}

func (s *stubServer) PublishBatch(_ context.Context, req *auditv1.PublishBatchRequest) (*auditv1.PublishBatchResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.req = req
	if s.err != nil {
		return nil, s.err
	}
	if s.resp != nil {
		return s.resp, nil
	}
	resp := &auditv1.PublishBatchResponse{}
	for _, e := range req.GetEvents() {
		resp.Accepted = append(resp.Accepted, e.GetId())
	}
	return resp, nil
}

func (s *stubServer) lastRequest() *auditv1.PublishBatchRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.req
}

func (s *stubServer) setResponse(resp *auditv1.PublishBatchResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resp = resp
}

func (s *stubServer) setError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func newTestSink(t *testing.T) (outbox.Sink, *stubServer) {
	t.Helper()

	stub := &stubServer{}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	auditv1.RegisterAuditServiceServer(srv, stub)
	go func() { _ = srv.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
		_ = lis.Close()
	})

	return grpcsink.New(auditv1.NewAuditServiceClient(conn)), stub
}

func sampleEvent() outbox.Event {
	return outbox.Event{
		ID:           uuid.New(),
		TenantID:     uuid.New(),
		ActorID:      uuid.NewString(),
		ActorType:    "user",
		Action:       "user.login",
		ResourceType: "session",
		ResourceID:   uuid.NewString(),
		Before:       map[string]any{"ok": false},
		After:        map[string]any{"ok": true},
		IP:           "203.0.113.7",
		UserAgent:    "hookchi-test/1.0",
		OccurredAt:   time.Date(2024, 3, 4, 5, 6, 7, 0, time.UTC),
	}
}

// Criterion: every field maps to the proto message and bytes stay valid JSON.
func TestPublishBatchMapsAllFields(t *testing.T) {
	sink, stub := newTestSink(t)
	e := sampleEvent()

	res, err := sink.PublishBatch(context.Background(), []outbox.Event{e})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{e.ID}, res.Accepted)
	require.Empty(t, res.Rejected)

	req := stub.lastRequest()
	require.NotNil(t, req)
	require.NotEmpty(t, req.GetBatchId())
	_, err = uuid.Parse(req.GetBatchId())
	require.NoError(t, err, "batch_id must be a UUID")
	require.Len(t, req.GetEvents(), 1)

	got := req.GetEvents()[0]
	require.Equal(t, e.ID.String(), got.GetId())
	require.Equal(t, e.TenantID.String(), got.GetTenantId())
	require.Equal(t, e.ActorID, got.GetActorId())
	require.Equal(t, e.ActorType, got.GetActorType())
	require.Equal(t, e.Action, got.GetAction())
	require.Equal(t, e.ResourceType, got.GetResourceType())
	require.Equal(t, e.ResourceID, got.GetResourceId())
	require.Equal(t, e.IP, got.GetIp())
	require.Equal(t, e.UserAgent, got.GetUserAgent())
	require.True(t, e.OccurredAt.Equal(got.GetOccurredAt().AsTime()))
	require.JSONEq(t, `{"ok":false}`, string(got.GetBeforeJson()))
	require.JSONEq(t, `{"ok":true}`, string(got.GetAfterJson()))
}

// Criterion: raw JSON from the outbox row is forwarded byte for byte.
func TestPublishBatchForwardsRawJSON(t *testing.T) {
	sink, stub := newTestSink(t)
	e := sampleEvent()
	e.Before = json.RawMessage(`{"x": [1,2,3]}`)
	e.After = nil

	_, err := sink.PublishBatch(context.Background(), []outbox.Event{e})
	require.NoError(t, err)

	got := stub.lastRequest().GetEvents()[0]
	require.Equal(t, `{"x": [1,2,3]}`, string(got.GetBeforeJson()))
	require.Empty(t, got.GetAfterJson())
}

// Criterion: rejected events are parsed, not treated as a transport failure.
func TestPublishBatchParsesRejections(t *testing.T) {
	sink, stub := newTestSink(t)
	good := sampleEvent()
	bad := sampleEvent()

	stub.setResponse(&auditv1.PublishBatchResponse{
		Accepted: []string{good.ID.String(), "not-a-uuid"},
		Rejected: []*auditv1.RejectedEvent{
			{Id: bad.ID.String(), Reason: "unknown tenant"},
			{Id: "not-a-uuid", Reason: "ignored"},
		},
	})

	res, err := sink.PublishBatch(context.Background(), []outbox.Event{good, bad})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{good.ID}, res.Accepted)
	require.Equal(t, []outbox.RejectedEvent{{ID: bad.ID, Reason: "unknown tenant"}}, res.Rejected)
}

// Criterion: an RPC failure is a transport error, so the publisher retries.
func TestPublishBatchReturnsTransportError(t *testing.T) {
	sink, stub := newTestSink(t)
	stub.setError(status.Error(codes.Unavailable, "audit service down"))

	res, err := sink.PublishBatch(context.Background(), []outbox.Event{sampleEvent()})
	require.Error(t, err)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Empty(t, res.Accepted)
	require.Empty(t, res.Rejected)
}

// Criterion: a zero id cannot be sent, because it is the idempotency key.
func TestPublishBatchRejectsMissingID(t *testing.T) {
	sink, stub := newTestSink(t)
	e := sampleEvent()
	e.ID = uuid.Nil

	_, err := sink.PublishBatch(context.Background(), []outbox.Event{e})
	require.Error(t, err)
	require.Contains(t, err.Error(), "has no id")
	require.Nil(t, stub.lastRequest(), "no RPC must be made")
}

func TestNilClient(t *testing.T) {
	sink := grpcsink.New(nil)
	_, err := sink.PublishBatch(context.Background(), []outbox.Event{sampleEvent()})
	require.Error(t, err)
}

func TestOccurredAtDefaultsToNow(t *testing.T) {
	sink, stub := newTestSink(t)
	e := sampleEvent()
	e.OccurredAt = time.Time{}

	before := time.Now().Add(-time.Minute)
	_, err := sink.PublishBatch(context.Background(), []outbox.Event{e})
	require.NoError(t, err)

	got := stub.lastRequest().GetEvents()[0].GetOccurredAt()
	require.NotNil(t, got)
	require.WithinDuration(t, time.Now(), got.AsTime(), time.Minute)
	require.False(t, got.AsTime().Before(before))
}
