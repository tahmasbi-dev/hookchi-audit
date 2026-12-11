// Package grpcsink is the default outbox.Sink. It sends batches to the Audit
// Service over gRPC.
//
// It does not retry, attach credentials, or log: retry and backoff belong to
// outbox.Publisher, authentication belongs to the caller's zrpc client
// interceptor.
package grpcsink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/tahmasbi-dev/hookchi-audit/outbox"
	auditv1 "github.com/tahmasbi-dev/hookchi-contracts/gen/go/audit/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type grpcSink struct {
	client auditv1.AuditServiceClient
}

// New returns a Sink backed by an audit.v1.AuditServiceClient.
// Callers obtain the client via zrpc:
//
//	client := zrpc.MustNewClient(cfg.AuditRPC)
//	auditClient := auditv1.NewAuditServiceClient(client.Conn())
//
// Authentication (bearer token, mTLS) is the caller's responsibility via a
// zrpc client interceptor. The sink does not attach credentials.
func New(client auditv1.AuditServiceClient) outbox.Sink {
	return &grpcSink{client: client}
}

// PublishBatch sends one gRPC call. It returns an error only when the call
// itself fails; per-event rejections are returned in the result.
func (s *grpcSink) PublishBatch(ctx context.Context, events []outbox.Event) (outbox.BatchResult, error) {
	if s == nil || s.client == nil {
		return outbox.BatchResult{}, errors.New("grpcsink: nil AuditServiceClient")
	}

	protoEvents, err := toProto(events)
	if err != nil {
		return outbox.BatchResult{}, err
	}

	resp, err := s.client.PublishBatch(ctx, &auditv1.PublishBatchRequest{
		BatchId: uuid.NewString(),
		Events:  protoEvents,
	})
	if err != nil {
		return outbox.BatchResult{}, fmt.Errorf("grpcsink: publish batch: %w", err)
	}
	return fromProto(resp), nil
}

func toProto(events []outbox.Event) ([]*auditv1.AuditEvent, error) {
	out := make([]*auditv1.AuditEvent, 0, len(events))
	for i, e := range events {
		before, err := marshalJSON(e.Before)
		if err != nil {
			return nil, fmt.Errorf("grpcsink: event %d before_json: %w", i, err)
		}
		after, err := marshalJSON(e.After)
		if err != nil {
			return nil, fmt.Errorf("grpcsink: event %d after_json: %w", i, err)
		}
		if e.ID == uuid.Nil {
			return nil, fmt.Errorf("grpcsink: event %d has no id: the outbox row id is the idempotency key", i)
		}
		occurredAt := e.OccurredAt
		if occurredAt.IsZero() {
			occurredAt = time.Now()
		}
		out = append(out, &auditv1.AuditEvent{
			Id:           e.ID.String(),
			TenantId:     e.TenantID.String(),
			ActorId:      e.ActorID,
			ActorType:    e.ActorType,
			Action:       e.Action,
			ResourceType: e.ResourceType,
			ResourceId:   e.ResourceID,
			BeforeJson:   before,
			AfterJson:    after,
			Ip:           e.IP,
			UserAgent:    e.UserAgent,
			OccurredAt:   timestamppb.New(occurredAt),
		})
	}
	return out, nil
}

func fromProto(resp *auditv1.PublishBatchResponse) outbox.BatchResult {
	if resp == nil {
		return outbox.BatchResult{}
	}

	var res outbox.BatchResult
	res.Accepted = make([]uuid.UUID, 0, len(resp.GetAccepted()))
	for _, raw := range resp.GetAccepted() {
		id, err := uuid.Parse(raw)
		if err != nil {
			// A malformed id is an Audit Service bug. Leaving it out means the
			// row is re-sent and deduplicated later; it never becomes an
			// infrastructure error.
			continue
		}
		res.Accepted = append(res.Accepted, id)
	}

	res.Rejected = make([]outbox.RejectedEvent, 0, len(resp.GetRejected()))
	for _, r := range resp.GetRejected() {
		id, err := uuid.Parse(r.GetId())
		if err != nil {
			continue
		}
		res.Rejected = append(res.Rejected, outbox.RejectedEvent{ID: id, Reason: r.GetReason()})
	}
	return res
}

// marshalJSON keeps already-encoded JSON (json.RawMessage) byte-identical and
// maps nil to an empty byte slice.
func marshalJSON(v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	if raw, ok := v.(json.RawMessage); ok {
		return raw, nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("grpcsink: marshal JSON: %w", err)
	}
	return b, nil
}
