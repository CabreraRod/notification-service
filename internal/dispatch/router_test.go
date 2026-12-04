package dispatch

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"

	"notification-service/internal/delivery"
	"notification-service/internal/kafka"
	"notification-service/internal/message"
	"notification-service/internal/outbox"
	"notification-service/internal/retry"
	"notification-service/internal/store"
)

type fakePublisher struct {
	records []outbox.Record
	err     error
}

func (p *fakePublisher) Publish(_ context.Context, recs []outbox.Record) error {
	if p.err != nil {
		return p.err
	}
	p.records = append(p.records, recs...)
	return nil
}

var routerNow = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

func newRouter(pub *fakePublisher) FailureRouter {
	policy := retry.Policy{
		Delays: []time.Duration{10 * time.Second, time.Minute, 10 * time.Minute},
		Jitter: 0.2,
		Rand:   func() float64 { return 0.5 }, // exact delays
	}
	return NewKafkaRouter(pub, policy, func() time.Time { return routerNow })
}

var routed = store.Notification{ID: uuid.MustParse("6f1c7a52-6a4e-4d3b-9a43-6f43a8a39c11"), Channel: store.ChannelWebhook}

func TestRoute_Retryable_PublishesNextTierWithNotBefore(t *testing.T) {
	pub := &fakePublisher{}
	status, err := newRouter(pub).Route(context.Background(), routed, 2,
		delivery.Result{Outcome: delivery.Retryable, HTTPStatus: 503, Err: errors.New("HTTP 503")})

	if err != nil || status != store.StatusRetrying {
		t.Fatalf("Route = %s, %v", status, err)
	}
	if len(pub.records) != 1 {
		t.Fatalf("published %d records", len(pub.records))
	}
	rec := pub.records[0]
	if rec.Topic != kafka.RetryTopic(2) || string(rec.Key) != routed.ID.String() {
		t.Fatalf("topic=%s key=%s", rec.Topic, rec.Key)
	}
	msg, _ := message.Decode(rec.Value)
	if msg != (message.Message{NotificationID: routed.ID, Attempt: 3}) {
		t.Fatalf("message = %+v, want attempt 3", msg)
	}
	wantNotBefore := strconv.FormatInt(routerNow.Add(time.Minute).UnixMilli(), 10)
	if rec.Headers[HeaderNotBefore] != wantNotBefore {
		t.Fatalf("not-before = %q, want %q", rec.Headers[HeaderNotBefore], wantNotBefore)
	}
}

func TestRoute_Permanent_GoesToDLQ(t *testing.T) {
	pub := &fakePublisher{}
	status, err := newRouter(pub).Route(context.Background(), routed, 1,
		delivery.Result{Outcome: delivery.Permanent, HTTPStatus: 400, Err: errors.New("HTTP 400")})

	if err != nil || status != store.StatusDead {
		t.Fatalf("Route = %s, %v", status, err)
	}
	rec := pub.records[0]
	if rec.Topic != kafka.TopicDLQ {
		t.Fatalf("topic = %s", rec.Topic)
	}
	msg, _ := message.Decode(rec.Value)
	if msg.Attempt != 1 || rec.Headers["error"] != "HTTP 400" || rec.Headers["result"] != "permanent_error" {
		t.Fatalf("msg=%+v headers=%v", msg, rec.Headers)
	}
}

func TestRoute_OutOfTiers_GoesToDLQ(t *testing.T) {
	pub := &fakePublisher{}
	status, _ := newRouter(pub).Route(context.Background(), routed, 4,
		delivery.Result{Outcome: delivery.Retryable, Err: errors.New("HTTP 503")})

	if status != store.StatusDead || pub.records[0].Topic != kafka.TopicDLQ || pub.records[0].Headers["attempts"] != "4" {
		t.Fatalf("status=%s record=%+v", status, pub.records[0])
	}
}

func TestRoute_PublishFails_ReturnsError(t *testing.T) {
	pub := &fakePublisher{err: errors.New("broker down")}
	if _, err := newRouter(pub).Route(context.Background(), routed, 1,
		delivery.Result{Outcome: delivery.Retryable}); err == nil {
		t.Fatal("want error when the retry message could not be published")
	}
}

func TestHandle_RouterPublishFails_ReturnsErrorAndDoesNotComplete(t *testing.T) {
	h := newHarness(delivery.Result{Outcome: delivery.Retryable, Err: errors.New("HTTP 503")})
	h.proc.router = newRouter(&fakePublisher{err: errors.New("broker down")})

	if err := h.proc.Handle(context.Background(), msg); err == nil {
		t.Fatal("want error so the message is retried")
	}
	if len(h.store.completed) != 0 {
		t.Fatalf("attempt completed although its retry was never published: %+v", h.store.completed)
	}
}
