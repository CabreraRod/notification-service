package dispatch

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"notification-service/internal/delivery"
	"notification-service/internal/message"
	"notification-service/internal/store"
	"notification-service/internal/telemetry"
)

// fakeStore records calls in order so tests can assert sequencing.
type fakeStore struct {
	claimOK     bool
	notif       store.Notification
	completeErr error
	calls       *[]string
	completed   []completed
}

type completed struct {
	rec  store.AttemptRecord
	next store.Status
}

func (f *fakeStore) ClaimAttempt(_ context.Context, id uuid.UUID, attempt int) (store.Notification, bool, error) {
	*f.calls = append(*f.calls, "claim")
	if !f.claimOK {
		return store.Notification{}, false, nil
	}
	n := f.notif
	n.ID, n.AttemptCount, n.Status = id, attempt, store.StatusDelivering
	return n, true, nil
}

func (f *fakeStore) CompleteAttempt(_ context.Context, rec store.AttemptRecord, next store.Status) error {
	*f.calls = append(*f.calls, "complete:"+string(next))
	if f.completeErr != nil {
		err := f.completeErr
		f.completeErr = nil // fail once
		return err
	}
	f.completed = append(f.completed, completed{rec, next})
	return nil
}

type fakeDeliverer struct {
	result delivery.Result
	calls  *[]string
	count  int
}

func (d *fakeDeliverer) Deliver(context.Context, store.Notification) delivery.Result {
	*d.calls = append(*d.calls, "deliver")
	d.count++
	return d.result
}

type fakeRouter struct {
	next  store.Status
	err   error
	calls *[]string
}

func (r *fakeRouter) Route(context.Context, store.Notification, int, delivery.Result) (store.Status, error) {
	*r.calls = append(*r.calls, "route")
	return r.next, r.err
}

type harness struct {
	calls     []string
	store     *fakeStore
	deliverer *fakeDeliverer
	router    *fakeRouter
	proc      *Processor
}

func newHarness(result delivery.Result) *harness {
	h := &harness{}
	h.store = &fakeStore{claimOK: true, notif: store.Notification{Channel: store.ChannelWebhook}, calls: &h.calls}
	h.deliverer = &fakeDeliverer{result: result, calls: &h.calls}
	h.router = &fakeRouter{next: store.StatusRetrying, calls: &h.calls}
	h.proc = NewProcessor(h.store, map[store.Channel]delivery.Deliverer{store.ChannelWebhook: h.deliverer},
		h.router, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return h
}

var msg = message.Message{NotificationID: uuid.MustParse("6f1c7a52-6a4e-4d3b-9a43-6f43a8a39c11"), Attempt: 1}

func TestHandle_Success_MarksDelivered(t *testing.T) {
	h := newHarness(delivery.Result{Outcome: delivery.Success, HTTPStatus: 200, Duration: 15 * time.Millisecond})

	if err := h.proc.Handle(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if len(h.store.completed) != 1 {
		t.Fatalf("completed = %+v", h.store.completed)
	}
	c := h.store.completed[0]
	if c.next != store.StatusDelivered || c.rec.Result != "success" || c.rec.Attempt != 1 ||
		c.rec.NotificationID != msg.NotificationID || *c.rec.HTTPStatus != 200 || c.rec.Error != nil ||
		c.rec.Duration != 15*time.Millisecond {
		t.Fatalf("completed = %+v next %s", c.rec, c.next)
	}
	if got := h.calls; len(got) != 3 || got[0] != "claim" || got[1] != "deliver" || got[2] != "complete:delivered" {
		t.Fatalf("calls = %v", got)
	}
}

func TestHandle_ClaimSkipped_DoesNotDeliver(t *testing.T) {
	h := newHarness(delivery.Result{Outcome: delivery.Success})
	h.store.claimOK = false

	if err := h.proc.Handle(context.Background(), msg); err != nil {
		t.Fatalf("skip must not be an error (offset should be committed): %v", err)
	}
	if h.deliverer.count != 0 || len(h.store.completed) != 0 {
		t.Fatalf("delivered %d times, completed %v", h.deliverer.count, h.store.completed)
	}
}

// A channel with no deliverer (e.g. email while SMTP_ADDR is unset) must not
// block its partition: it is a permanent failure and goes to the DLQ.
func TestHandle_NoDeliverer_DeadLetters(t *testing.T) {
	h := newHarness(delivery.Result{Outcome: delivery.Success})
	h.store.notif.Channel = store.ChannelEmail // only webhook is registered
	h.router.next = store.StatusDead

	if err := h.proc.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle returned %v; an error would retry the record forever", err)
	}
	if h.deliverer.count != 0 {
		t.Fatal("delivered on a channel with no deliverer")
	}
	if got := h.calls; len(got) != 3 || got[1] != "route" || got[2] != "complete:dead" {
		t.Fatalf("calls = %v, want [claim route complete:dead]", got)
	}
	rec := h.store.completed[0].rec
	if rec.Result != "permanent_error" || rec.Error == nil || !strings.Contains(*rec.Error, "email") {
		t.Fatalf("attempt record = %+v", rec)
	}
}

func TestHandle_Failure_RoutesThenCompletes(t *testing.T) {
	h := newHarness(delivery.Result{Outcome: delivery.Retryable, HTTPStatus: 503, Err: errors.New("HTTP 503")})

	if err := h.proc.Handle(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if got := h.calls; len(got) != 4 || got[2] != "route" || got[3] != "complete:retrying" {
		t.Fatalf("calls = %v; want route before complete", got)
	}
	c := h.store.completed[0]
	if c.rec.Result != "retryable_error" || c.rec.Error == nil || *c.rec.Error != "HTTP 503" {
		t.Fatalf("record = %+v", c.rec)
	}
}

func TestHandle_NoHTTPResponse_RecordsNullStatus(t *testing.T) {
	h := newHarness(delivery.Result{Outcome: delivery.Retryable, Err: context.DeadlineExceeded})

	if err := h.proc.Handle(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if h.store.completed[0].rec.HTTPStatus != nil {
		t.Fatal("http_status must be NULL when there was no response")
	}
}

func TestAttemptMetrics_ByResult(t *testing.T) {
	success := telemetry.DeliveryAttemptsTotal.WithLabelValues("webhook", "success")
	retryable := telemetry.DeliveryAttemptsTotal.WithLabelValues("webhook", "retryable_error")
	delivered := telemetry.DeliveredTotal.WithLabelValues("webhook")
	dead := telemetry.DeadTotal.WithLabelValues("webhook")
	s0, r0, del0, dead0 := testutil.ToFloat64(success), testutil.ToFloat64(retryable), testutil.ToFloat64(delivered), testutil.ToFloat64(dead)

	ok := newHarness(delivery.Result{Outcome: delivery.Success, HTTPStatus: 200})
	_ = ok.proc.Handle(context.Background(), msg)
	failed := newHarness(delivery.Result{Outcome: delivery.Retryable, Err: errors.New("HTTP 503")})
	failed.router.next = store.StatusDead
	_ = failed.proc.Handle(context.Background(), msg)

	if testutil.ToFloat64(success)-s0 != 1 || testutil.ToFloat64(retryable)-r0 != 1 {
		t.Fatal("attempt counters by result did not each grow by 1")
	}
	if testutil.ToFloat64(delivered)-del0 != 1 || testutil.ToFloat64(dead)-dead0 != 1 {
		t.Fatal("delivered/dead counters did not each grow by 1")
	}
}

func TestAttemptMetrics_SkippedMessageNotCounted(t *testing.T) {
	c := telemetry.DeliveryAttemptsTotal.WithLabelValues("webhook", "success")
	before := testutil.ToFloat64(c)
	h := newHarness(delivery.Result{Outcome: delivery.Success})
	h.store.claimOK = false
	_ = h.proc.Handle(context.Background(), msg)
	if testutil.ToFloat64(c) != before {
		t.Fatal("a skipped duplicate was counted as an attempt")
	}
}
