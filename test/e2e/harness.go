//go:build integration

// Package e2e runs the whole pipeline in-process against real Postgres and
// Redpanda containers: API → outbox → relay → Kafka → worker → fakereceiver.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/api"
	"notification-service/internal/fakereceiver"
	"notification-service/internal/kafka"
	"notification-service/internal/message"
	"notification-service/internal/outbox"
	"notification-service/internal/store"
	"notification-service/internal/testenv"
	"notification-service/internal/worker"
)

const (
	apiKey        = "e2e-api-key"
	webhookSecret = "e2e-webhook-secret"
)

// StackConfig tweaks the stack for a test.
type StackConfig struct {
	RetryDelays []time.Duration // default 300ms,600ms,900ms
	WithMailpit bool            // start Mailpit and enable the email channel
}

// Stack is a running pipeline.
type Stack struct {
	t           *testing.T
	APIURL      string
	ReceiverURL string
	Pool        *pgxpool.Pool
	Brokers     []string
	MailpitURL  string
	receiver    *fakereceiver.Server

	logger    *slog.Logger
	producer  *kgo.Client
	stopRelay func()
}

// StartStack starts containers and every component; all stop when t ends.
func StartStack(t *testing.T, cfg StackConfig) *Stack {
	t.Helper()
	if cfg.RetryDelays == nil {
		cfg.RetryDelays = []time.Duration{300 * time.Millisecond, 600 * time.Millisecond, 900 * time.Millisecond}
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	if testing.Verbose() {
		logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}

	pool, err := pgxpool.New(context.Background(), testenv.Postgres(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	brokers := testenv.Redpanda(t)
	var smtpAddr, mailpitURL string
	if cfg.WithMailpit {
		smtpAddr, mailpitURL = testenv.Mailpit(t)
	}

	receiver := fakereceiver.New(fakereceiver.Config{Secret: []byte(webhookSecret)})
	receiverSrv := httptest.NewServer(receiver)
	t.Cleanup(receiverSrv.Close)

	apiSrv := httptest.NewServer(api.NewServer(store.New(pool), apiKey, logger))
	t.Cleanup(apiSrv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{}, 1)
	t.Cleanup(func() { cancel(); <-done })

	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	go func() {
		defer func() { done <- struct{}{} }()
		err := worker.Run(ctx, worker.Config{
			Pool: pool, Brokers: brokers, WebhookSecret: []byte(webhookSecret), RetryDelays: cfg.RetryDelays,
			SMTPAddr: smtpAddr, MailFrom: "noreply@e2e.test",
		}, logger)
		if err != nil && ctx.Err() == nil {
			t.Errorf("worker: %v", err)
		}
	}()

	s := &Stack{t: t, APIURL: apiSrv.URL, ReceiverURL: receiverSrv.URL, Pool: pool, Brokers: brokers,
		MailpitURL: mailpitURL, receiver: receiver, logger: logger, producer: producer}
	s.StartRelay()
	t.Cleanup(s.StopRelay)
	return s
}

// Post submits a notification and returns the response and decoded body.
func (s *Stack) Post(key string, body any) (*http.Response, map[string]any) {
	s.t.Helper()
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, s.APIURL+"/v1/notifications", bytes.NewReader(raw))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Idempotency-Key", key)
	return s.do(req)
}

// Get fetches a notification by id.
func (s *Stack) Get(id string) map[string]any {
	s.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, s.APIURL+"/v1/notifications/"+id, nil)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	resp, body := s.do(req)
	if resp.StatusCode != http.StatusOK {
		s.t.Fatalf("GET %s: %d %v", id, resp.StatusCode, body)
	}
	return body
}

// WaitStatus polls until the notification reaches want and returns it.
func (s *Stack) WaitStatus(id string, want store.Status, timeout time.Duration) map[string]any {
	s.t.Helper()
	deadline := time.Now().Add(timeout)
	var last map[string]any
	for time.Now().Before(deadline) {
		last = s.Get(id)
		if last["status"] == string(want) {
			return last
		}
		time.Sleep(100 * time.Millisecond)
	}
	s.t.Fatalf("notification %s did not reach %s within %v; last: %v", id, want, timeout, last)
	return nil
}

// ReceiverStats returns the fake receiver's counters.
func (s *Stack) ReceiverStats() fakereceiver.Stats {
	s.t.Helper()
	resp, err := http.Get(s.ReceiverURL + "/stats")
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	var st fakereceiver.Stats
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		s.t.Fatal(err)
	}
	return st
}

func (s *Stack) do(req *http.Request) (*http.Response, map[string]any) {
	s.t.Helper()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		s.t.Fatalf("%s %s: non-JSON response %d: %s", req.Method, req.URL, resp.StatusCode, raw)
	}
	return resp, body
}

// ProduceDispatch writes a dispatch message straight to Kafka, the way a
// relay republishing after a crash would.
func (s *Stack) ProduceDispatch(id string, attempt int) {
	s.t.Helper()
	cl, err := kafka.NewClient(s.Brokers)
	if err != nil {
		s.t.Fatal(err)
	}
	defer cl.Close()
	rec := &kgo.Record{
		Topic: kafka.TopicDispatch,
		Key:   []byte(id),
		Value: message.Message{NotificationID: uuid.MustParse(id), Attempt: attempt}.Encode(),
	}
	if err := cl.ProduceSync(context.Background(), rec).FirstErr(); err != nil {
		s.t.Fatal(err)
	}
}

// DLQRecords counts DLQ records for notification id, reading for up to wait.
func (s *Stack) DLQRecords(id string, wait time.Duration) int {
	s.t.Helper()
	cl, err := kafka.NewClient(s.Brokers,
		kgo.ConsumeTopics(kafka.TopicDLQ), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		s.t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	count := 0
	for {
		fetches := cl.PollFetches(ctx)
		fetches.EachRecord(func(r *kgo.Record) {
			if string(r.Key) == id {
				count++
			}
		})
		if ctx.Err() != nil || count > 0 {
			return count
		}
	}
}

// MailpitSubjects lists the subjects of every message Mailpit received.
func (s *Stack) MailpitSubjects() []string {
	s.t.Helper()
	resp, err := http.Get(s.MailpitURL + "/api/v1/messages")
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	var list struct{ Messages []struct{ Subject string } }
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		s.t.Fatal(err)
	}
	subjects := make([]string, len(list.Messages))
	for i, m := range list.Messages {
		subjects[i] = m.Subject
	}
	return subjects
}

// StartRelay starts a relay instance (a no-op if one is running).
func (s *Stack) StartRelay() {
	if s.stopRelay != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = outbox.NewRelay(s.Pool, kafka.NewPublisher(s.producer), 100, s.logger).Run(ctx, 20*time.Millisecond)
	}()
	s.stopRelay = func() { cancel(); <-done }
}

// StopRelay stops the running relay and waits for it to exit.
func (s *Stack) StopRelay() {
	if s.stopRelay != nil {
		s.stopRelay()
		s.stopRelay = nil
	}
}

// UnpublishedOutboxRows counts outbox rows the relay has not published.
func (s *Stack) UnpublishedOutboxRows() int {
	s.t.Helper()
	var n int
	if err := s.Pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

// Receiver returns the in-process fake receiver.
func (s *Stack) Receiver() *fakereceiver.Server { return s.receiver }
