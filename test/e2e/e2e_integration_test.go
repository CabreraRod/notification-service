//go:build integration

package e2e

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"notification-service/internal/store"
)

func TestE2E_WebhookHappyPath(t *testing.T) {
	s := StartStack(t, StackConfig{})

	resp, body := s.Post("happy-1", map[string]any{
		"channel":   "webhook",
		"recipient": s.ReceiverURL + "/hook?mode=ok",
		"payload":   map[string]any{"hello": "world"},
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST status %d: %v", resp.StatusCode, body)
	}
	id := body["id"].(string)

	n := s.WaitStatus(id, store.StatusDelivered, 30*time.Second)
	attempts := n["attempts"].([]any)
	if len(attempts) != 1 {
		t.Fatalf("attempts = %v", attempts)
	}
	a := attempts[0].(map[string]any)
	if a["result"] != "success" || a["http_status"] != float64(200) || a["attempt"] != float64(1) {
		t.Fatalf("attempt = %v", a)
	}
	if st := s.ReceiverStats(); st.Received != 1 || st.Unique != 1 {
		t.Fatalf("receiver stats = %+v", st)
	}
}

func webhookBody(s *Stack, query string) map[string]any {
	return map[string]any{
		"channel":   "webhook",
		"recipient": s.ReceiverURL + "/hook?" + query,
		"payload":   map[string]any{"hello": "world"},
	}
}

func post(t *testing.T, s *Stack, key, query string) string {
	t.Helper()
	resp, body := s.Post(key, webhookBody(s, query))
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST status %d: %v", resp.StatusCode, body)
	}
	return body["id"].(string)
}

func results(n map[string]any) []string {
	var out []string
	for _, a := range n["attempts"].([]any) {
		out = append(out, a.(map[string]any)["result"].(string))
	}
	return out
}

func TestE2E_RetryThenSuccess(t *testing.T) {
	s := StartStack(t, StackConfig{}) // retry delays 300ms, 600ms, 900ms
	id := post(t, s, "retry-ok", "mode=fail_first&n=2")

	n := s.WaitStatus(id, store.StatusDelivered, 30*time.Second)
	got := results(n)
	if len(got) != 3 || got[0] != "retryable_error" || got[1] != "retryable_error" || got[2] != "success" {
		t.Fatalf("attempt results = %v", got)
	}
	// Measure at the receiver: request 1 arrives before the retry is scheduled
	// and request 2 only after it is due, so their gap is at least the tier-1
	// delay minus jitter. (delivery_attempts.created_at is written after each
	// attempt completes, so it under-measures the gap on a busy machine.)
	arrivals := s.Receiver().RequestTimes(id)
	if len(arrivals) != 3 {
		t.Fatalf("receiver saw %d requests, want 3", len(arrivals))
	}
	if gap := arrivals[1].Sub(arrivals[0]); gap < 240*time.Millisecond {
		t.Fatalf("request 2 came %v after request 1; want >= 240ms (300ms - 20%% jitter)", gap)
	}
	if st := s.ReceiverStats(); st.Received != 1 {
		t.Fatalf("receiver acknowledged %d deliveries, want 1", st.Received)
	}
}

func TestE2E_AlwaysFailing_EndsInDLQ(t *testing.T) {
	s := StartStack(t, StackConfig{})
	id := post(t, s, "always-500", "mode=500")

	n := s.WaitStatus(id, store.StatusDead, 30*time.Second)
	if got := results(n); len(got) != 4 {
		t.Fatalf("attempts = %v, want 4 (1 + 3 retry tiers)", got)
	}
	if dlq := s.DLQRecords(id, 10*time.Second); dlq != 1 {
		t.Fatalf("DLQ has %d records for %s, want 1", dlq, id)
	}
}

func TestE2E_Permanent400_DeadAfterOne(t *testing.T) {
	s := StartStack(t, StackConfig{})
	id := post(t, s, "always-400", "mode=400")

	n := s.WaitStatus(id, store.StatusDead, 30*time.Second)
	if got := results(n); len(got) != 1 || got[0] != "permanent_error" {
		t.Fatalf("attempts = %v, want one permanent_error", got)
	}
	if dlq := s.DLQRecords(id, 10*time.Second); dlq != 1 {
		t.Fatalf("DLQ has %d records, want 1", dlq)
	}
}

func TestE2E_DuplicateDispatch_NoDoubleDelivery(t *testing.T) {
	s := StartStack(t, StackConfig{})
	id := post(t, s, "dup", "mode=ok") // the relay publishes one dispatch message
	s.ProduceDispatch(id, 1)           // plus two duplicates, as a relay
	s.ProduceDispatch(id, 1)           // crash-and-republish would

	s.WaitStatus(id, store.StatusDelivered, 30*time.Second)
	time.Sleep(2 * time.Second) // let the duplicates be consumed
	if st := s.ReceiverStats(); st.Received != 1 {
		t.Fatalf("receiver got %d deliveries from 3 identical messages, want 1", st.Received)
	}
}

func TestE2E_EmailHappyPath(t *testing.T) {
	s := StartStack(t, StackConfig{WithMailpit: true})
	resp, body := s.Post("email-1", map[string]any{
		"channel":   "email",
		"recipient": "user@example.test",
		"payload":   map[string]any{"subject": "Welcome", "body": "Hello from the e2e test"},
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST status %d: %v", resp.StatusCode, body)
	}
	id := body["id"].(string)

	n := s.WaitStatus(id, store.StatusDelivered, 30*time.Second)
	if got := results(n); len(got) != 1 || got[0] != "success" {
		t.Fatalf("attempts = %v", got)
	}
	if subjects := s.MailpitSubjects(); len(subjects) != 1 || subjects[0] != "Welcome" {
		t.Fatalf("mailpit subjects = %v", subjects)
	}
}

func TestE2E_RelayRestart_NoLoss(t *testing.T) {
	s := StartStack(t, StackConfig{})
	const total = 100
	ids := make([]string, 0, total)

	for i := range total {
		if i == total/2 {
			s.StopRelay() // the relay dies halfway through; the API keeps accepting
		}
		ids = append(ids, post(t, s, fmt.Sprintf("restart-%d", i), "mode=ok"))
	}
	if unpublished := s.UnpublishedOutboxRows(); unpublished == 0 {
		t.Fatal("expected a backlog while the relay was down")
	}

	s.StartRelay() // a new relay instance picks up the backlog
	for _, id := range ids {
		s.WaitStatus(id, store.StatusDelivered, 60*time.Second)
	}
	if st := s.ReceiverStats(); st.Unique != total {
		t.Fatalf("receiver saw %d distinct notifications, want %d", st.Unique, total)
	}
}

// A receiver that hangs until the webhook timeout must not slow delivery to
// a healthy one. The hanging notifications spread over the 12 dispatch
// partitions by id, about 2 per partition. With one record per partition at
// a time (the old consumer), nearly every partition holds one, and healthy
// notifications wait behind it for a 5 s timeout. With 8 slots per partition
// they only wait if one partition gets 9 or more of the 24 hanging ones
// (probability under 0.1%; with 60 hanging it was about 40%, so the test
// was flaky).
func TestE2E_HangingReceiverDoesNotDelayHealthyOne(t *testing.T) {
	s := StartStack(t, StackConfig{})
	// Warm up: the consumer groups have joined once this is delivered.
	s.WaitStatus(post(t, s, "warmup", "mode=ok"), store.StatusDelivered, 60*time.Second)

	const hanging, healthy = 24, 20
	for i := range hanging {
		post(t, s, fmt.Sprintf("hang-%d", i), "mode=timeout")
	}
	start := time.Now()
	ids := make([]string, healthy)
	for i := range ids {
		ids[i] = post(t, s, fmt.Sprintf("healthy-%d", i), "mode=ok")
	}

	// Under one webhook timeout (5 s): no healthy notification waited for a
	// hanging delivery to time out.
	const budget = 4 * time.Second
	for _, id := range ids {
		remaining := time.Until(start.Add(budget))
		if remaining <= 0 {
			remaining = time.Millisecond
		}
		s.WaitStatus(id, store.StatusDelivered, remaining)
	}
	t.Logf("%d healthy notifications delivered %v after the first was posted, behind %d hanging ones",
		healthy, time.Since(start).Round(time.Millisecond), hanging)
}
