//go:build integration

package e2e

import (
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
