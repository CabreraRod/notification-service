//go:build integration

package email_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/google/uuid"

	"notification-service/internal/delivery"
	"notification-service/internal/delivery/email"
	"notification-service/internal/store"
	"notification-service/internal/testenv"
)

func getJSON(t *testing.T, url string, v any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
		t.Fatalf("%s: %v", url, err)
	}
}

func TestSender_DeliversToMailpit(t *testing.T) {
	smtpAddr, api := testenv.Mailpit(t)
	n := store.Notification{
		ID:        uuid.New(),
		Channel:   store.ChannelEmail,
		Recipient: "user@example.test",
		Payload:   json.RawMessage(`{"subject":"Your order shipped","body":"Tracking: 123"}`),
	}

	res := email.NewSender(smtpAddr, "noreply@notification-service.local", 0).Deliver(context.Background(), n)
	if res.Outcome != delivery.Success {
		t.Fatalf("result = %+v", res)
	}

	var list struct {
		Messages []struct {
			ID      string
			Subject string
			To      []struct{ Address string }
		}
	}
	getJSON(t, api+"/api/v1/messages", &list)
	if len(list.Messages) != 1 {
		t.Fatalf("mailpit has %d messages, want 1", len(list.Messages))
	}
	m := list.Messages[0]
	if m.Subject != "Your order shipped" || len(m.To) != 1 || m.To[0].Address != "user@example.test" {
		t.Fatalf("message = %+v", m)
	}
	var headers map[string][]string
	getJSON(t, api+"/api/v1/message/"+m.ID+"/headers", &headers)
	if got := headers["X-Notification-Id"]; len(got) != 1 || got[0] != n.ID.String() {
		t.Fatalf("X-Notification-Id = %v, want %s", got, n.ID)
	}
}
