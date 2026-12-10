//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"notification-service/internal/cli"
)

// TestCLI drives the real pipeline through notifyctl's client, so the CLI's
// view of the API (request body, statuses, attempts, replays) is checked
// against the real thing, not against a fake. One stack serves every case.
func TestCLI(t *testing.T) {
	s := StartStack(t, StackConfig{}) // retry delays 300ms, 600ms, 900ms
	c := &cli.Client{API: s.APIURL, APIKey: apiKey, Receiver: s.ReceiverURL}
	ctx := context.Background()

	send := func(t *testing.T, key, mode string, n int) cli.SendResult {
		t.Helper()
		recipient, err := cli.ModeURL(s.ReceiverURL, mode, n)
		if err != nil {
			t.Fatal(err)
		}
		res, err := c.Send(ctx, key, cli.SendRequest{Channel: "webhook", Recipient: recipient, Payload: json.RawMessage(`{"k":"` + key + `"}`)})
		if err != nil {
			t.Fatal(err)
		}
		if res.HTTPStatus != 202 || res.ID == "" {
			t.Fatalf("send %s: %+v", key, res)
		}
		return res
	}
	follow := func(t *testing.T, id string) cli.Notification {
		t.Helper()
		fctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		n, err := cli.Follow(fctx, c, id, 50*time.Millisecond, nil)
		if err != nil {
			t.Fatalf("follow %s: %v", id, err)
		}
		return n
	}

	t.Run("SendFollowDelivered", func(t *testing.T) {
		n := follow(t, send(t, "cli-ok", "ok", 1).ID)
		if n.Status != "delivered" || len(n.Attempts) != 1 || n.Attempts[0].Result != "success" {
			t.Fatalf("got %+v", n)
		}
	})

	t.Run("FailFirstRetriesThenDelivers", func(t *testing.T) {
		n := follow(t, send(t, "cli-retry", "fail_first", 1).ID)
		if n.Status != "delivered" || len(n.Attempts) != 2 {
			t.Fatalf("got %+v", n)
		}
		if a := n.Attempts[0]; a.Result != "retryable_error" || a.HTTPStatus == nil || *a.HTTPStatus != 500 {
			t.Fatalf("first attempt = %+v, want a retryable 500", a)
		}
	})

	t.Run("Permanent400IsDead", func(t *testing.T) {
		n := follow(t, send(t, "cli-400", "400", 1).ID)
		if n.Status != "dead" || len(n.Attempts) != 1 || n.Attempts[0].Result != "permanent_error" {
			t.Fatalf("got %+v", n)
		}
	})

	t.Run("IdempotentReplayAnd422", func(t *testing.T) {
		first := send(t, "cli-idem", "ok", 1)
		again := send2(t, c, "cli-idem", s.ReceiverURL, `{"k":"cli-idem"}`)
		if again.HTTPStatus != 200 || !again.Replayed || again.ID != first.ID {
			t.Fatalf("replay = %+v, want 200, replayed, id %s", again, first.ID)
		}
		other := send2(t, c, "cli-idem", s.ReceiverURL, `{"k":"different"}`)
		if other.HTTPStatus != 422 || other.Field != "Idempotency-Key" {
			t.Fatalf("different body = %+v, want 422 on Idempotency-Key", other)
		}
		// Let it finish, or its delivery lands in the next case's receiver counts.
		if n := follow(t, first.ID); n.Status != "delivered" {
			t.Fatalf("got %+v", n)
		}
	})

	t.Run("BurstAllDelivered", func(t *testing.T) {
		if err := c.ReceiverReset(ctx); err != nil {
			t.Fatal(err)
		}
		recipient, _ := cli.ModeURL(s.ReceiverURL, "ok", 1)
		bctx, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		r, err := cli.Burst(bctx, c, 50, 10, recipient, 100*time.Millisecond, nil)
		if err != nil {
			t.Fatalf("burst: %v (%s)", err, r)
		}
		if r.Delivered != 50 || !cli.BurstOK(r, false) {
			t.Fatalf("got %s", r)
		}
		st, err := c.ReceiverStats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if st.Unique != 50 || st.Duplicates != 0 {
			t.Fatalf("receiver stats = %+v, want 50 unique, no duplicates", st)
		}
	})

	t.Run("WrongKeyIsAPIError", func(t *testing.T) {
		bad := &cli.Client{API: s.APIURL, APIKey: "wrong"}
		_, err := bad.Get(ctx, "00000000-0000-0000-0000-000000000000")
		if cli.ExitFor(err) != cli.ExitFailed || err == nil || err.Error() != "HTTP 401  missing or invalid API key" {
			t.Fatalf("err = %v", err)
		}
	})
}

// send2 posts a webhook to mode ok with a given payload and returns the
// result whatever the status, for the idempotency cases.
func send2(t *testing.T, c *cli.Client, key, receiver, payload string) cli.SendResult {
	t.Helper()
	recipient, _ := cli.ModeURL(receiver, "ok", 1)
	res, err := c.Send(context.Background(), key, cli.SendRequest{Channel: "webhook", Recipient: recipient, Payload: json.RawMessage(payload)})
	if err != nil {
		t.Fatal(err)
	}
	return res
}
