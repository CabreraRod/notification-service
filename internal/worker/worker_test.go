package worker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/delivery"
	"notification-service/internal/dispatch"
	"notification-service/internal/message"
	"notification-service/internal/store"
)

// claimRecorder is an AttemptStore that records claims and never grants one,
// so the processor stops right after claiming: enough to see what the handler
// passed it.
type claimRecorder struct {
	mu     sync.Mutex
	claims []message.Message
}

func (c *claimRecorder) ClaimAttempt(_ context.Context, id uuid.UUID, attempt int) (store.Notification, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.claims = append(c.claims, message.Message{NotificationID: id, Attempt: attempt})
	return store.Notification{}, false, nil
}

func (c *claimRecorder) CompleteAttempt(context.Context, store.AttemptRecord, store.Status) (bool, error) {
	return false, errors.New("not expected: no attempt was claimed")
}

type noRouter struct{}

func (noRouter) Route(context.Context, store.Notification, int, delivery.Result) (store.Status, error) {
	return "", errors.New("not expected: nothing was delivered")
}

func newHandler(t *testing.T) (dispatch.HandleFunc, *claimRecorder, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	st := &claimRecorder{}
	proc := dispatch.NewProcessor(st, map[store.Channel]delivery.Deliverer{}, noRouter{}, logger)
	return handler(proc, logger), st, &logs
}

func TestHandler_PassesTheDecodedMessageOn(t *testing.T) {
	h, st, _ := newHandler(t)
	msg := message.Message{NotificationID: uuid.New(), Attempt: 2}
	if err := h(context.Background(), &kgo.Record{Topic: "notifications.retry.1", Value: msg.Encode()}); err != nil {
		t.Fatal(err)
	}
	if len(st.claims) != 1 || st.claims[0] != msg {
		t.Fatalf("claims = %+v, want [%+v]", st.claims, msg)
	}
}

// An undecodable record returns nil, so the consumer commits past it instead
// of retrying it forever and blocking its partition. It is logged instead.
func TestHandler_DropsUndecodableRecords(t *testing.T) {
	h, st, logs := newHandler(t)
	rec := &kgo.Record{Topic: "notifications.dispatch", Partition: 4, Offset: 17, Value: []byte("not json")}
	if err := h(context.Background(), rec); err != nil {
		t.Fatalf("handler returned %v; it must not block the partition", err)
	}
	if len(st.claims) != 0 {
		t.Fatalf("an undecodable record reached the processor: %+v", st.claims)
	}
	for _, want := range []string{"dropping undecodable record", "partition=4", "offset=17", "level=ERROR"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("log does not contain %q:\n%s", want, logs.String())
		}
	}
}

func notBefore(t time.Time) []kgo.RecordHeader {
	return []kgo.RecordHeader{{Key: dispatch.HeaderNotBefore, Value: []byte(strconv.FormatInt(t.UnixMilli(), 10))}}
}

func TestWaitUntilDue_WaitsWithThePartitionPaused(t *testing.T) {
	var pauses, resumes int
	start := time.Now()
	rec := &kgo.Record{Headers: notBefore(start.Add(150 * time.Millisecond))}
	if err := waitUntilDue(context.Background(), rec, func() { pauses++ }, func() { resumes++ }); err != nil {
		t.Fatal(err)
	}
	if waited := time.Since(start); waited < 140*time.Millisecond {
		t.Errorf("returned after %v, before the not-before time", waited)
	}
	if pauses != 1 || resumes != 1 {
		t.Errorf("pause %d, resume %d; want 1 each", pauses, resumes)
	}
}

func TestWaitUntilDue_DueRecordsGoAtOnce(t *testing.T) {
	for name, rec := range map[string]*kgo.Record{
		"first attempt, no header": {},
		"not-before in the past":   {Headers: notBefore(time.Now().Add(-time.Minute))},
	} {
		t.Run(name, func(t *testing.T) {
			paused := false
			start := time.Now()
			if err := waitUntilDue(context.Background(), rec, func() { paused = true }, func() {}); err != nil {
				t.Fatal(err)
			}
			if paused || time.Since(start) > 50*time.Millisecond {
				t.Errorf("waited (paused=%v) for a record that was already due", paused)
			}
		})
	}
}

func TestWaitUntilDue_StopsOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	resumed := false
	rec := &kgo.Record{Headers: notBefore(time.Now().Add(time.Hour))}
	err := waitUntilDue(ctx, rec, func() {}, func() { resumed = true })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if !resumed {
		t.Error("the partition was left paused")
	}
}
