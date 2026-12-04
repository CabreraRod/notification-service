package dispatch

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

var delayNow = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

func recordDueAt(t time.Time) *kgo.Record {
	return &kgo.Record{Headers: []kgo.RecordHeader{
		{Key: HeaderNotBefore, Value: []byte(strconv.FormatInt(t.UnixMilli(), 10))},
	}}
}

type spy struct {
	events []string
	slept  time.Duration
}

func (s *spy) pause()  { s.events = append(s.events, "pause") }
func (s *spy) resume() { s.events = append(s.events, "resume") }
func (s *spy) sleep(_ context.Context, d time.Duration) error {
	s.events = append(s.events, "sleep")
	s.slept = d
	return nil
}

func wait(s *spy, ctx context.Context, rec *kgo.Record) error {
	return WaitUntilDue(ctx, rec, func() time.Time { return delayNow }, s.pause, s.resume, s.sleep)
}

func TestWaitUntilDue_FutureSleepsAndPauses(t *testing.T) {
	s := &spy{}
	if err := wait(s, context.Background(), recordDueAt(delayNow.Add(5*time.Second))); err != nil {
		t.Fatal(err)
	}
	if s.slept != 5*time.Second {
		t.Fatalf("slept %v, want 5s", s.slept)
	}
	if len(s.events) != 3 || s.events[0] != "pause" || s.events[1] != "sleep" || s.events[2] != "resume" {
		t.Fatalf("events = %v, want [pause sleep resume]", s.events)
	}
}

func TestWaitUntilDue_PastNoSleep(t *testing.T) {
	s := &spy{}
	if err := wait(s, context.Background(), recordDueAt(delayNow.Add(-time.Second))); err != nil || len(s.events) != 0 {
		t.Fatalf("err %v, events %v; want no wait", err, s.events)
	}
}

func TestWaitUntilDue_NoHeader(t *testing.T) {
	s := &spy{}
	if err := wait(s, context.Background(), &kgo.Record{}); err != nil || len(s.events) != 0 {
		t.Fatalf("err %v, events %v; want no wait", err, s.events)
	}
}

func TestWaitUntilDue_MalformedHeader_Proceeds(t *testing.T) {
	s := &spy{}
	rec := &kgo.Record{Headers: []kgo.RecordHeader{{Key: HeaderNotBefore, Value: []byte("soon")}}}
	if err := wait(s, context.Background(), rec); err != nil || len(s.events) != 0 {
		t.Fatalf("err %v, events %v; want proceed without waiting", err, s.events)
	}
}

func TestWaitUntilDue_ContextCanceled_ReturnsErr_ResumeStillCalled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var events []string
	err := WaitUntilDue(ctx, recordDueAt(delayNow.Add(time.Minute)), func() time.Time { return delayNow },
		func() { events = append(events, "pause") }, func() { events = append(events, "resume") },
		SleepContext)
	if err == nil {
		t.Fatal("want error when the context is cancelled while waiting")
	}
	if len(events) != 2 || events[1] != "resume" {
		t.Fatalf("events = %v; the partition must be resumed", events)
	}
}
