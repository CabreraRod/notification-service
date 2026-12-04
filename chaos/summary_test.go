package main

import (
	"testing"
	"time"
)

func TestSchedule_Order(t *testing.T) {
	events := Schedule(3 * time.Minute)
	if len(events) != 5 {
		t.Fatalf("got %d events, want 5", len(events))
	}
	for i := 1; i < len(events); i++ {
		if events[i].At <= events[i-1].At {
			t.Fatalf("events not strictly increasing: %v then %v", events[i-1].At, events[i].At)
		}
	}
	if last := events[len(events)-1].At; last >= 3*time.Minute {
		t.Fatalf("last fault at %v, must happen while load is running", last)
	}
	want := []string{"kill worker", "kill relay", "restart postgres", "restart redpanda", "kill worker"}
	for i, e := range events {
		if e.Name != want[i] {
			t.Fatalf("event %d = %q, want %q", i, e.Name, want[i])
		}
	}
}

func TestSummarize(t *testing.T) {
	sent := map[string]Expect{
		"a": ExpectDelivered, "b": ExpectDelivered, "c": ExpectDead,
		"d": ExpectDelivered, "e": ExpectDelivered,
	}
	final := map[string]string{
		"a": "delivered",
		"b": "delivered",
		"c": "dead",
		"d": "retrying", // never finished: lost
		"e": "dead",     // finished, but not how it should have
	}

	s := Summarize(sent, final)

	if s.Accepted != 5 || s.Delivered != 2 || s.Dead != 2 || s.Lost != 1 || s.Unexpected != 1 {
		t.Fatalf("summary = %+v", s)
	}
	if len(s.LostIDs) != 1 || s.LostIDs[0] != "d" {
		t.Fatalf("lost ids = %v", s.LostIDs)
	}
}

func TestSummarize_MissingFinalStatusIsLost(t *testing.T) {
	s := Summarize(map[string]Expect{"a": ExpectDelivered}, map[string]string{})
	if s.Lost != 1 {
		t.Fatalf("summary = %+v", s)
	}
}
