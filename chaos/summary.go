package main

import (
	"errors"
	"net/url"
	"sort"
	"time"
)

// Expect is the terminal status a notification should reach, given the
// fakereceiver mode it was sent to.
type Expect string

const (
	ExpectDelivered Expect = "delivered"
	ExpectDead      Expect = "dead"
)

// Fault is one disruption injected while load runs.
type Fault struct {
	At   time.Duration // offset from the start of the run
	Name string
	Args [][]string // docker compose argument lists, run in order
}

// Schedule spreads the faults across the load duration: crash the worker,
// crash the relay, restart Postgres, stop the worker gracefully, restart
// Redpanda, crash the worker again. "kill" is SIGKILL (no shutdown code runs);
// "stop" is SIGTERM (a deploy); "restart" is a clean stop/start.
func Schedule(load time.Duration) []Fault {
	at := func(fraction float64) time.Duration { return time.Duration(float64(load) * fraction) }
	return []Fault{
		{at(0.10), "kill worker", [][]string{{"kill", "worker"}, {"start", "worker"}}},
		{at(0.24), "kill relay", [][]string{{"kill", "relay"}, {"start", "relay"}}},
		{at(0.38), "restart postgres", [][]string{{"restart", "postgres"}}},
		{at(0.52), "stop worker (SIGTERM)", [][]string{{"stop", "worker"}, {"start", "worker"}}},
		{at(0.66), "restart redpanda", [][]string{{"restart", "redpanda"}}},
		{at(0.80), "kill worker", [][]string{{"kill", "worker"}, {"start", "worker"}}},
	}
}

// Summary is what a chaos run reports.
type Summary struct {
	Accepted   int      `json:"accepted"`
	Delivered  int      `json:"delivered"`
	Dead       int      `json:"dead"`
	Lost       int      `json:"lost"`       // accepted but not delivered/dead when the run ended
	Unexpected int      `json:"unexpected"` // terminal, but not the expected status
	LostIDs    []string `json:"lost_ids,omitempty"`
}

// Summarize compares every accepted notification's final status with what
// it should have become. A notification with no terminal status is lost.
func Summarize(sent map[string]Expect, final map[string]string) Summary {
	s := Summary{Accepted: len(sent)}
	for id, want := range sent {
		switch got := final[id]; got {
		case "delivered", "dead":
			if got == "delivered" {
				s.Delivered++
			} else {
				s.Dead++
			}
			if Expect(got) != want {
				s.Unexpected++
			}
		default:
			s.Lost++
			s.LostIDs = append(s.LostIDs, id)
		}
	}
	sort.Strings(s.LostIDs)
	return s
}

// Rejections records requests that were not accepted: how many, why, and
// when (as offsets from the start of the run), so the report can show they
// line up with the injected faults. The caller serializes calls to Add.
type Rejections struct {
	Count   int            `json:"count"`
	ByCause map[string]int `json:"by_cause"`
	FirstAt string         `json:"first_at"`
	LastAt  string         `json:"last_at"`
	first   time.Duration
	last    time.Duration
}

// Add records one rejection that happened at, during a run started at start.
func (r *Rejections) Add(at, start time.Time, err error) {
	if r.ByCause == nil {
		r.ByCause = map[string]int{}
	}
	offset := at.Sub(start).Round(time.Second)
	if r.Count == 0 || offset < r.first {
		r.first = offset
	}
	if r.Count == 0 || offset > r.last {
		r.last = offset
	}
	r.Count++
	r.ByCause[cause(err)]++
	r.FirstAt, r.LastAt = r.first.String(), r.last.String()
}

// cause shortens an error to something worth grouping by: the innermost
// message of a *url.Error, capped in length.
func cause(err error) string {
	var uerr *url.Error
	if errors.As(err, &uerr) {
		err = uerr.Err
	}
	msg := err.Error()
	if len(msg) > 120 {
		msg = msg[:120]
	}
	return msg
}
