package main

import (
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
// crash the relay, restart Postgres, restart Redpanda, crash the worker again.
// "kill" is SIGKILL (no graceful shutdown); "restart" is a clean stop/start.
func Schedule(load time.Duration) []Fault {
	at := func(fraction float64) time.Duration { return time.Duration(float64(load) * fraction) }
	return []Fault{
		{at(0.11), "kill worker", [][]string{{"kill", "worker"}, {"start", "worker"}}},
		{at(0.28), "kill relay", [][]string{{"kill", "relay"}, {"start", "relay"}}},
		{at(0.44), "restart postgres", [][]string{{"restart", "postgres"}}},
		{at(0.61), "restart redpanda", [][]string{{"restart", "redpanda"}}},
		{at(0.78), "kill worker", [][]string{{"kill", "worker"}, {"start", "worker"}}},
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
