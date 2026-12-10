package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

// BurstResult counts what happened to a burst. InFlight is accepted but not
// yet delivered or dead.
type BurstResult struct {
	Sent      int      `json:"sent"`
	Accepted  int      `json:"accepted"`
	Rejected  int      `json:"rejected"`
	Delivered int      `json:"delivered"`
	Dead      int      `json:"dead"`
	InFlight  int      `json:"in_flight"`
	IDs       []string `json:"ids"`

	// FirstErr is why the first rejected send was rejected: an
	// *UnreachableError, or an *APIError with the API's message.
	FirstErr   error  `json:"-"`
	FirstError string `json:"first_error,omitempty"` // FirstErr's text, for --json
}

// Burst sends n webhooks to recipient with up to concurrency requests at a
// time, then polls the accepted ones every interval until none is in flight.
// progress (may be nil) gets the counts after each poll. When ctx ends first,
// Burst returns the counts so far with ctx's error.
//
// A send that gets no answer counts as rejected: it may or may not have been
// accepted, and without its id it cannot be followed.
func Burst(ctx context.Context, c *Client, n, concurrency int, recipient string, interval time.Duration, progress func(BurstResult)) (BurstResult, error) {
	var r BurstResult
	ids := make([]string, n) // by index, so the order is stable
	var mu sync.Mutex
	forEach(ctx, n, concurrency, func(i int) {
		payload, _ := json.Marshal(map[string]int{"n": i + 1}) // ints always encode
		res, err := c.Send(ctx, NewKey("notifyctl-burst"), SendRequest{
			Channel: "webhook", Recipient: recipient, Payload: payload})
		mu.Lock()
		defer mu.Unlock()
		r.Sent++
		if err == nil && res.HTTPStatus >= 300 {
			err = &APIError{HTTPStatus: res.HTTPStatus, Message: res.Error, Field: res.Field}
		}
		if err != nil {
			r.Rejected++
			if r.FirstErr == nil && ctx.Err() == nil {
				r.FirstErr, r.FirstError = err, err.Error()
			}
			return
		}
		r.Accepted++
		ids[i] = res.ID
	})
	r.IDs = make([]string, 0, n) // [] rather than null in JSON
	for _, id := range ids {
		if id != "" {
			r.IDs = append(r.IDs, id)
		}
	}
	r.InFlight = r.Accepted
	if ctx.Err() != nil {
		return r, ctx.Err()
	}
	if r.Accepted == 0 {
		return r, nil // nothing to wait for
	}

	status := make(map[string]string, len(r.IDs))
	for {
		var pending []string
		for _, id := range r.IDs {
			if !IsTerminal(status[id]) {
				pending = append(pending, id)
			}
		}
		forEach(ctx, len(pending), concurrency, func(i int) {
			nf, err := c.Get(ctx, pending[i])
			if err != nil {
				return // unknown this round; asked again on the next
			}
			mu.Lock()
			status[pending[i]] = nf.Status
			mu.Unlock()
		})
		r.Delivered, r.Dead = 0, 0
		for _, s := range status {
			switch s {
			case "delivered":
				r.Delivered++
			case "dead":
				r.Dead++
			}
		}
		r.InFlight = r.Accepted - r.Delivered - r.Dead
		if ctx.Err() != nil {
			return r, ctx.Err()
		}
		if progress != nil {
			progress(r)
		}
		if r.InFlight == 0 {
			return r, nil
		}
		select {
		case <-ctx.Done():
			return r, ctx.Err()
		case <-time.After(interval):
		}
	}
}

// forEach calls f(0..n-1) with at most concurrency calls at once. It stops
// starting new calls once ctx ends and waits for the running ones.
func forEach(ctx context.Context, n, concurrency int, f func(i int)) {
	sem := make(chan struct{}, max(concurrency, 1))
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			f(i)
		}()
	}
	wg.Wait()
}

// BurstOK reports whether a finished burst came out as its mode predicts:
// nothing rejected or left in flight, and either none dead or, when
// expectDead, none delivered.
func BurstOK(r BurstResult, expectDead bool) bool {
	if r.InFlight != 0 || r.Rejected != 0 {
		return false
	}
	if expectDead {
		return r.Delivered == 0
	}
	return r.Dead == 0
}

func (r BurstResult) String() string {
	return fmt.Sprintf("sent %d, accepted %d, rejected %d, delivered %d, dead %d, in flight %d",
		r.Sent, r.Accepted, r.Rejected, r.Delivered, r.Dead, r.InFlight)
}
