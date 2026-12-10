package cli

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Follow polls a notification every interval until it is delivered or dead.
// onChange (may be nil) gets the first read and every read whose status or
// attempt count differs from the one before. When ctx ends first, Follow
// returns the last notification it saw with ctx's error.
//
// If the very first read cannot reach the API, Follow fails at once: that is a
// wrong address, not a restart. Later, an unreachable API is retried until ctx
// ends (during a restart it is gone for a few seconds and the notification is
// still worth following); the error then names the last failure. An answer
// from the API that is not 200 stops it.
func Follow(ctx context.Context, c *Client, id string, interval time.Duration, onChange func(Notification)) (Notification, error) {
	var last Notification
	var lastUnreachable error
	seen := false
	// stopped is what to return once ctx ends, between polls or mid-request.
	stopped := func() (Notification, error) {
		if lastUnreachable != nil {
			return last, fmt.Errorf("%w (last error: %w)", ctx.Err(), lastUnreachable)
		}
		return last, ctx.Err()
	}
	for {
		n, err := c.Get(ctx, id)
		var unreachable *UnreachableError
		switch {
		case err == nil:
			if !seen || n.Status != last.Status || n.AttemptCount != last.AttemptCount {
				if onChange != nil {
					onChange(n)
				}
			}
			last, seen = n, true
			lastUnreachable = nil // the API is back: an earlier outage is not why we stop
			if IsTerminal(n.Status) {
				return n, nil
			}
		case errors.As(err, &unreachable):
			if !seen {
				return last, err
			}
			lastUnreachable = err // try again on the next tick
		default:
			if ctx.Err() != nil {
				return stopped()
			}
			return last, err
		}
		select {
		case <-ctx.Done():
			return stopped()
		case <-time.After(interval):
		}
	}
}
