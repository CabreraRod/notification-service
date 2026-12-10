package cli

import (
	"context"
	"errors"
	"time"
)

// Follow polls a notification every interval until it is delivered or dead.
// onChange (may be nil) gets the first read and every read whose status or
// attempt count differs from the one before. When ctx ends first, Follow
// returns the last notification it saw with ctx's error.
//
// A service that cannot be reached is retried until ctx ends: during a
// restart the API is gone for a few seconds and the notification is still
// worth following. An answer from the API that is not 200 stops it.
func Follow(ctx context.Context, c *Client, id string, interval time.Duration, onChange func(Notification)) (Notification, error) {
	var last Notification
	seen := false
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
			if IsTerminal(n.Status) {
				return n, nil
			}
		case errors.As(err, &unreachable):
			// Try again on the next tick.
		default:
			if ctx.Err() != nil {
				return last, ctx.Err()
			}
			return last, err
		}
		select {
		case <-ctx.Done():
			return last, ctx.Err()
		case <-time.After(interval):
		}
	}
}
