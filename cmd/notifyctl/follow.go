package main

import (
	"context"
	"errors"
	"flag"
	"strings"
	"time"

	"notification-service/internal/cli"
)

// waitFlags are the flags of every command that waits for notifications.
type waitFlags struct {
	interval, timeout time.Duration
}

func (w *waitFlags) bind(fs *flag.FlagSet) {
	fs.DurationVar(&w.interval, "interval", time.Second, "how often to poll")
	// The 500 and timeout modes take about 11 minutes to run out of retries.
	fs.DurationVar(&w.timeout, "timeout", 15*time.Minute, "give up after this long")
}

func (w waitFlags) check(e *env, fs *flag.FlagSet) (int, bool) {
	if w.interval <= 0 || w.timeout <= 0 {
		return e.usageError(fs, "--interval and --timeout must be positive"), false
	}
	return 0, true
}

func cmdFollow(ctx context.Context, e *env, args []string) int {
	fs := e.newFlags("follow", "<id>", "Print each change of a notification until it is delivered or dead.")
	var w waitFlags
	w.bind(fs)
	pos, code, ok := e.parse(fs, args)
	if !ok {
		return code
	}
	if len(pos) != 1 {
		return e.usageError(fs, "needs exactly one notification id")
	}
	if code, ok := w.check(e, fs); !ok {
		return code
	}
	return follow(ctx, e, pos[0], w)
}

// follow waits for a notification to finish and prints it. Exit code:
// delivered 0, dead 1, timeout or Ctrl+C 3.
func follow(ctx context.Context, e *env, id string, w waitFlags) int {
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	n, err := cli.Follow(ctx, e.client, id, w.interval, e.out.FollowLine)
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		e.out.Errorf("gave up after %s; last status %s%s", w.timeout, statusOr(n), lastError(err))
		return cli.ExitUnreachable
	case errors.Is(err, context.Canceled):
		e.out.Errorf("interrupted; last status %s%s", statusOr(n), lastError(err))
		return cli.ExitUnreachable
	case err != nil:
		return e.fail(err)
	}
	if !e.g.json {
		e.out.Infof("")
	}
	e.out.Notification(n)
	if n.Status == "dead" {
		return cli.ExitFailed
	}
	return cli.ExitOK
}

// lastError returns the "(last error: …)" Follow adds to a context error, if any.
func lastError(err error) string {
	if _, rest, ok := strings.Cut(err.Error(), " (last error: "); ok {
		return " (last error: " + rest
	}
	return ""
}

func statusOr(n cli.Notification) string {
	if n.Status == "" {
		return "unknown"
	}
	return n.Status
}
