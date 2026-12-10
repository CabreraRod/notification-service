package main

import (
	"context"
	"errors"
	"strconv"

	"notification-service/internal/cli"
)

func cmdBurst(ctx context.Context, e *env, args []string) int {
	fs := e.newFlags("burst", "<n>", "Send n webhooks to the fake receiver at once, then wait until each is delivered or dead.")
	mode := fs.String("mode", "ok", "fake receiver mode: ok, fail_first, 400, 500, timeout")
	n := fs.Int("n", 1, "for --mode fail_first: how many requests fail first")
	concurrency := fs.Int("concurrency", 20, "requests at once")
	var w waitFlags
	w.bind(fs)
	pos, code, ok := e.parse(fs, args)
	if !ok {
		return code
	}
	if len(pos) != 1 {
		return e.usageError(fs, "needs the number of notifications to send")
	}
	count, err := strconv.Atoi(pos[0])
	switch {
	case err != nil || count < 1:
		return e.usageError(fs, "the number of notifications must be a positive integer, got %q", pos[0])
	case *n < 1:
		return e.usageError(fs, "--n must be at least 1")
	case *concurrency < 1:
		return e.usageError(fs, "--concurrency must be at least 1")
	}
	if code, ok := w.check(e, fs); !ok {
		return code
	}
	recipient, err := cli.ModeURL(e.g.workerReceiver, *mode, *n)
	if err != nil {
		return e.usageError(fs, "%v", err)
	}

	e.out.Infof("sending %d to %s ...", count, recipient)
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	r, err := cli.Burst(ctx, e.client, count, *concurrency, recipient, w.interval, e.out.BurstProgress)
	expectDead := cli.ExpectDead(*mode, *n)
	ok = err == nil && cli.BurstOK(r, expectDead)
	e.out.BurstSummary(r, expectDead, ok)
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		e.out.Errorf("gave up after %s", w.timeout)
		return cli.ExitUnreachable
	case errors.Is(err, context.Canceled):
		e.out.Errorf("interrupted")
		return cli.ExitUnreachable
	case err != nil:
		return e.fail(err)
	case r.Accepted == 0 && r.FirstErr != nil:
		// Nothing got in: say why (API down, wrong key, ...) and exit as that error does.
		e.out.Errorf("no notification was accepted: %v", r.FirstErr)
		return cli.ExitFor(r.FirstErr)
	case r.FirstErr != nil:
		e.out.Errorf("%d rejected; the first because: %v", r.Rejected, r.FirstErr)
		return cli.ExitFailed
	case !ok:
		return cli.ExitFailed
	}
	return cli.ExitOK
}
