package main

import (
	"context"

	"notification-service/internal/cli"
)

func cmdMetrics(ctx context.Context, e *env, args []string) int {
	fs := e.newFlags("metrics", "", "Show the service's counters, consumer lag and end-to-end latency from Prometheus.")
	pos, code, ok := e.parse(fs, args)
	if !ok {
		return code
	}
	if len(pos) > 0 {
		return e.usageError(fs, "unexpected argument %q", pos[0])
	}
	m, err := e.client.Metrics(ctx)
	if err != nil {
		return e.fail(err)
	}
	e.out.Metrics(m)
	return cli.ExitOK
}

func cmdReceiver(ctx context.Context, e *env, args []string) int {
	fs := e.newFlags("receiver", "stats|reset", "Show or clear what the fake webhook receiver acknowledged (duplicates = same notification id twice).")
	pos, code, ok := e.parse(fs, args)
	if !ok {
		return code
	}
	if len(pos) != 1 || (pos[0] != "stats" && pos[0] != "reset") {
		return e.usageError(fs, "needs stats or reset")
	}
	if pos[0] == "reset" {
		if err := e.client.ReceiverReset(ctx); err != nil {
			return e.fail(err)
		}
		e.out.Infof("fake receiver counters cleared")
		return cli.ExitOK
	}
	st, err := e.client.ReceiverStats(ctx)
	if err != nil {
		return e.fail(err)
	}
	e.out.ReceiverStats(st)
	return cli.ExitOK
}
