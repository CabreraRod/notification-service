package main

import (
	"context"
	"os"

	"notification-service/internal/cli"
	"notification-service/internal/tui"
)

func cmdUI(ctx context.Context, e *env, args []string) int {
	fs := e.newFlags("ui", "", "Open the full-screen menu. Needs a terminal.")
	pos, code, ok := e.parse(fs, args)
	if !ok {
		return code
	}
	if len(pos) > 0 {
		return e.usageError(fs, "unexpected argument %q", pos[0])
	}
	if !interactive(e.stdout) {
		return e.usageError(fs, "needs a terminal; use the other commands in scripts")
	}
	err := tui.Run(ctx, tui.Config{Client: e.client, WorkerReceiver: e.g.workerReceiver}, os.Stdin, e.stdout)
	switch {
	case ctx.Err() != nil:
		return cli.ExitUnreachable // stopped by a signal
	case err != nil:
		return e.fail(err)
	}
	return cli.ExitOK
}

// interactive reports whether stdin and out are both terminals.
func interactive(out any) bool {
	f, ok := out.(*os.File)
	return ok && isCharDevice(f) && isCharDevice(os.Stdin)
}

func isCharDevice(f *os.File) bool {
	st, err := f.Stat()
	return err == nil && st.Mode()&os.ModeCharDevice != 0
}
