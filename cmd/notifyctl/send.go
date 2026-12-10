package main

import (
	"context"
	"encoding/json"
	"time"

	"notification-service/internal/cli"
)

func cmdSend(ctx context.Context, e *env, args []string) int {
	fs := e.newFlags("send", "", "Submit one notification. Without --mode or --to, a webhook goes to the fake receiver in mode ok.")
	channel := fs.String("channel", "webhook", "webhook or email")
	mode := fs.String("mode", "", "fake receiver mode: ok, fail_first, 400, 500, timeout")
	n := fs.Int("n", 1, "for --mode fail_first: how many requests fail first")
	to := fs.String("to", "", "recipient: any webhook URL or email address (instead of --mode)")
	payload := fs.String("payload", "", `payload JSON object (default {"sent_by":"notifyctl","at":"<now>"})`)
	subject := fs.String("subject", "Hello from notifyctl", "email subject")
	body := fs.String("body", "Sent by notifyctl.", "email body")
	key := fs.String("key", "", "Idempotency-Key (default: a new one)")
	followIt := fs.Bool("follow", false, "then follow it until delivered or dead")
	var w waitFlags
	w.bind(fs)
	pos, code, ok := e.parse(fs, args)
	if !ok {
		return code
	}
	if len(pos) > 0 {
		return e.usageError(fs, "unexpected argument %q", pos[0])
	}
	if code, ok := w.check(e, fs); !ok {
		return code
	}

	req := cli.SendRequest{Channel: *channel}
	switch {
	case *mode != "" && *to != "":
		return e.usageError(fs, "--mode and --to cannot be used together")
	case *n < 1:
		return e.usageError(fs, "--n must be at least 1")
	case *channel == "email" && *mode != "":
		return e.usageError(fs, "--mode is for webhooks; give an email address with --to")
	case *channel == "email" && *to == "":
		return e.usageError(fs, "--channel email needs --to <address>")
	case *to != "":
		req.Recipient = *to
	default:
		m := *mode
		if m == "" {
			m = "ok"
		}
		u, err := cli.ModeURL(e.g.workerReceiver, m, *n)
		if err != nil {
			return e.usageError(fs, "%v", err)
		}
		req.Recipient = u
	}

	switch {
	case *payload != "":
		// Sent as given, even if it isn't valid JSON: the API's answer is the point.
		req.Payload = json.RawMessage(*payload)
	case *channel == "email":
		req.Payload = mustJSON(map[string]string{"subject": *subject, "body": *body})
	default:
		req.Payload = mustJSON(map[string]string{"sent_by": "notifyctl", "at": time.Now().UTC().Format(time.RFC3339)})
	}
	if *key == "" {
		*key = cli.NewKey("notifyctl")
	}

	res, err := e.client.Send(ctx, *key, req)
	if err != nil {
		return e.fail(err)
	}
	// With --json --follow, stdout carries one document: the final notification.
	if !*followIt || !e.g.json || res.HTTPStatus >= 400 {
		e.out.Send(res)
	}
	if res.HTTPStatus >= 400 {
		return cli.ExitFailed
	}
	if *followIt {
		return follow(ctx, e, res.ID, w)
	}
	return cli.ExitOK
}

func cmdStatus(ctx context.Context, e *env, args []string) int {
	fs := e.newFlags("status", "<id>", "Show a notification's status and every delivery attempt.")
	pos, code, ok := e.parse(fs, args)
	if !ok {
		return code
	}
	if len(pos) != 1 {
		return e.usageError(fs, "needs exactly one notification id")
	}
	n, err := e.client.Get(ctx, pos[0])
	if err != nil {
		return e.fail(err)
	}
	e.out.Notification(n)
	return cli.ExitOK
}

func cmdHealth(ctx context.Context, e *env, args []string) int {
	fs := e.newFlags("health", "", "Check the API's /healthz and /readyz.")
	pos, code, ok := e.parse(fs, args)
	if !ok {
		return code
	}
	if len(pos) > 0 {
		return e.usageError(fs, "unexpected argument %q", pos[0])
	}
	h, err := e.client.Health(ctx)
	if err != nil {
		return e.fail(err)
	}
	e.out.Health(h)
	if h.Healthz != 200 || h.Readyz != 200 {
		return cli.ExitFailed
	}
	return cli.ExitOK
}

// mustJSON encodes a value that cannot fail to encode.
func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
