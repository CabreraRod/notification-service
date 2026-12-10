// Command notifyctl sends notifications to a running notification-service
// stack, follows them, and shows what happened. It is a development and demo
// tool: see docs/api.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"notification-service/internal/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr, os.Getenv)
	stop()
	os.Exit(code)
}

const usage = `notifyctl: try the notification service by hand.

Usage: notifyctl [global flags] <command> [flags]

In a terminal, notifyctl with no command opens a full-screen menu (also: notifyctl ui).

Commands:
  ui            full-screen menu: send, follow, burst, metrics, receiver
  send          submit one notification
  status <id>   show a notification and its attempts
  follow <id>   print each change until it is delivered or dead
  burst <n>     send n at once and wait until each is delivered or dead
  metrics       counters, consumer lag and latency from Prometheus
  receiver stats|reset
                what the fake receiver acknowledged, or clear it
  health        check the API's /healthz and /readyz

Global flags (also accepted after the command):
  --api URL                      API address (env NOTIFYCTL_API, default http://localhost:8080)
  --api-key KEY                  API key (env NOTIFYCTL_API_KEY, default dev-api-key)
  --receiver URL                 fake receiver, as seen from here (env NOTIFYCTL_RECEIVER, default http://localhost:8090)
  --prometheus URL               Prometheus (env NOTIFYCTL_PROMETHEUS, default http://localhost:9090)
  --receiver-url-for-worker URL  fake receiver, as the worker sees it (default http://fakereceiver:8090)
  --json                         print JSON only on stdout
  --no-color                     no colours (also NO_COLOR)

Run "notifyctl <command> -h" for a command's flags.
Exit codes: 0 ok, 1 rejected or dead, 2 usage error, 3 unreachable or timed out.
`

// globals are the flags every command accepts.
type globals struct {
	api, apiKey, receiver, prometheus, workerReceiver string
	json, noColor                                     bool

	// apiKeyFlag is --api-key as given. It has no default, so -h never
	// prints the key that came from NOTIFYCTL_API_KEY; apply copies it.
	apiKeyFlag string
}

// apply makes a given --api-key win over the environment and the default.
func (g *globals) apply() {
	if g.apiKeyFlag != "" {
		g.apiKey = g.apiKeyFlag
	}
}

// bind registers the global flags on fs, with the current values as defaults,
// so they can come before or after the command name.
func (g *globals) bind(fs *flag.FlagSet) {
	fs.StringVar(&g.api, "api", g.api, "API address")
	fs.StringVar(&g.apiKeyFlag, "api-key", "", "API key (default: NOTIFYCTL_API_KEY, else dev-api-key)")
	fs.StringVar(&g.receiver, "receiver", g.receiver, "fake receiver address, as seen from here")
	fs.StringVar(&g.prometheus, "prometheus", g.prometheus, "Prometheus address")
	fs.StringVar(&g.workerReceiver, "receiver-url-for-worker", g.workerReceiver, "fake receiver address, as the worker sees it")
	fs.BoolVar(&g.json, "json", g.json, "print JSON only on stdout")
	fs.BoolVar(&g.noColor, "no-color", g.noColor, "disable colours")
}

// env is what every command starts from.
type env struct {
	g      globals
	stdout io.Writer
	stderr io.Writer
	getenv func(string) string

	// Set by parse.
	client *cli.Client
	out    *cli.Printer
}

// newFlags returns a command's flag set; positional describes its arguments
// in the usage line.
func (e *env) newFlags(name, positional, summary string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	fs.Usage = func() {
		fmt.Fprintf(e.stderr, "Usage: notifyctl %s [flags] %s\n\n%s\n\nFlags:\n", name, positional, summary)
		fs.PrintDefaults()
	}
	return fs
}

// parse adds the global flags to fs, parses args and builds the client and
// printer. It returns the positional arguments, or an exit code when parsing
// ends the command (-h, or a usage error).
func (e *env) parse(fs *flag.FlagSet, args []string) ([]string, int, bool) {
	e.g.bind(fs)
	// The flag package stops at the first positional argument; keep going so
	// flags may also follow it ("status <id> --json").
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, cli.ExitOK, false
			}
			return nil, cli.ExitUsage, false
		}
		e.g.apply()
		args = fs.Args()
		if len(args) == 0 {
			break
		}
		pos = append(pos, args[0])
		args = args[1:]
	}
	e.client = &cli.Client{
		API:        strings.TrimRight(e.g.api, "/"),
		APIKey:     e.g.apiKey,
		Receiver:   strings.TrimRight(e.g.receiver, "/"),
		Prometheus: strings.TrimRight(e.g.prometheus, "/"),
	}
	e.out = &cli.Printer{Out: e.stdout, Err: e.stderr, JSON: e.g.json,
		Color: !e.g.json && !e.g.noColor && e.getenv("NO_COLOR") == "" && colorTerminal(e.stdout)}
	return pos, 0, true
}

// usageError reports a bad argument the flag package cannot catch.
func (e *env) usageError(fs *flag.FlagSet, format string, args ...any) int {
	fmt.Fprintf(e.stderr, "notifyctl %s: %s\n", fs.Name(), fmt.Sprintf(format, args...))
	fmt.Fprintf(e.stderr, "Run \"notifyctl %s -h\" for its flags.\n", fs.Name())
	return cli.ExitUsage
}

// fail prints err for a person and returns its exit code.
func (e *env) fail(err error) int {
	e.out.Errorf("%v", err)
	return cli.ExitFor(err)
}

type command func(ctx context.Context, e *env, args []string) int

func commands() map[string]command {
	return map[string]command{
		"send":     cmdSend,
		"status":   cmdStatus,
		"follow":   cmdFollow,
		"burst":    cmdBurst,
		"metrics":  cmdMetrics,
		"receiver": cmdReceiver,
		"health":   cmdHealth,
		"ui":       cmdUI,
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	e := &env{stdout: stdout, stderr: stderr, getenv: getenv, g: globals{
		api:            envOr(getenv, "NOTIFYCTL_API", "http://localhost:8080"),
		apiKey:         envOr(getenv, "NOTIFYCTL_API_KEY", "dev-api-key"),
		receiver:       envOr(getenv, "NOTIFYCTL_RECEIVER", "http://localhost:8090"),
		prometheus:     envOr(getenv, "NOTIFYCTL_PROMETHEUS", "http://localhost:9090"),
		workerReceiver: "http://fakereceiver:8090",
	}}
	fs := flag.NewFlagSet("notifyctl", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, usage) }
	e.g.bind(fs)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return cli.ExitOK
		}
		return cli.ExitUsage
	}
	e.g.apply()
	rest := fs.Args()
	if len(rest) == 0 {
		if interactive(stdout) {
			return cmdUI(ctx, e, nil)
		}
		fmt.Fprint(stderr, usage)
		return cli.ExitUsage
	}
	if rest[0] == "help" {
		fmt.Fprint(stderr, usage)
		return cli.ExitOK
	}
	cmd, ok := commands()[rest[0]]
	if !ok {
		fmt.Fprintf(stderr, "notifyctl: unknown command %q\n\n%s", rest[0], usage)
		return cli.ExitUsage
	}
	return cmd(ctx, e, rest[1:])
}

func envOr(getenv func(string) string, name, def string) string {
	if v := getenv(name); v != "" {
		return v
	}
	return def
}
