package tui

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"

	"notification-service/internal/cli"
)

// stack fakes the API, the fake receiver and Prometheus on one server.
// statuses[i] is what GET answers on the i-th read of a notification; the
// last one repeats.
type stack struct {
	mu       sync.Mutex
	posts    []map[string]any
	reads    map[string]int
	resets   int
	statuses []string
	srv      *httptest.Server
}

func newStack(t *testing.T, statuses ...string) *stack {
	t.Helper()
	s := &stack{reads: map[string]int{}, statuses: statuses}
	s.srv = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *stack) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/notifications":
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		s.posts = append(s.posts, req)
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"id":"n-%d","status":"accepted"}`, len(s.posts))
	case strings.HasPrefix(r.URL.Path, "/v1/notifications/"):
		id := strings.TrimPrefix(r.URL.Path, "/v1/notifications/")
		i := min(s.reads[id], len(s.statuses)-1)
		s.reads[id]++
		st := s.statuses[i]
		k := i + 1 // attempts made by the i-th read
		if s.statuses[0] == "accepted" {
			k--
		}
		attempts := []string{}
		for a := 1; a <= k; a++ {
			res, code := "retryable_error", 500
			if a == k && st == "delivered" {
				res, code = "success", 200
			}
			if a == k && st == "dead" {
				res, code = "permanent_error", 400
			}
			attempts = append(attempts, fmt.Sprintf(`{"attempt":%d,"result":%q,"http_status":%d,"duration_ms":3,"created_at":"2026-12-10T10:00:00Z"}`, a, res, code))
		}
		fmt.Fprintf(w, `{"id":%q,"channel":"webhook","recipient":"x","status":%q,"attempt_count":%d,"attempts":[%s]}`,
			id, st, len(attempts), strings.Join(attempts, ","))
	case r.URL.Path == "/healthz" || r.URL.Path == "/readyz":
		fmt.Fprint(w, `{"status":"ok"}`)
	case r.URL.Path == "/stats":
		fmt.Fprint(w, `{"received":7,"unique":6,"duplicates":1}`)
	case r.URL.Path == "/reset":
		s.resets++
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Path == "/api/v1/query":
		q := r.URL.Query().Get("query")
		res := "[]"
		switch {
		case strings.Contains(q, "notif_accepted_total"):
			res = `[{"metric":{"channel":"webhook"},"value":[1,"5"]}]`
		case strings.Contains(q, "notif_delivered_total"):
			res = `[{"metric":{"channel":"webhook"},"value":[1,"4"]}]`
		case strings.Contains(q, "histogram_quantile(0.5"):
			res = `[{"metric":{},"value":[1,"NaN"]}]`
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":%s}}`, res)
	default:
		http.NotFound(w, r)
	}
}

func (s *stack) client() *cli.Client {
	return &cli.Client{API: s.srv.URL, APIKey: "k", Receiver: s.srv.URL, Prometheus: s.srv.URL}
}

func (s *stack) postsCopy() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]any(nil), s.posts...)
}

// driver runs the model the way Bubble Tea would, synchronously: every
// command is run and its message fed back, until nothing is left. Waits are
// skipped, and the 5s refresh loop does not repeat.
type driver struct {
	t    *testing.T
	m    Model
	quit bool
}

func newDriver(t *testing.T, c *cli.Client) *driver {
	m := New(context.Background(), Config{Client: c, WorkerReceiver: "http://fakereceiver:8090"})
	m.after = func(_ time.Duration, msg tea.Msg) tea.Cmd {
		if _, ok := msg.(refreshMsg); ok {
			return nil
		}
		return func() tea.Msg { return msg }
	}
	return &driver{t: t, m: m}
}

func (d *driver) feed(msgs ...tea.Msg) {
	d.t.Helper()
	queue := msgs
	for steps := 0; len(queue) > 0; steps++ {
		if steps > 2000 {
			d.t.Fatal("the model never settles")
		}
		msg := queue[0]
		queue = queue[1:]
		if _, ok := msg.(tea.QuitMsg); ok {
			d.quit = true
			continue
		}
		next, cmd := d.m.Update(msg)
		d.m = next.(Model)
		queue = append(queue, run(cmd)...)
	}
}

func run(cmd tea.Cmd) []tea.Msg {
	if cmd == nil {
		return nil
	}
	switch msg := cmd().(type) {
	case nil:
		return nil
	case tea.BatchMsg:
		var out []tea.Msg
		for _, c := range msg {
			out = append(out, run(c)...)
		}
		return out
	default:
		return []tea.Msg{msg}
	}
}

// press feeds keys: "enter", "down", "esc", "tab", "backspace", "ctrl+c", or
// text typed one character at a time.
func (d *driver) press(keys ...string) {
	d.t.Helper()
	special := map[string]tea.KeyPressMsg{
		"enter":     {Code: tea.KeyEnter},
		"down":      {Code: tea.KeyDown},
		"up":        {Code: tea.KeyUp},
		"left":      {Code: tea.KeyLeft},
		"right":     {Code: tea.KeyRight},
		"esc":       {Code: tea.KeyEscape},
		"tab":       {Code: tea.KeyTab},
		"backspace": {Code: tea.KeyBackspace},
		"ctrl+c":    {Code: 'c', Mod: tea.ModCtrl},
	}
	for _, k := range keys {
		if msg, ok := special[k]; ok {
			d.feed(msg)
			continue
		}
		for _, r := range k {
			d.feed(tea.KeyPressMsg{Code: r, Text: string(r)})
		}
	}
}

var ansi = regexp.MustCompile(`\x1b\[[0-9;:]*[A-Za-z]`)

// screen is the rendered screen without colours.
func (d *driver) screen() string { return ansi.ReplaceAllString(d.m.Render(), "") }

func (d *driver) want(parts ...string) {
	d.t.Helper()
	s := d.screen()
	for _, p := range parts {
		if !strings.Contains(s, p) {
			d.t.Fatalf("screen lacks %q:\n%s", p, s)
		}
	}
}

func (d *driver) wantNot(parts ...string) {
	d.t.Helper()
	s := d.screen()
	for _, p := range parts {
		if strings.Contains(s, p) {
			d.t.Fatalf("screen has %q:\n%s", p, s)
		}
	}
}

func TestMenu_MoveOpenAndQuit(t *testing.T) {
	d := newDriver(t, newStack(t, "delivered").client())
	d.want("▸ 1  Send a webhook", "q quit")
	d.press("down", "down")
	d.want("▸ 3  Look up a notification")
	d.press("up", "up", "up") // wraps around
	d.want("▸ 6  Fake receiver")
	d.press("5")
	d.want("Metrics", "esc back to menu")
	d.press("q") // inside a panel q is not quit
	if d.quit {
		t.Fatal("q quit from inside a panel")
	}
	d.press("esc", "q")
	if !d.quit {
		t.Fatal("q in the menu did not quit")
	}
}

func TestWebhook_FailFirstIsFollowedToDelivered(t *testing.T) {
	s := newStack(t, "accepted", "retrying", "delivered")
	d := newDriver(t, s.client())
	d.press("1", "down", "enter") // fail_first
	posts := s.postsCopy()
	if len(posts) != 1 || posts[0]["recipient"] != "http://fakereceiver:8090/hook?mode=fail_first&n=1" || posts[0]["channel"] != "webhook" {
		t.Fatalf("posts = %v", posts)
	}
	d.want("HTTP 202", "n-1", "retrying", "#1 retryable_error 500", "delivered", "#2 success", "enter again")
	if d.m.lastID != "n-1" {
		t.Fatalf("lastID = %q", d.m.lastID)
	}
	d.press("enter") // back to choosing
	d.want("How should the fake receiver answer?")
}

func TestWebhook_400EndsDead(t *testing.T) {
	s := newStack(t, "dead")
	d := newDriver(t, s.client())
	d.press("1", "down", "down", "enter")
	if got := s.postsCopy()[0]["recipient"]; got != "http://fakereceiver:8090/hook?mode=400" {
		t.Fatalf("recipient = %v", got)
	}
	d.want("dead", "permanent_error 400")
}

func TestEmail_SendsTheForm(t *testing.T) {
	s := newStack(t, "delivered")
	d := newDriver(t, s.client())
	d.press("2", "tab", "tab", "!", "enter")
	posts := s.postsCopy()
	if len(posts) != 1 {
		t.Fatalf("posts = %v", posts)
	}
	p := posts[0]
	payload, _ := p["payload"].(map[string]any)
	if p["channel"] != "email" || p["recipient"] != "user@example.com" ||
		payload["subject"] != "Hello from notifyctl" || payload["body"] != "Sent by notifyctl.!" {
		t.Fatalf("post = %v", p)
	}
	d.want("delivered")
}

func TestEmail_QIsTypedNotQuit(t *testing.T) {
	d := newDriver(t, newStack(t, "delivered").client())
	d.press("2", "q")
	if d.quit {
		t.Fatal("q in a text field quit")
	}
	if v := d.m.email.fields[0].Value(); v != "user@example.comq" {
		t.Fatalf("to = %q", v)
	}
	d.press("ctrl+c")
	if !d.quit {
		t.Fatal("ctrl+c did not quit from a text field")
	}
}

func TestLookup_StartsFromTheLastSent(t *testing.T) {
	s := newStack(t, "delivered")
	d := newDriver(t, s.client())
	d.press("1", "enter", "esc", "3")
	if v := d.m.lookup.Value(); v != "n-1" {
		t.Fatalf("lookup starts with %q, want the last sent", v)
	}
	d.press("enter")
	d.want("n-1", "delivered", "#1 success")
}

func TestBurst_CountsAndVerdict(t *testing.T) {
	s := newStack(t, "delivered")
	d := newDriver(t, s.client())
	d.press("4", "backspace", "backspace", "backspace", "x3", "enter") // letters are ignored
	if n := len(s.postsCopy()); n != 3 {
		t.Fatalf("posts = %d, want 3", n)
	}
	d.want("3 delivered", "sent 3, accepted 3", "as expected: all delivered")
}

func TestBurst_RejectsBadCount(t *testing.T) {
	s := newStack(t, "delivered")
	d := newDriver(t, s.client())
	d.press("4", "backspace", "backspace", "backspace", "0", "enter")
	d.want("give a number from 1 to 10000")
	if n := len(s.postsCopy()); n != 0 {
		t.Fatalf("posts = %d", n)
	}
}

// Header and footer after a refresh: everything up, totals summed, and the
// quantile with no data shown as a dash.
func TestRefresh_HeaderAndCounters(t *testing.T) {
	d := newDriver(t, newStack(t, "delivered").client())
	d.want("○ receiver", "waiting for Prometheus")
	d.feed(d.m.Init()())
	d.want("● receiver", "● Prometheus", "accepted 5", "delivered 4", "dead 0", "p50 —")
	d.wantNot("NaN", "down")
}

func closedURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	u := "http://" + l.Addr().String()
	_ = l.Close()
	return u
}

func TestUnreachable_ShownNotFatal(t *testing.T) {
	u := closedURL(t)
	d := newDriver(t, &cli.Client{API: u, Receiver: u, Prometheus: u})
	d.feed(refreshMsg{})
	d.want("API "+u+" down", "receiver down", "Prometheus down", "metrics unavailable")
	d.press("1", "enter")
	d.want("error: cannot reach " + u)
}

func TestReceiver_StatsAndReset(t *testing.T) {
	s := newStack(t, "delivered")
	d := newDriver(t, s.client())
	d.press("6")
	d.want("received 7  unique 6  duplicates 1")
	d.press("r")
	s.mu.Lock()
	resets := s.resets
	s.mu.Unlock()
	if resets != 1 {
		t.Fatalf("resets = %d", resets)
	}
	d.want("counters cleared")
}

// Leaving a panel abandons what it was doing: a late answer is dropped, even
// when a new send is already waiting for its own.
func TestEsc_DropsLateResults(t *testing.T) {
	s := newStack(t, "delivered")
	d := newDriver(t, s.client())
	enter := func() tea.Cmd { // send, without running the request yet
		next, cmd := d.m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
		d.m = next.(Model)
		return cmd
	}
	d.press("1")
	first := enter()
	d.press("esc", "1")
	second := enter()
	d.feed(run(first)...) // answers n-1, for the abandoned send
	d.want("sending…")
	d.wantNot("n-1")
	d.feed(run(second)...)
	d.want("id n-2", "delivered")
	d.wantNot("n-1")
}

func TestRender_FitsTheWindow(t *testing.T) {
	d := newDriver(t, newStack(t, "delivered").client())
	d.feed(tea.WindowSizeMsg{Width: 90, Height: 24})
	lines := strings.Split(d.screen(), "\n")
	if len(lines) > 24 {
		t.Fatalf("%d lines for a 24-line window", len(lines))
	}
}
