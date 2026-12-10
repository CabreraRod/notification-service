package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"notification-service/internal/fakereceiver"
)

// Printer writes results for people (Color, aligned lines) or for scripts
// (JSON: stdout carries only JSON; messages go to Err).
type Printer struct {
	Out, Err io.Writer
	Color    bool
	JSON     bool
}

const (
	ansiReset  = "\x1b[0m"
	ansiBold   = "\x1b[1m"
	ansiRed    = "\x1b[31m"
	ansiGreen  = "\x1b[32m"
	ansiYellow = "\x1b[33m"
	ansiDim    = "\x1b[2m"
)

func (p *Printer) paint(code, s string) string {
	if !p.Color {
		return s
	}
	return code + s + ansiReset
}

// status colours a status word: green delivered, red dead, yellow the rest.
func (p *Printer) status(s string) string {
	switch strings.TrimSpace(s) { // s may be padded for alignment
	case "delivered":
		return p.paint(ansiGreen, s)
	case "dead":
		return p.paint(ansiRed, s)
	}
	return p.paint(ansiYellow, s)
}

func (p *Printer) httpCode(code int) string {
	s := "HTTP " + strconv.Itoa(code)
	if code >= 400 {
		return p.paint(ansiRed+ansiBold, s)
	}
	return p.paint(ansiBold, s)
}

func (p *Printer) json(v any) {
	enc := json.NewEncoder(p.Out)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

// Errorf prints a message for a person on Err.
func (p *Printer) Errorf(format string, args ...any) {
	fmt.Fprintf(p.Err, "%s %s\n", p.paint(ansiRed, "error:"), fmt.Sprintf(format, args...))
}

// Infof prints a note for a person: on Out normally, on Err with JSON.
func (p *Printer) Infof(format string, args ...any) {
	w := p.Out
	if p.JSON {
		w = p.Err
	}
	fmt.Fprintf(w, format+"\n", args...)
}

// Send prints the API's answer to a submit.
func (p *Printer) Send(r SendResult) {
	if p.JSON {
		p.json(r)
		return
	}
	var b strings.Builder
	b.WriteString(p.httpCode(r.HTTPStatus))
	if r.Replayed {
		b.WriteString("  " + p.paint(ansiYellow, "replayed"))
	}
	if r.HTTPStatus < 300 {
		fmt.Fprintf(&b, "  key %s  id %s  status %s", r.Key, r.ID, p.status(r.Status))
	} else {
		b.WriteString("  ")
		if r.Field != "" {
			b.WriteString(r.Field + ": ")
		}
		b.WriteString(p.paint(ansiRed, r.Error))
		fmt.Fprintf(&b, "  key %s", r.Key)
	}
	fmt.Fprintln(p.Out, b.String())
}

// Notification prints a notification and every attempt.
func (p *Printer) Notification(n Notification) {
	if p.JSON {
		p.json(n)
		return
	}
	fmt.Fprintf(p.Out, "%s  %s  %s → %s\n", n.ID, p.status(n.Status), n.Channel, n.Recipient)
	fmt.Fprintf(p.Out, "  %s\n", p.paint(ansiDim, "created "+n.CreatedAt.Local().Format(time.DateTime)+
		", updated "+n.UpdatedAt.Local().Format(time.DateTime)))
	if len(n.Attempts) == 0 {
		fmt.Fprintln(p.Out, "  no attempts yet")
	}
	for _, a := range n.Attempts {
		fmt.Fprintf(p.Out, "  %s\n", p.attempt(a))
	}
}

// attempt formats one attempt: "#2 success 200 9ms 21:04:22 [error]".
func (p *Printer) attempt(a Attempt) string {
	code := "-"
	if a.HTTPStatus != nil {
		code = strconv.Itoa(*a.HTTPStatus)
	}
	// Pad before painting: escape codes would throw off the widths.
	result := fmt.Sprintf("%-15s", a.Result) // success, retryable_error, permanent_error
	if a.Result == "success" {
		result = p.paint(ansiGreen, result)
	} else {
		result = p.paint(ansiRed, result)
	}
	s := fmt.Sprintf("#%d %s %-4s %5dms  %s", a.Attempt, result, code, a.DurationMS,
		a.CreatedAt.Local().Format(time.TimeOnly))
	if a.Error != nil && *a.Error != "" {
		s += "  " + p.paint(ansiDim, *a.Error)
	}
	return s
}

// FollowLine prints one step while following: the time, the status and the
// latest attempt. Nothing in JSON mode, where only the final result prints.
func (p *Printer) FollowLine(n Notification) {
	if p.JSON {
		return
	}
	line := fmt.Sprintf("  %s  %s", time.Now().Format(time.TimeOnly), p.status(fmt.Sprintf("%-10s", n.Status)))
	if len(n.Attempts) > 0 {
		line += "  " + p.attempt(n.Attempts[len(n.Attempts)-1])
	}
	fmt.Fprintln(p.Out, line)
}

// BurstProgress prints one progress line of a burst (nothing in JSON mode).
func (p *Printer) BurstProgress(r BurstResult) {
	if p.JSON {
		return
	}
	fmt.Fprintf(p.Out, "  %s  delivered %s/%d  dead %s  in flight %d\n", time.Now().Format(time.TimeOnly),
		p.paint(ansiGreen, strconv.Itoa(r.Delivered)), r.Accepted, p.paint(ansiRed, strconv.Itoa(r.Dead)), r.InFlight)
}

// BurstSummary prints the final counts and whether they match what the mode
// predicts. Notifications still in flight are reported as such, not as lost:
// the wait ended, the pipeline may still finish them.
func (p *Printer) BurstSummary(r BurstResult, expectDead, ok bool) {
	if p.JSON {
		p.json(struct {
			BurstResult
			ExpectDead bool `json:"expect_dead"`
			OK         bool `json:"ok"`
		}{r, expectDead, ok})
		return
	}
	fmt.Fprintf(p.Out, "\n%s\n", r)
	want := "all delivered"
	if expectDead {
		want = "all dead"
	}
	switch {
	case ok:
		fmt.Fprintln(p.Out, p.paint(ansiGreen+ansiBold, "as expected: "+want))
	case r.InFlight > 0:
		fmt.Fprintln(p.Out, p.paint(ansiYellow+ansiBold, fmt.Sprintf("%d not finished when the wait ended (expected %s)", r.InFlight, want)))
	default:
		fmt.Fprintln(p.Out, p.paint(ansiRed+ansiBold, "not as expected: "+want))
	}
}

// Metrics prints a snapshot of the service's counters.
func (p *Printer) Metrics(m Metrics) {
	if p.JSON {
		p.json(m)
		return
	}
	channels := []string{"webhook", "email"}
	fmt.Fprintf(p.Out, "%-10s %10s %10s %10s\n", "", "accepted", "delivered", "dead")
	var ta, td, tx float64
	for _, ch := range channels {
		a, d, x := m.Accepted[ch], m.Delivered[ch], m.Dead[ch]
		ta, td, tx = ta+a, td+d, tx+x
		fmt.Fprintf(p.Out, "%-10s %10s %10s %10s\n", ch, count(a), count(d), count(x))
	}
	fmt.Fprintf(p.Out, "%-10s %10s %10s %10s\n\n", "total", count(ta), count(td), count(tx))

	fmt.Fprintf(p.Out, "attempts   success %s  retryable_error %s  permanent_error %s\n",
		count(m.Attempts["success"]), count(m.Attempts["retryable_error"]), count(m.Attempts["permanent_error"]))
	fmt.Fprintf(p.Out, "consumer lag  %s\n", count(m.ConsumerLag))
	fmt.Fprintf(p.Out, "end to end (last 5 min)  p50 %s  p99 %s\n", seconds(m.E2EP50), seconds(m.E2EP99))
	fmt.Fprintln(p.Out, p.paint(ansiDim, "totals since each service started; they reset on restart · queried "+
		m.QueriedAt.Format(time.TimeOnly)+" · Prometheus scrapes every 5s"))
}

func count(f float64) string { return strconv.FormatFloat(f, 'f', 0, 64) }

// seconds formats a latency; NaN (no data) shows as a dash.
func seconds(s float64) string {
	if math.IsNaN(s) || math.IsInf(s, 0) {
		return "—"
	}
	return time.Duration(s * float64(time.Second)).Round(time.Millisecond).String()
}

// ReceiverStats prints the fake receiver's counters.
func (p *Printer) ReceiverStats(st fakereceiver.Stats) {
	if p.JSON {
		p.json(st)
		return
	}
	dup := strconv.Itoa(st.Duplicates)
	if st.Duplicates > 0 {
		dup = p.paint(ansiYellow, dup)
	}
	fmt.Fprintf(p.Out, "received %d  unique %d  duplicates %s\n", st.Received, st.Unique, dup)
}

// Health prints the API's health endpoints.
func (p *Printer) Health(h Health) {
	if p.JSON {
		p.json(h)
		return
	}
	mark := func(code int) string {
		if code == 200 {
			return p.paint(ansiGreen, strconv.Itoa(code))
		}
		return p.paint(ansiRed, strconv.Itoa(code))
	}
	fmt.Fprintf(p.Out, "healthz %s  readyz %s\n", mark(h.Healthz), mark(h.Readyz))
}
