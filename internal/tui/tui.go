// Package tui is notifyctl's full-screen mode: a menu on the left, the chosen
// tool on the right, and the stack's health and counters always in view. It
// drives the same internal/cli client as notifyctl's commands.
package tui

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"notification-service/internal/cli"
	"notification-service/internal/fakereceiver"
)

// Config is what the screen needs to reach the stack.
type Config struct {
	Client *cli.Client
	// WorkerReceiver is the fake receiver as the worker sees it, e.g.
	// http://fakereceiver:8090; webhooks are addressed to it.
	WorkerReceiver string
}

// Run shows the screen on in/out until the user quits or ctx ends.
func Run(ctx context.Context, cfg Config, in io.Reader, out io.Writer) error {
	p := tea.NewProgram(New(ctx, cfg), tea.WithContext(ctx), tea.WithInput(in), tea.WithOutput(out))
	_, err := p.Run()
	return err
}

// Refresh and poll intervals. Prometheus scrapes every 5s, so the counters
// cannot move faster than that.
const (
	refreshEvery = 5 * time.Second
	pollEvery    = time.Second
	burstWorkers = 20
)

type section int

const (
	secWebhook section = iota
	secEmail
	secLookup
	secBurst
	secMetrics
	secReceiver
)

var menu = []struct{ title, hint string }{
	secWebhook:  {"Send a webhook", "Pick how the fake receiver answers, then watch the notification through its retries."},
	secEmail:    {"Send an email", "It lands in Mailpit: http://localhost:8025"},
	secLookup:   {"Look up a notification", "Its status and every attempt, refreshed until it is delivered or dead."},
	secBurst:    {"Burst", "Send many at once and check that none got lost."},
	secMetrics:  {"Metrics", "What Prometheus collected. Refreshed every 5s; Grafana: http://localhost:3000"},
	secReceiver: {"Fake receiver", "What it acknowledged. Duplicates are allowed (at-least-once), losses are not."},
}

// modeHints explain the fake receiver's modes, in the order of cli.Modes.
var modeHints = map[string]string{
	"ok":         "answers 200: delivered on the first try",
	"fail_first": "500 once, then 200: one retry about 10s later",
	"400":        "permanent error: dead at once, no retry",
	"500":        "500 every time: retried for about 11 min, then dead",
	"timeout":    "never answers: retried for about 11 min, then dead",
}

// Model is the whole screen. Results of requests come back as messages; each
// carries the op it belongs to, and results of an op the user has left are
// dropped.
type Model struct {
	ctx context.Context
	cfg Config

	width, height int
	cursor        section
	inPanel       bool // keys go to the panel rather than the menu

	// Refreshed every refreshEvery, shown in the header and footer and by the
	// metrics and receiver panels.
	health      *cli.Health
	healthErr   error
	metrics     *cli.Metrics
	metricsErr  error
	receiver    *fakereceiver.Stats
	receiverErr error
	notice      string // one-line result of the last receiver action

	op     int                // the running operation; bumped to abandon it
	cancel context.CancelFunc // stops a running burst
	lastID string             // the last notification sent or looked up
	mode   int                // webhook: index into cli.Modes
	email  form
	lookup textinput.Model
	count  textinput.Model // burst size
	bMode  int             // burst: index into cli.Modes
	track  *tracker        // the notification being sent or followed
	burst  *burstRun

	// after delivers msg after d. Tests replace it to skip the waiting.
	after func(d time.Duration, msg tea.Msg) tea.Cmd
}

// tracker is one notification being sent and followed.
type tracker struct {
	sent    *cli.SendResult
	n       *cli.Notification
	log     []string // one line per change seen
	err     error    // why following stopped, or the last failed read
	done    bool
	changes int
}

type burstRun struct {
	n          int
	mode       string
	expectDead bool
	r          cli.BurstResult
	err        error
	done       bool
}

type form struct {
	fields []textinput.Model
	focus  int
}

// Messages.
type (
	refreshMsg struct{}
	healthMsg  struct {
		h   cli.Health
		err error
	}
	metricsMsg struct {
		m   cli.Metrics
		err error
	}
	receiverMsg struct {
		st  fakereceiver.Stats
		err error
	}
	resetMsg struct{ err error }
	sentMsg  struct {
		op  int
		res cli.SendResult
		err error
	}
	pollMsg  struct{ op int }
	notifMsg struct {
		op  int
		n   cli.Notification
		err error
	}
	burstMsg struct {
		op   int
		r    cli.BurstResult
		err  error
		done bool
		ch   <-chan burstMsg
	}
)

// New returns the screen in its starting state.
func New(ctx context.Context, cfg Config) Model {
	m := Model{ctx: ctx, cfg: cfg, width: 100, height: 30,
		after: func(d time.Duration, msg tea.Msg) tea.Cmd {
			return tea.Tick(d, func(time.Time) tea.Msg { return msg })
		}}
	m.email = form{fields: []textinput.Model{
		newInput("to", "user@example.com"),
		newInput("subject", "Hello from notifyctl"),
		newInput("body", "Sent by notifyctl."),
	}}
	m.lookup = newInput("id", "")
	m.count = newInput("how many", "100")
	return m
}

func newInput(placeholder, value string) textinput.Model {
	ti := textinput.New()
	ti.Prompt = ""
	ti.Placeholder = placeholder
	ti.SetValue(value)
	ti.CharLimit = 200
	s := ti.Styles()
	s.Cursor.Blink = false
	ti.SetStyles(s)
	return ti
}

// Init starts the refresh loop.
func (m Model) Init() tea.Cmd { return func() tea.Msg { return refreshMsg{} } }

// Update handles one message.
func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
		return m, nil
	case tea.KeyPressMsg:
		return m.key(msg)
	case refreshMsg:
		return m, tea.Batch(m.fetchHealth(), m.fetchMetrics(), m.fetchReceiver(), m.after(refreshEvery, refreshMsg{}))
	case healthMsg:
		m.healthErr = msg.err
		if msg.err == nil {
			m.health = &msg.h
		}
	case metricsMsg:
		m.metricsErr = msg.err
		if msg.err == nil {
			m.metrics = &msg.m
		}
	case receiverMsg:
		m.receiverErr = msg.err
		if msg.err == nil {
			m.receiver = &msg.st
		}
	case resetMsg:
		if msg.err != nil {
			m.notice = "reset failed: " + msg.err.Error()
			return m, nil
		}
		m.notice = "counters cleared at " + time.Now().Format(time.TimeOnly)
		return m, m.fetchReceiver()
	case sentMsg:
		return m.sent(msg)
	case pollMsg:
		if msg.op != m.op || m.track == nil || m.track.n == nil {
			return m, nil
		}
		return m, m.get(m.op, m.track.n.ID)
	case notifMsg:
		return m.notif(msg)
	case burstMsg:
		return m.burstUpdate(msg)
	}
	return m, nil
}

func (m Model) key(k tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if k.String() == "ctrl+c" {
		m.stop()
		return m, tea.Quit
	}
	if !m.inPanel {
		switch k.String() {
		case "q":
			return m, tea.Quit
		case "up", "k":
			m.cursor = (m.cursor + section(len(menu)) - 1) % section(len(menu))
		case "down", "j":
			m.cursor = (m.cursor + 1) % section(len(menu))
		case "enter", "right", "l":
			return m.open(m.cursor)
		default:
			if n, err := strconv.Atoi(k.String()); err == nil && n >= 1 && n <= len(menu) {
				return m.open(section(n - 1))
			}
		}
		return m, nil
	}
	if k.String() == "esc" {
		m.stop()
		m.inPanel = false
		return m, nil
	}
	switch m.cursor {
	case secWebhook:
		return m.webhookKey(k)
	case secEmail:
		return m.emailKey(k)
	case secLookup:
		return m.lookupKey(k)
	case secBurst:
		return m.burstKey(k)
	case secMetrics:
		if k.String() == "r" {
			return m, m.fetchMetrics()
		}
	case secReceiver:
		switch k.String() {
		case "r":
			return m, m.resetReceiver()
		case "u":
			return m, m.fetchReceiver()
		}
	}
	return m, nil
}

// open moves into a section's panel, fresh.
func (m Model) open(s section) (tea.Model, tea.Cmd) {
	m.stop()
	m.cursor, m.inPanel = s, true
	m.track, m.burst, m.notice = nil, nil, ""
	switch s {
	case secEmail:
		m.email.focus = 0
		return m, m.focusOnly(&m.email.fields, 0)
	case secLookup:
		m.lookup.SetValue(m.lastID)
		m.lookup.CursorEnd()
		return m, m.lookup.Focus()
	case secBurst:
		return m, m.count.Focus()
	case secMetrics:
		return m, m.fetchMetrics()
	case secReceiver:
		return m, m.fetchReceiver()
	}
	return m, nil
}

// stop abandons the running operation: its late results are dropped and a
// running burst is cancelled.
func (m *Model) stop() {
	m.op++
	if m.cancel != nil {
		m.cancel()
		m.cancel = nil
	}
}

func (m Model) focusOnly(fields *[]textinput.Model, i int) tea.Cmd {
	for j := range *fields {
		(*fields)[j].Blur()
	}
	return (*fields)[i].Focus()
}

// --- webhook ---

func (m Model) webhookKey(k tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if m.track != nil {
		if m.track.done && k.String() == "enter" {
			m.track = nil // choose again
		}
		return m, nil
	}
	switch k.String() {
	case "up", "k":
		m.mode = (m.mode + len(cli.Modes) - 1) % len(cli.Modes)
	case "down", "j":
		m.mode = (m.mode + 1) % len(cli.Modes)
	case "enter":
		u, err := cli.ModeURL(m.cfg.WorkerReceiver, cli.Modes[m.mode], 1)
		if err != nil {
			m.track = &tracker{err: err, done: true}
			return m, nil
		}
		payload := fmt.Sprintf(`{"sent_by":"notifyctl","at":%q}`, time.Now().UTC().Format(time.RFC3339))
		return m.send(cli.SendRequest{Channel: "webhook", Recipient: u, Payload: []byte(payload)})
	}
	return m, nil
}

// --- email ---

func (m Model) emailKey(k tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if m.track != nil {
		if m.track.done && k.String() == "enter" {
			m.track = nil
			return m, m.focusOnly(&m.email.fields, m.email.focus)
		}
		return m, nil
	}
	f := &m.email
	switch k.String() {
	case "tab", "down":
		f.focus = (f.focus + 1) % len(f.fields)
		return m, m.focusOnly(&f.fields, f.focus)
	case "shift+tab", "up":
		f.focus = (f.focus + len(f.fields) - 1) % len(f.fields)
		return m, m.focusOnly(&f.fields, f.focus)
	case "enter":
		to := strings.TrimSpace(f.fields[0].Value())
		if to == "" {
			m.notice = "give an address"
			return m, nil
		}
		m.notice = ""
		payload := fmt.Sprintf(`{"subject":%q,"body":%q}`, f.fields[1].Value(), f.fields[2].Value())
		return m.send(cli.SendRequest{Channel: "email", Recipient: to, Payload: []byte(payload)})
	}
	var cmd tea.Cmd
	f.fields[f.focus], cmd = f.fields[f.focus].Update(k)
	return m, cmd
}

// --- look up ---

func (m Model) lookupKey(k tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if m.track != nil {
		if k.String() == "enter" { // look up another
			m.stop()
			m.track = nil
			return m, m.lookup.Focus()
		}
		return m, nil
	}
	if k.String() == "enter" {
		id := strings.TrimSpace(m.lookup.Value())
		if id == "" {
			return m, nil
		}
		m.stop()
		m.lastID = id
		m.track = &tracker{n: &cli.Notification{ID: id}}
		m.lookup.Blur()
		return m, m.get(m.op, id)
	}
	var cmd tea.Cmd
	m.lookup, cmd = m.lookup.Update(k)
	return m, cmd
}

// --- sending and following ---

func (m Model) send(req cli.SendRequest) (tea.Model, tea.Cmd) {
	m.stop()
	m.track = &tracker{}
	op, c, ctx := m.op, m.cfg.Client, m.ctx
	return m, func() tea.Msg {
		res, err := c.Send(ctx, cli.NewKey("notifyctl"), req)
		return sentMsg{op: op, res: res, err: err}
	}
}

func (m Model) sent(msg sentMsg) (tea.Model, tea.Cmd) {
	if msg.op != m.op || m.track == nil {
		return m, nil
	}
	t := *m.track
	m.track = &t
	if msg.err != nil {
		t.err, t.done = msg.err, true
		return m, nil
	}
	t.sent = &msg.res
	if msg.res.HTTPStatus >= 300 || msg.res.ID == "" {
		t.done = true
		return m, nil
	}
	m.lastID = msg.res.ID
	t.n = &cli.Notification{ID: msg.res.ID, Status: msg.res.Status}
	return m, m.get(m.op, msg.res.ID)
}

func (m Model) get(op int, id string) tea.Cmd {
	c, ctx := m.cfg.Client, m.ctx
	return func() tea.Msg {
		n, err := c.Get(ctx, id)
		return notifMsg{op: op, n: n, err: err}
	}
}

func (m Model) notif(msg notifMsg) (tea.Model, tea.Cmd) {
	if msg.op != m.op || m.track == nil {
		return m, nil
	}
	t := *m.track
	m.track = &t
	var unreachable *cli.UnreachableError
	switch {
	case msg.err == nil:
		prev := t.n
		t.err = nil
		if prev == nil || t.changes == 0 || prev.Status != msg.n.Status || prev.AttemptCount != msg.n.AttemptCount {
			var b bytes.Buffer
			printer(&b).FollowLine(msg.n)
			t.log = append(t.log, strings.TrimRight(b.String(), "\n"))
			t.changes++
		}
		n := msg.n
		t.n = &n
		if cli.IsTerminal(n.Status) {
			t.done = true
			return m, nil
		}
	case errors.As(msg.err, &unreachable):
		t.err = msg.err // keep trying: the API may be restarting
	default:
		t.err, t.done = msg.err, true
		return m, nil
	}
	return m, m.after(pollEvery, pollMsg{op: m.op})
}

// --- burst ---

func (m Model) burstKey(k tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if m.burst != nil {
		if m.burst.done && k.String() == "enter" {
			m.burst = nil
			return m, m.count.Focus()
		}
		return m, nil
	}
	switch k.String() {
	case "left", "h":
		m.bMode = (m.bMode + len(cli.Modes) - 1) % len(cli.Modes)
		return m, nil
	case "right", "l":
		m.bMode = (m.bMode + 1) % len(cli.Modes)
		return m, nil
	case "enter":
		n, err := strconv.Atoi(strings.TrimSpace(m.count.Value()))
		if err != nil || n < 1 || n > 10000 {
			m.notice = "give a number from 1 to 10000"
			return m, nil
		}
		m.notice = ""
		return m.startBurst(n, cli.Modes[m.bMode])
	}
	if s := k.String(); len(s) == 1 && (s[0] < '0' || s[0] > '9') {
		return m, nil // digits only
	}
	var cmd tea.Cmd
	m.count, cmd = m.count.Update(k)
	return m, cmd
}

func (m Model) startBurst(n int, mode string) (tea.Model, tea.Cmd) {
	u, err := cli.ModeURL(m.cfg.WorkerReceiver, mode, 1)
	if err != nil {
		m.notice = err.Error()
		return m, nil
	}
	m.stop()
	ctx, cancel := context.WithCancel(m.ctx)
	m.cancel = cancel
	m.count.Blur()
	m.burst = &burstRun{n: n, mode: mode, expectDead: cli.ExpectDead(mode, 1)}
	op, c := m.op, m.cfg.Client
	ch := make(chan burstMsg, 8)
	go func() {
		defer close(ch)
		r, err := cli.Burst(ctx, c, n, burstWorkers, u, pollEvery, func(r cli.BurstResult) {
			select { // progress may be dropped; the final result never is
			case ch <- burstMsg{op: op, r: r}:
			default:
			}
		})
		ch <- burstMsg{op: op, r: r, err: err, done: true}
	}()
	return m, listen(ch)
}

func listen(ch <-chan burstMsg) tea.Cmd {
	return func() tea.Msg {
		msg, ok := <-ch
		if !ok {
			return nil
		}
		msg.ch = ch
		return msg
	}
}

func (m Model) burstUpdate(msg burstMsg) (tea.Model, tea.Cmd) {
	var next tea.Cmd
	if !msg.done {
		next = listen(msg.ch) // drain even an abandoned burst, so it can finish
	}
	if msg.op != m.op || m.burst == nil {
		return m, next
	}
	b := *m.burst
	m.burst = &b
	b.r = msg.r
	if msg.done {
		b.done, b.err = true, msg.err
		if m.cancel != nil {
			m.cancel()
			m.cancel = nil
		}
	}
	return m, next
}

// --- refresh ---

func (m Model) fetchHealth() tea.Cmd {
	c, ctx := m.cfg.Client, m.ctx
	return func() tea.Msg {
		h, err := c.Health(ctx)
		return healthMsg{h, err}
	}
}

func (m Model) fetchMetrics() tea.Cmd {
	c, ctx := m.cfg.Client, m.ctx
	return func() tea.Msg {
		mt, err := c.Metrics(ctx)
		return metricsMsg{mt, err}
	}
}

func (m Model) fetchReceiver() tea.Cmd {
	c, ctx := m.cfg.Client, m.ctx
	return func() tea.Msg {
		st, err := c.ReceiverStats(ctx)
		return receiverMsg{st, err}
	}
}

func (m Model) resetReceiver() tea.Cmd {
	c, ctx := m.cfg.Client, m.ctx
	return func() tea.Msg { return resetMsg{c.ReceiverReset(ctx)} }
}

// --- view ---

var (
	accent   = lipgloss.Color("#7C6CF2")
	dim      = lipgloss.NewStyle().Foreground(lipgloss.Color("#8A8F98"))
	bold     = lipgloss.NewStyle().Bold(true)
	good     = lipgloss.NewStyle().Foreground(lipgloss.Color("#3FB950"))
	bad      = lipgloss.NewStyle().Foreground(lipgloss.Color("#F85149"))
	warn     = lipgloss.NewStyle().Foreground(lipgloss.Color("#D29922"))
	title    = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#FFFFFF")).Background(accent).Padding(0, 1)
	selected = lipgloss.NewStyle().Bold(true).Foreground(accent)
	box      = lipgloss.NewStyle().Border(lipgloss.RoundedBorder()).BorderForeground(lipgloss.Color("#3B3F46")).Padding(0, 1)
	boxFocus = box.BorderForeground(accent)
)

const menuWidth = 32

// View draws the screen.
func (m Model) View() tea.View {
	v := tea.NewView(m.Render())
	v.AltScreen = true
	v.WindowTitle = "notifyctl"
	return v
}

// Render is the screen as text, for View and for tests.
func (m Model) Render() string {
	header := lipgloss.JoinHorizontal(lipgloss.Center, title.Render("notifyctl"), "  ", m.statusLine())

	menuBox, panelBox := box, boxFocus
	if !m.inPanel {
		menuBox, panelBox = boxFocus, box
	}
	bodyHeight := max(m.height-6, 10)
	panelWidth := max(m.width-menuWidth-4, 30)
	left := menuBox.Width(menuWidth).Height(bodyHeight).Render(m.menuView())
	right := panelBox.Width(panelWidth).Height(bodyHeight).Render(m.clip(m.panelView(), bodyHeight-2))

	return lipgloss.JoinVertical(lipgloss.Left, header,
		lipgloss.JoinHorizontal(lipgloss.Top, left, right),
		" "+m.countersLine(), " "+dim.Render(m.help()))
}

func (m Model) clip(s string, lines int) string {
	all := strings.Split(s, "\n")
	if len(all) > lines && lines > 0 {
		all = append(all[:lines-1], dim.Render(fmt.Sprintf("… %d more lines", len(all)-lines+1)))
	}
	return strings.Join(all, "\n")
}

func (m Model) statusLine() string {
	dot := func(name string, ok bool, known bool) string {
		switch {
		case !known:
			return dim.Render("○ " + name)
		case ok:
			return good.Render("● ") + name
		}
		return bad.Render("● ") + name + bad.Render(" down")
	}
	api := m.health != nil && m.health.Healthz == 200 && m.health.Readyz == 200
	return strings.Join([]string{
		dot("API "+m.cfg.Client.API, api && m.healthErr == nil, m.health != nil || m.healthErr != nil),
		dot("receiver", m.receiverErr == nil, m.receiver != nil || m.receiverErr != nil),
		dot("Prometheus", m.metricsErr == nil, m.metrics != nil || m.metricsErr != nil),
	}, "   ")
}

func (m Model) menuView() string {
	var b strings.Builder
	for i, it := range menu {
		line := fmt.Sprintf("%d  %s", i+1, it.title)
		if section(i) == m.cursor {
			b.WriteString(selected.Render("▸ " + line))
		} else {
			b.WriteString("  " + line)
		}
		b.WriteString("\n")
	}
	return strings.TrimRight(b.String(), "\n")
}

func (m Model) countersLine() string {
	if m.metrics == nil {
		if m.metricsErr != nil {
			return bad.Render("metrics unavailable: ") + dim.Render(m.metricsErr.Error())
		}
		return dim.Render("metrics: waiting for Prometheus…")
	}
	sum := func(v map[string]float64) string {
		var t float64
		for _, x := range v {
			t += x
		}
		return strconv.FormatFloat(t, 'f', 0, 64)
	}
	mt := m.metrics
	return fmt.Sprintf("accepted %s  ·  delivered %s  ·  dead %s  ·  consumer lag %s  ·  p50 %s  p99 %s",
		bold.Render(sum(mt.Accepted)), good.Render(sum(mt.Delivered)), bad.Render(sum(mt.Dead)),
		strconv.FormatFloat(mt.ConsumerLag, 'f', 0, 64), latency(mt.E2EP50), latency(mt.E2EP99))
}

func latency(s float64) string {
	if s != s || s > 1e9 || s < 0 { // NaN, Inf: no data
		return "—"
	}
	return time.Duration(s * float64(time.Second)).Round(time.Millisecond).String()
}

func (m Model) help() string {
	if !m.inPanel {
		return "↑/↓ move · enter open · 1-6 jump · q quit"
	}
	keys := map[section]string{
		secWebhook:  "↑/↓ mode · enter send",
		secEmail:    "tab next field · enter send",
		secLookup:   "enter look up",
		secBurst:    "←/→ mode · enter start",
		secMetrics:  "r refresh now",
		secReceiver: "r reset counters · u refresh now",
	}[m.cursor]
	if (m.track != nil && m.track.done) || (m.burst != nil && m.burst.done) {
		keys = "enter again"
	}
	return keys + " · esc back to menu · ctrl+c quit"
}

func (m Model) panelView() string {
	it := menu[m.cursor]
	head := bold.Render(it.title) + "\n" + dim.Render(it.hint) + "\n\n"
	switch m.cursor {
	case secWebhook:
		if m.track != nil {
			return head + m.trackView()
		}
		var b strings.Builder
		b.WriteString("How should the fake receiver answer?\n\n")
		for i, mode := range cli.Modes {
			line := fmt.Sprintf("%-11s %s", mode, dim.Render(modeHints[mode]))
			if i == m.mode {
				b.WriteString(selected.Render("▸ ") + selected.Render(fmt.Sprintf("%-11s", mode)) + " " + dim.Render(modeHints[mode]) + "\n")
			} else {
				b.WriteString("  " + line + "\n")
			}
		}
		return head + b.String()
	case secEmail:
		if m.track != nil {
			return head + m.trackView()
		}
		var b strings.Builder
		for i, label := range []string{"To", "Subject", "Body"} {
			mark := "  "
			if i == m.email.focus {
				mark = selected.Render("▸ ")
			}
			fmt.Fprintf(&b, "%s%-8s %s\n", mark, label, m.email.fields[i].View())
		}
		if m.notice != "" {
			b.WriteString("\n" + bad.Render(m.notice))
		}
		return head + b.String()
	case secLookup:
		if m.track != nil {
			return head + m.trackView()
		}
		return head + "Notification id: " + m.lookup.View() + "\n\n" +
			dim.Render("Starts with the last one you sent.")
	case secBurst:
		return head + m.burstView()
	case secMetrics:
		switch {
		case m.metrics != nil:
			var b bytes.Buffer
			printer(&b).Metrics(*m.metrics)
			return head + b.String()
		case m.metricsErr != nil:
			return head + bad.Render(m.metricsErr.Error())
		}
		return head + dim.Render("loading…")
	case secReceiver:
		var b bytes.Buffer
		switch {
		case m.receiverErr != nil:
			b.WriteString(bad.Render(m.receiverErr.Error()) + "\n")
		case m.receiver != nil:
			printer(&b).ReceiverStats(*m.receiver)
		default:
			b.WriteString(dim.Render("loading…") + "\n")
		}
		if m.notice != "" {
			b.WriteString("\n" + m.notice + "\n")
		}
		return head + b.String()
	}
	return head
}

func (m Model) trackView() string {
	t := m.track
	var b bytes.Buffer
	p := printer(&b)
	if t.sent != nil {
		p.Send(*t.sent)
	} else if t.err == nil && t.n == nil {
		b.WriteString(dim.Render("sending…") + "\n")
	}
	if len(t.log) > 0 {
		b.WriteString("\n")
		for _, l := range t.log {
			b.WriteString(l + "\n")
		}
	}
	if t.done && t.n != nil && cli.IsTerminal(t.n.Status) {
		b.WriteString("\n")
		p.Notification(*t.n)
	}
	switch {
	case t.err != nil && t.done:
		b.WriteString("\n" + bad.Render("error: "+t.err.Error()) + "\n")
	case t.err != nil:
		b.WriteString("\n" + warn.Render("retrying: "+t.err.Error()) + "\n")
	case !t.done && t.n != nil:
		b.WriteString("\n" + dim.Render("following… esc stops watching (the notification carries on)") + "\n")
	}
	return b.String()
}

func (m Model) burstView() string {
	var b strings.Builder
	if m.burst == nil {
		fmt.Fprintf(&b, "How many:  %s\n", m.count.View())
		b.WriteString("Mode:      ")
		for i, mode := range cli.Modes {
			if i == m.bMode {
				b.WriteString(selected.Render("["+mode+"]") + " ")
			} else {
				b.WriteString(dim.Render(mode) + " ")
			}
		}
		b.WriteString("\n           " + dim.Render(modeHints[cli.Modes[m.bMode]]) + "\n")
		if m.notice != "" {
			b.WriteString("\n" + bad.Render(m.notice) + "\n")
		}
		return b.String()
	}
	br := m.burst
	fmt.Fprintf(&b, "%d webhooks, mode %s\n\n", br.n, br.mode)
	b.WriteString(bar(br.r, br.n, 40) + "\n")
	fmt.Fprintf(&b, "%s delivered  %s dead  %d in flight  %d rejected\n",
		good.Render(strconv.Itoa(br.r.Delivered)), bad.Render(strconv.Itoa(br.r.Dead)), br.r.InFlight, br.r.Rejected)
	if !br.done {
		b.WriteString("\n" + dim.Render("waiting until each one is delivered or dead… esc stops waiting") + "\n")
		return b.String()
	}
	var out bytes.Buffer
	ok := br.err == nil && cli.BurstOK(br.r, br.expectDead)
	printer(&out).BurstSummary(br.r, br.expectDead, ok)
	b.WriteString(out.String())
	if br.r.FirstErr != nil {
		b.WriteString(bad.Render("first rejection: "+br.r.FirstErr.Error()) + "\n")
	}
	return b.String()
}

// bar draws delivered, dead and in-flight as one line of width cells.
func bar(r cli.BurstResult, n, width int) string {
	if n <= 0 {
		return ""
	}
	cells := func(k int) int { return k * width / n }
	d, x := cells(r.Delivered), cells(r.Dead)
	rest := max(width-d-x, 0)
	return good.Render(strings.Repeat("█", d)) + bad.Render(strings.Repeat("█", x)) + dim.Render(strings.Repeat("░", rest))
}

func printer(w io.Writer) *cli.Printer { return &cli.Printer{Out: w, Err: w, Color: true} }
