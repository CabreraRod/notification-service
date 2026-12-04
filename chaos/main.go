// Command chaos checks the no-loss guarantee against the running compose stack.
//
// It sends notifications at a steady rate while it kills and restarts the
// worker, the relay, Postgres and Redpanda. Afterwards it waits until every
// accepted notification is delivered or dead. A notification that is neither
// when time runs out is lost, and the run fails.
//
//	docker compose up -d --build
//	go run ./chaos -duration 3m -rate 50 -hardware "<cpu, ram>"
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"time"
)

type options struct {
	api, receiver, apiKey, hardware, out string
	duration, settle                     time.Duration
	rate                                 int
}

// Report is written to -out as JSON.
type Report struct {
	Summary
	StartedAt            time.Time         `json:"started_at"`
	LoadDuration         string            `json:"load_duration"`
	RatePerSecond        int               `json:"rate_per_second"`
	Scheduled            int               `json:"requests_scheduled"`
	Sent                 int               `json:"requests_sent"`
	Rejected             Rejections        `json:"rejected"`
	Faults               []string          `json:"faults"`
	DrainSeconds         float64           `json:"seconds_to_drain_after_load"`
	ReceiverReceived     int               `json:"receiver_acknowledged"`
	ReceiverUnique       int               `json:"receiver_unique"`
	ReceiverDuplicates   int               `json:"receiver_duplicates"`
	Host                 map[string]string `json:"host"`
	UnexpectedStatusesBy map[string]int    `json:"unexpected_by_final_status,omitempty"`
}

func main() {
	var o options
	flag.StringVar(&o.api, "api", "http://localhost:8080", "API base URL")
	flag.StringVar(&o.receiver, "receiver", "http://localhost:8090", "fakereceiver base URL (from this host)")
	flag.StringVar(&o.apiKey, "key", "dev-api-key", "API key")
	flag.DurationVar(&o.duration, "duration", 3*time.Minute, "how long to send load (faults are spread across it)")
	flag.IntVar(&o.rate, "rate", 50, "notifications per second")
	flag.DurationVar(&o.settle, "settle", 5*time.Minute, "how long to wait for every notification to finish after load stops")
	flag.StringVar(&o.hardware, "hardware", "", "free-text hardware description for the report (CPU model, RAM)")
	flag.StringVar(&o.out, "out", "chaos/last-run.json", "report file")
	flag.Parse()

	report, err := run(o)
	if err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		os.Exit(2)
	}
	out, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(out))
	if err := os.WriteFile(o.out, append(out, '\n'), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "chaos: write report:", err)
	}
	if report.Lost > 0 {
		fmt.Fprintf(os.Stderr, "FAIL: %d accepted notifications were lost\n", report.Lost)
		os.Exit(1)
	}
	fmt.Fprintln(os.Stderr, "PASS: every accepted notification reached delivered or dead")
}

func run(o options) (*Report, error) {
	client := &http.Client{Timeout: 10 * time.Second}
	if err := post(client, o.receiver+"/reset", nil, nil); err != nil {
		return nil, fmt.Errorf("reset fakereceiver: %w", err)
	}
	report := &Report{StartedAt: time.Now().UTC(), LoadDuration: o.duration.String(), RatePerSecond: o.rate, Host: host(o.hardware)}
	runID := fmt.Sprintf("%d", time.Now().Unix())

	var (
		mu         sync.Mutex
		sent       = map[string]Expect{}
		rejections Rejections
		sentCount  int
		wg         sync.WaitGroup
	)
	loadStart := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), o.duration)
	defer cancel()

	// Faults run on their own goroutine while the load loop below sends.
	faultsDone := make(chan []string)
	go func() { faultsDone <- injectFaults(ctx, Schedule(o.duration)) }()

	ticker := time.NewTicker(time.Second / time.Duration(o.rate))
	defer ticker.Stop()
	limit := make(chan struct{}, 64) // at most 64 requests in flight
	for n := 0; ; n++ {
		select {
		case <-ctx.Done():
			goto drain
		case <-ticker.C:
		}
		sentCount++
		mode, expect := pickMode()
		key := fmt.Sprintf("chaos-%s-%d", runID, n)
		limit <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-limit }()
			id, err := create(client, o, key, mode)
			if err != nil {
				// Not part of the accepted set. Recorded with time and cause so the
				// report shows whether rejections line up with the faults.
				mu.Lock()
				rejections.Add(time.Now(), loadStart, err)
				mu.Unlock()
				return
			}
			mu.Lock()
			sent[id] = expect
			mu.Unlock()
		}()
	}

drain:
	wg.Wait()
	report.Faults = <-faultsDone
	report.Rejected = rejections
	report.Sent = sentCount
	report.Scheduled = int(o.duration.Seconds()) * o.rate
	fmt.Fprintf(os.Stderr, "load done: %d sent of %d scheduled, %d accepted, %d rejected; waiting up to %v for all to finish\n",
		sentCount, report.Scheduled, len(sent), rejections.Count, o.settle)

	loadEnd := time.Now()
	final := waitForTerminal(client, o, sent, o.settle)
	report.DrainSeconds = time.Since(loadEnd).Seconds()
	report.Summary = Summarize(sent, final)

	report.UnexpectedStatusesBy = map[string]int{}
	for id, want := range sent {
		if got := final[id]; (got == "delivered" || got == "dead") && Expect(got) != want {
			report.UnexpectedStatusesBy[got]++
		}
	}

	var stats struct{ Received, Unique, Duplicates int }
	if err := get(client, o.receiver+"/stats", "", &stats); err == nil {
		report.ReceiverReceived, report.ReceiverUnique, report.ReceiverDuplicates = stats.Received, stats.Unique, stats.Duplicates
	}
	return report, nil
}

// pickMode chooses the fakereceiver behaviour: 90% succeed, 8% fail once
// then succeed (exercises the 10s retry tier), 2% fail permanently.
func pickMode() (string, Expect) {
	switch p := rand.Float64(); {
	case p < 0.02:
		return "mode=400", ExpectDead
	case p < 0.10:
		return "mode=fail_first&n=1", ExpectDelivered
	default:
		return "mode=ok", ExpectDelivered
	}
}

func create(client *http.Client, o options, key, mode string) (string, error) {
	body, _ := json.Marshal(map[string]any{
		"channel":   "webhook",
		"recipient": "http://fakereceiver:8090/hook?" + mode,
		"payload":   map[string]any{"source": "chaos"},
	})
	req, _ := http.NewRequest(http.MethodPost, o.api+"/v1/notifications", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+o.apiKey)
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return "", fmt.Errorf("status %d", resp.StatusCode)
	}
	var out struct{ ID string }
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || out.ID == "" {
		return "", fmt.Errorf("bad response: %w", err)
	}
	return out.ID, nil
}

// waitForTerminal polls every still-pending notification until all are
// delivered or dead, or until timeout. It returns the last status seen.
func waitForTerminal(client *http.Client, o options, sent map[string]Expect, timeout time.Duration) map[string]string {
	final := map[string]string{}
	pending := make([]string, 0, len(sent))
	for id := range sent {
		pending = append(pending, id)
	}
	deadline := time.Now().Add(timeout)
	for len(pending) > 0 && time.Now().Before(deadline) {
		var still []string
		for _, id := range pending {
			var n struct{ Status string }
			if err := get(client, o.api+"/v1/notifications/"+id, o.apiKey, &n); err != nil {
				still = append(still, id)
				continue
			}
			final[id] = n.Status
			if n.Status != "delivered" && n.Status != "dead" {
				still = append(still, id)
			}
		}
		pending = still
		if len(pending) > 0 {
			fmt.Fprintf(os.Stderr, "  %d still in flight\n", len(pending))
			time.Sleep(2 * time.Second)
		}
	}
	return final
}

func injectFaults(ctx context.Context, faults []Fault) []string {
	start := time.Now()
	var log []string
	for _, f := range faults {
		select {
		case <-ctx.Done():
			return log
		case <-time.After(time.Until(start.Add(f.At))):
		}
		entry := fmt.Sprintf("t+%s %s", time.Since(start).Round(time.Second), f.Name)
		for _, args := range f.Args {
			cmd := exec.Command("docker", append([]string{"compose"}, args...)...)
			if out, err := cmd.CombinedOutput(); err != nil {
				entry += fmt.Sprintf(" (docker compose %s failed: %v: %s)", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
			}
		}
		fmt.Fprintln(os.Stderr, "fault:", entry)
		log = append(log, entry)
	}
	return log
}

func host(hardware string) map[string]string {
	h := map[string]string{"os": runtime.GOOS + "/" + runtime.GOARCH, "host_cpus": fmt.Sprint(runtime.NumCPU())}
	if hardware != "" {
		h["hardware"] = hardware
	}
	if out, err := exec.Command("docker", "info", "--format", "{{.NCPU}} cpus, {{.MemTotal}} bytes").Output(); err == nil {
		h["docker_resources"] = strings.TrimSpace(string(out))
	}
	return h
}

func get(client *http.Client, url, apiKey string, v any) error {
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %d", url, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

func post(client *http.Client, url string, body io.Reader, v any) error {
	resp, err := client.Post(url, "application/json", body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("POST %s: %d", url, resp.StatusCode)
	}
	if v != nil {
		return json.NewDecoder(resp.Body).Decode(v)
	}
	return nil
}
