package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Metrics is a snapshot of the service's counters from Prometheus. Counters
// are totals since the services started. The quantiles are NaN when nothing
// was delivered in the last 5 minutes.
type Metrics struct {
	QueriedAt   time.Time          `json:"queried_at"`
	Accepted    map[string]float64 `json:"accepted"`  // by channel
	Delivered   map[string]float64 `json:"delivered"` // by channel
	Dead        map[string]float64 `json:"dead"`      // by channel
	Attempts    map[string]float64 `json:"attempts"`  // by result
	ConsumerLag float64            `json:"consumer_lag"`
	E2EP50      float64            `json:"e2e_p50_seconds"`
	E2EP99      float64            `json:"e2e_p99_seconds"`
}

// MarshalJSON writes NaN quantiles as null: JSON has no NaN.
func (m Metrics) MarshalJSON() ([]byte, error) {
	type plain Metrics
	nullable := func(f float64) *float64 {
		if math.IsNaN(f) {
			return nil
		}
		return &f
	}
	return json.Marshal(struct {
		plain
		E2EP50 *float64 `json:"e2e_p50_seconds"`
		E2EP99 *float64 `json:"e2e_p99_seconds"`
	}{plain(m), nullable(m.E2EP50), nullable(m.E2EP99)})
}

// Metrics queries Prometheus for the service's counters.
func (c *Client) Metrics(ctx context.Context) (Metrics, error) {
	m := Metrics{QueriedAt: time.Now()}
	var err error
	byLabel := []struct {
		dst   *map[string]float64
		query string
		label string
	}{
		{&m.Accepted, "sum by (channel) (notif_accepted_total)", "channel"},
		{&m.Delivered, "sum by (channel) (notif_delivered_total)", "channel"},
		{&m.Dead, "sum by (channel) (notif_dead_total)", "channel"},
		{&m.Attempts, "sum by (result) (notif_delivery_attempts_total)", "result"},
	}
	for _, q := range byLabel {
		if *q.dst, err = c.promVector(ctx, q.query, q.label); err != nil {
			return m, err
		}
	}
	scalars := []struct {
		dst    *float64
		query  string
		noData float64 // value when the result is empty
	}{
		{&m.ConsumerLag, "sum(notif_consumer_lag)", 0},
		{&m.E2EP50, "histogram_quantile(0.5, sum by (le) (rate(notif_e2e_delivery_seconds_bucket[5m])))", math.NaN()},
		{&m.E2EP99, "histogram_quantile(0.99, sum by (le) (rate(notif_e2e_delivery_seconds_bucket[5m])))", math.NaN()},
	}
	for _, q := range scalars {
		v, err := c.promVector(ctx, q.query, "")
		if err != nil {
			return m, err
		}
		val, found := v[""]
		if !found {
			val = q.noData
		}
		*q.dst = val
	}
	return m, nil
}

// promVector runs an instant query and returns its samples keyed by the
// value of label ("" for a query without that label). An empty result is an
// empty map.
func (c *Client) promVector(ctx context.Context, query, label string) (map[string]float64, error) {
	u := c.Prometheus + "/api/v1/query?" + url.Values{"query": {query}}.Encode()
	resp, data, err := c.do(ctx, http.MethodGet, u, nil, nil)
	if err != nil {
		return nil, err
	}
	var body struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"` // [unix time, "value"]
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &body); err != nil {
		return nil, fmt.Errorf("prometheus answered HTTP %d with something that is not its API: %w", resp.StatusCode, err)
	}
	if body.Status != "success" {
		return nil, fmt.Errorf("prometheus query %q failed: %s", query, body.Error)
	}
	out := make(map[string]float64, len(body.Data.Result))
	for _, s := range body.Data.Result {
		text, _ := s.Value[1].(string)
		v, err := strconv.ParseFloat(text, 64) // accepts "NaN" and "+Inf"
		if err != nil {
			return nil, fmt.Errorf("prometheus query %q: bad value %q", query, text)
		}
		out[s.Metric[label]] = v
	}
	return out, nil
}
