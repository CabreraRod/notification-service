package outbox

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// LagCollector reports outbox lag on every scrape: how many rows are waiting
// for the relay and how old the oldest one is. A growing age means the relay
// is down or cannot reach Kafka; nothing else in the system shows that.
type LagCollector struct {
	pool      *pgxpool.Pool
	count     *prometheus.Desc
	oldestAge *prometheus.Desc
}

// NewLagCollector returns a collector querying pool.
func NewLagCollector(pool *pgxpool.Pool) *LagCollector {
	return &LagCollector{
		pool: pool,
		count: prometheus.NewDesc("notif_outbox_unpublished",
			"Outbox rows not yet published to Kafka.", nil, nil),
		oldestAge: prometheus.NewDesc("notif_outbox_oldest_unpublished_seconds",
			"Age of the oldest unpublished outbox row (0 when there is none).", nil, nil),
	}
}

func (c *LagCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.count
	ch <- c.oldestAge
}

func (c *LagCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var (
		count int64
		age   float64
	)
	err := c.pool.QueryRow(ctx, `
		SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
		FROM outbox WHERE published_at IS NULL`).Scan(&count, &age)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.count, err)
		ch <- prometheus.NewInvalidMetric(c.oldestAge, err)
		return
	}
	ch <- prometheus.MustNewConstMetric(c.count, prometheus.GaugeValue, float64(count))
	ch <- prometheus.MustNewConstMetric(c.oldestAge, prometheus.GaugeValue, age)
}
