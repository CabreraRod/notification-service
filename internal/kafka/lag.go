package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
)

// UpdateLag sets gauge{group, topic, partition} to each partition's lag
// (end offset minus committed offset) for the given consumer groups.
func UpdateLag(ctx context.Context, adm *kadm.Client, groups []string, gauge *prometheus.GaugeVec) error {
	lags, err := adm.Lag(ctx, groups...)
	if err != nil {
		return fmt.Errorf("consumer lag: %w", err)
	}
	lags.Each(func(g kadm.DescribedGroupLag) {
		for _, l := range g.Lag.Sorted() {
			if l.Err != nil {
				continue
			}
			gauge.WithLabelValues(g.Group, l.Topic, strconv.Itoa(int(l.Partition))).Set(float64(l.Lag))
		}
	})
	return lags.Error()
}

// RunLagPoller calls UpdateLag every interval until ctx is cancelled.
func RunLagPoller(ctx context.Context, adm *kadm.Client, groups []string, gauge *prometheus.GaugeVec,
	interval time.Duration, logger *slog.Logger,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := UpdateLag(ctx, adm, groups, gauge); err != nil && ctx.Err() == nil {
			logger.WarnContext(ctx, "consumer lag poll failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
