package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics shared by the binaries. Every name starts with notif_. Labels are
// low-cardinality on purpose: never a notification id or a raw URL path.
var (
	AcceptedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notif_accepted_total",
		Help: "Notifications accepted by the API (idempotent replays are not counted).",
	}, []string{"channel"})

	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "notif_http_request_duration_seconds",
		Help:    "API request latency by route pattern.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
	}, []string{"route", "method", "code"})

	DeliveryAttemptsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notif_delivery_attempts_total",
		Help: "Delivery attempts by channel and result (success, retryable_error, permanent_error).",
	}, []string{"channel", "result"})

	DeliveredTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notif_delivered_total",
		Help: "Notifications that reached status delivered.",
	}, []string{"channel"})

	DeadTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notif_dead_total",
		Help: "Notifications that reached status dead (sent to the DLQ).",
	}, []string{"channel"})

	E2EDeliverySeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "notif_e2e_delivery_seconds",
		Help:    "Time from acceptance by the API to successful delivery, retries included.",
		Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600},
	}, []string{"channel"})

	ConsumerLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "notif_consumer_lag",
		Help: "Records not yet committed by a worker consumer group, per partition.",
	}, []string{"group", "topic", "partition"})
)

// InstrumentRoute records notif_http_request_duration_seconds for h, labelled
// with the route pattern ("GET /v1/notifications/{id}" → route
// "/v1/notifications/{id}", method "GET") instead of the raw path.
func InstrumentRoute(pattern string, h http.Handler) http.Handler {
	path := pattern
	if _, p, ok := strings.Cut(pattern, " "); ok {
		path = p
	}
	obs := HTTPRequestDuration.MustCurryWith(prometheus.Labels{"route": path})
	return promhttp.InstrumentHandlerDuration(obs, h)
}

// ServeMetrics serves /metrics on addr until ctx is cancelled. Used by the
// relay and the worker, which have no other HTTP server.
func ServeMetrics(ctx context.Context, addr string, logger *slog.Logger) {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	logger.Info("serving metrics", "addr", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("metrics server stopped", "error", err)
	}
}
