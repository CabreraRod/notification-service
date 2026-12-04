// Package fakereceiver is a webhook target for tests, chaos runs and load
// tests. It verifies signatures, can be told to fail, and counts how many
// times each notification id was acknowledged so duplicates are measurable.
//
// Behaviour per request is picked by the ?mode= query parameter:
//
//	ok                   200 (default)
//	500 | 400            that status
//	timeout              sleeps 30s (longer than the sender's timeout)
//	fail_first&n=<k>     500 for the first k requests of an X-Notification-Id, then 200
//
// Without a mode, the random rates in Config apply.
package fakereceiver

import (
	"encoding/json"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"notification-service/internal/delivery/webhook"
)

const signatureTolerance = 5 * time.Minute

// Config controls latency and random failures for requests without ?mode=.
type Config struct {
	Secret      []byte
	Latency     time.Duration
	Fail5xxRate float64 // 0..1
	Fail4xxRate float64 // 0..1
	TimeoutRate float64 // 0..1
	Rand        *rand.Rand
}

// Stats counts acknowledged (2xx) deliveries.
type Stats struct {
	Received   int `json:"received"`
	Unique     int `json:"unique"`
	Duplicates int `json:"duplicates"`
}

// Server is the fake webhook receiver.
type Server struct {
	cfg Config
	mux *http.ServeMux

	mu       sync.Mutex
	acked    map[string]int         // notification id → 2xx responses sent
	attempts map[string]int         // notification id → requests seen (for fail_first)
	arrivals map[string][]time.Time // notification id → when each signed request arrived
	received int
}

// New returns a receiver. A nil cfg.Rand gets a time-seeded source.
func New(cfg Config) *Server {
	if cfg.Rand == nil {
		// Failure injection for tests, not security: math/rand is the right tool.
		cfg.Rand = rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0)) //nolint:gosec // see above
	}
	s := &Server{cfg: cfg, acked: map[string]int{}, attempts: map[string]int{}, arrivals: map[string][]time.Time{}}
	s.mux = http.NewServeMux()
	s.mux.HandleFunc("POST /hook", s.hook)
	s.mux.HandleFunc("GET /stats", s.stats)
	s.mux.HandleFunc("POST /reset", s.reset)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

func (s *Server) hook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	if err := webhook.Verify(s.cfg.Secret, r.Header.Get("X-Timestamp"), r.Header.Get("X-Signature"),
		body, time.Now(), signatureTolerance); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	id := r.Header.Get("X-Notification-Id")
	s.mu.Lock()
	s.arrivals[id] = append(s.arrivals[id], time.Now())
	s.mu.Unlock()

	if s.cfg.Latency > 0 && !sleep(r, s.cfg.Latency) {
		return
	}

	status := s.decide(r, id)
	if status == 0 { // timeout: hold the request until the client gives up
		sleep(r, 30*time.Second)
		return
	}
	if status/100 == 2 {
		s.mu.Lock()
		s.acked[id]++
		s.received++
		s.mu.Unlock()
	}
	w.WriteHeader(status)
}

// decide returns the status to send, or 0 for "time out".
func (s *Server) decide(r *http.Request, id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts[id]++

	q := r.URL.Query()
	switch q.Get("mode") {
	case "ok":
		return http.StatusOK
	case "500":
		return http.StatusInternalServerError
	case "400":
		return http.StatusBadRequest
	case "timeout":
		return 0
	case "fail_first":
		n, _ := strconv.Atoi(q.Get("n"))
		if s.attempts[id] <= n {
			return http.StatusInternalServerError
		}
		return http.StatusOK
	}

	switch p := s.cfg.Rand.Float64(); {
	case p < s.cfg.Fail5xxRate:
		return http.StatusServiceUnavailable
	case p < s.cfg.Fail5xxRate+s.cfg.Fail4xxRate:
		return http.StatusBadRequest
	case p < s.cfg.Fail5xxRate+s.cfg.Fail4xxRate+s.cfg.TimeoutRate:
		return 0
	}
	return http.StatusOK
}

func (s *Server) stats(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	st := Stats{Received: s.received, Unique: len(s.acked)}
	s.mu.Unlock()
	st.Duplicates = st.Received - st.Unique
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(st)
}

func (s *Server) reset(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	s.acked, s.attempts, s.arrivals, s.received = map[string]int{}, map[string]int{}, map[string][]time.Time{}, 0
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// sleep waits d or until the client disconnects; it reports whether d elapsed.
func sleep(r *http.Request, d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-r.Context().Done():
		return false
	}
}

// RequestTimes returns when each signed request for notification id arrived,
// failed ones included, in arrival order. Tests use it to check retry spacing.
func (s *Server) RequestTimes(id string) []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.arrivals[id]...)
}
