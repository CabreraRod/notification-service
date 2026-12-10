package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// closedURL returns the address of a server that is no longer listening.
func closedURL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	return srv.URL
}

// fakeAPI answers POST /v1/notifications with ids n-1, n-2, ... and GET with
// whatever status(id, reads) says, reads counting the GETs of that id so far.
type fakeAPI struct {
	mu     sync.Mutex
	posts  int
	reads  map[string]int
	status func(id string, reads int) (status string, attempts int)
}

func newFakeAPI(t *testing.T, status func(id string, reads int) (string, int)) *httptest.Server {
	t.Helper()
	f := &fakeAPI{reads: map[string]int{}, status: status}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/notifications", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		f.posts++
		id := fmt.Sprintf("n-%d", f.posts)
		f.mu.Unlock()
		writeTestJSON(w, http.StatusAccepted, map[string]string{"id": id, "status": "accepted"})
	})
	mux.HandleFunc("GET /v1/notifications/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		f.mu.Lock()
		f.reads[id]++
		s, attempts := f.status(id, f.reads[id])
		f.mu.Unlock()
		writeTestJSON(w, http.StatusOK, Notification{ID: id, Status: s, AttemptCount: attempts})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func writeTestJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// roundTripFunc lets a test stand in for the network.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

var errNetDown = errors.New("network down")
