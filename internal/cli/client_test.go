package cli

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSend_SetsHeadersAndParsesReplay(t *testing.T) {
	var gotBody string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/notifications" {
			t.Errorf("request %s %s", r.Method, r.URL.Path)
		}
		for h, want := range map[string]string{
			"Authorization": "Bearer k", "Idempotency-Key": "key-1", "Content-Type": "application/json",
		} {
			if got := r.Header.Get(h); got != want {
				t.Errorf("%s = %q, want %q", h, got, want)
			}
		}
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("Idempotent-Replayed", "true")
		writeTestJSON(w, http.StatusOK, map[string]string{"id": "abc", "status": "delivered"})
	}))
	defer api.Close()

	c := &Client{API: api.URL, APIKey: "k"}
	res, err := c.Send(context.Background(), "key-1", SendRequest{
		Channel: "webhook", Recipient: "http://r/hook", Payload: []byte(`{"a":1}`)})
	if err != nil {
		t.Fatal(err)
	}
	want := SendResult{HTTPStatus: 200, Replayed: true, Key: "key-1", ID: "abc", Status: "delivered"}
	if res != want {
		t.Errorf("got %+v, want %+v", res, want)
	}
	if gotBody != `{"channel":"webhook","recipient":"http://r/hook","payload":{"a":1}}` {
		t.Errorf("body = %s", gotBody)
	}
}

func TestSend_ErrorBody(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "x", "field": "Idempotency-Key"})
	}))
	defer api.Close()
	res, err := (&Client{API: api.URL}).Send(context.Background(), "k", SendRequest{Channel: "webhook"})
	if err != nil {
		t.Fatalf("a 422 is a result, not an error: %v", err)
	}
	if res.HTTPStatus != 422 || res.Error != "x" || res.Field != "Idempotency-Key" {
		t.Errorf("got %+v", res)
	}
}

// The CLI must not hide what the API says about a bad payload (spec anti-goal),
// so an invalid --payload goes out byte for byte.
func TestSend_InvalidPayloadSentAsGiven(t *testing.T) {
	var gotBody string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON", "field": "body"})
	}))
	defer api.Close()
	res, err := (&Client{API: api.URL}).Send(context.Background(), "k",
		SendRequest{Channel: "webhook", Recipient: "http://r", Payload: []byte(`not json`)})
	if err != nil || res.HTTPStatus != 400 {
		t.Fatalf("got %+v, %v", res, err)
	}
	if !strings.HasSuffix(gotBody, `"payload":not json}`) {
		t.Errorf("body = %s", gotBody)
	}
}

func TestSend_NonJSONErrorBodyShownRaw(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("bad gateway\n"))
	}))
	defer api.Close()
	res, _ := (&Client{API: api.URL}).Send(context.Background(), "k", SendRequest{})
	if res.HTTPStatus != 502 || res.Error != "bad gateway" {
		t.Errorf("got %+v", res)
	}
}

func TestGet_Unauthorized(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing or invalid API key"})
	}))
	defer api.Close()
	_, err := (&Client{API: api.URL, APIKey: "wrong"}).Get(context.Background(), "id")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.HTTPStatus != 401 || apiErr.Message != "missing or invalid API key" {
		t.Fatalf("err = %#v, want a 401 APIError with the API's message", err)
	}
	if ExitFor(err) != ExitFailed {
		t.Errorf("ExitFor = %d, want %d", ExitFor(err), ExitFailed)
	}
}

func TestGet_PathEscapesID(t *testing.T) {
	var got string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.URL.EscapedPath()
		writeTestJSON(w, http.StatusOK, Notification{ID: "x", Status: "accepted"})
	}))
	defer api.Close()
	if _, err := (&Client{API: api.URL}).Get(context.Background(), "a/b?c"); err != nil {
		t.Fatal(err)
	}
	if got != "/v1/notifications/a%2Fb%3Fc" {
		t.Errorf("path = %s", got)
	}
}

func TestClient_Unreachable(t *testing.T) {
	url := closedURL(t)
	_, err := (&Client{API: url}).Health(context.Background())
	var unreachable *UnreachableError
	if !errors.As(err, &unreachable) {
		t.Fatalf("err = %v, want an UnreachableError", err)
	}
	if !strings.HasPrefix(err.Error(), "cannot reach "+url+"/healthz: ") {
		t.Errorf("message = %q, want it to start with the URL", err)
	}
	if strings.Contains(err.Error(), `Get "`) {
		t.Errorf("message repeats net/http's prefix: %q", err)
	}
	if ExitFor(err) != ExitUnreachable {
		t.Errorf("ExitFor = %d, want %d", ExitFor(err), ExitUnreachable)
	}
}

func TestClient_CancelledIsContextError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := &Client{API: "http://api", HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return nil, r.Context().Err()
	})}}
	_, err := c.Get(ctx, "id")
	if !errors.Is(err, context.Canceled) || ExitFor(err) != ExitUnreachable {
		t.Fatalf("err = %v, exit %d; want context.Canceled, %d", err, ExitFor(err), ExitUnreachable)
	}
}

func TestHealth(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer api.Close()
	h, err := (&Client{API: api.URL}).Health(context.Background())
	if err != nil || h != (Health{Healthz: 200, Readyz: 503}) {
		t.Fatalf("got %+v, %v", h, err)
	}
}

func TestExitFor(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want int
	}{
		{nil, ExitOK},
		{&APIError{HTTPStatus: 404}, ExitFailed},
		{&UnreachableError{URL: "u", Err: errNetDown}, ExitUnreachable},
		{context.DeadlineExceeded, ExitUnreachable},
		{errors.New("decode failed"), ExitFailed},
	} {
		if got := ExitFor(tc.err); got != tc.want {
			t.Errorf("ExitFor(%v) = %d, want %d", tc.err, got, tc.want)
		}
	}
}
