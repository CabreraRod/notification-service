package api

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"
	"github.com/getkin/kin-openapi/routers/legacy"
	"github.com/google/uuid"

	"notification-service/internal/store"
	"notification-service/openapi"
)

// contract checks requests and responses against openapi/openapi.yaml and
// remembers which documented responses it has seen.
type contract struct {
	t      *testing.T
	doc    *openapi3.T
	router routers.Router
	seen   map[string]bool // "operationId status"
}

func newContract(t *testing.T) *contract {
	t.Helper()
	doc, err := openapi3.NewLoader().LoadFromData(openapi.Spec)
	if err != nil {
		t.Fatalf("load openapi.yaml: %v", err)
	}
	if err := doc.Validate(context.Background()); err != nil {
		t.Fatalf("openapi.yaml is not valid OpenAPI: %v", err)
	}
	// Match paths whatever host the test request uses.
	doc.Servers = nil
	router, err := legacy.NewRouter(doc)
	if err != nil {
		t.Fatalf("router: %v", err)
	}
	return &contract{t: t, doc: doc, router: router, seen: map[string]bool{}}
}

// call sends the request to h and checks the response against the spec. With
// validRequest, the request must match the spec too: set it for requests a
// client following the spec could send, not for the ones built to be rejected.
func (c *contract) call(h http.Handler, req *http.Request, validRequest bool) *httptest.ResponseRecorder {
	c.t.Helper()
	var reqBody []byte
	if req.Body != nil {
		reqBody, _ = io.ReadAll(req.Body)
	}
	req.Body = io.NopCloser(bytes.NewReader(reqBody))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	vreq := req.Clone(context.Background())
	vreq.Body = io.NopCloser(bytes.NewReader(reqBody))
	route, params, err := c.router.FindRoute(vreq)
	if err != nil {
		c.t.Fatalf("%s %s is not in openapi.yaml: %v", req.Method, req.URL.Path, err)
	}
	opts := &openapi3filter.Options{
		AuthenticationFunc:    openapi3filter.NoopAuthenticationFunc,
		IncludeResponseStatus: true, // an undocumented status code fails
		MultiError:            true,
	}
	in := &openapi3filter.RequestValidationInput{Request: vreq, PathParams: params, Route: route, Options: opts}
	if validRequest {
		if err := openapi3filter.ValidateRequest(context.Background(), in); err != nil {
			c.t.Errorf("%s %s: request does not match openapi.yaml: %v", req.Method, req.URL.Path, err)
		}
	}
	err = openapi3filter.ValidateResponse(context.Background(), &openapi3filter.ResponseValidationInput{
		RequestValidationInput: in,
		Status:                 rec.Code,
		Header:                 rec.Header(),
		Body:                   io.NopCloser(bytes.NewReader(rec.Body.Bytes())),
		Options:                opts,
	})
	if err != nil {
		c.t.Errorf("%s %s → %d: response does not match openapi.yaml: %v\nbody: %s",
			req.Method, req.URL.Path, rec.Code, err, rec.Body.String())
	}
	c.seen[route.Operation.OperationID+" "+strconv.Itoa(rec.Code)] = true
	return rec
}

// documented lists every "operationId status" the spec declares.
func (c *contract) documented() []string {
	var out []string
	for _, item := range c.doc.Paths.Map() {
		for _, op := range item.Operations() {
			for status := range op.Responses.Map() {
				out = append(out, op.OperationID+" "+status)
			}
		}
	}
	slices.Sort(out)
	return out
}

func newRequest(method, path, body string, headers map[string]string) *http.Request {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return req
}

// brokenStore fails every call, for the 500 and 503 answers.
type brokenStore struct{}

var errDBDown = errors.New("dial tcp: connection refused")

func (brokenStore) Create(context.Context, store.NewNotification) (store.Notification, bool, error) {
	return store.Notification{}, false, errDBDown
}

func (brokenStore) Get(context.Context, uuid.UUID) (store.Notification, []store.Attempt, error) {
	return store.Notification{}, nil, errDBDown
}

func (brokenStore) Ping(context.Context) error { return errDBDown }

func TestOpenAPI_EveryRouteIsDocumented(t *testing.T) {
	c := newContract(t)
	_, patterns := newServer(newFakeStore(), testAPIKey, slog.New(slog.NewTextHandler(io.Discard, nil)))

	var inSpec []string
	for path, item := range c.doc.Paths.Map() {
		for method := range item.Operations() {
			inSpec = append(inSpec, method+" "+path)
		}
	}
	slices.Sort(inSpec)
	slices.Sort(patterns)
	if !slices.Equal(inSpec, patterns) {
		t.Fatalf("routes and openapi.yaml differ\nserver: %q\nspec:   %q", patterns, inSpec)
	}
}

// TestOpenAPI_ResponsesMatchSpec drives every documented response of every
// operation through the real handlers and checks each against the spec.
func TestOpenAPI_ResponsesMatchSpec(t *testing.T) {
	c := newContract(t)
	st := newFakeStore()
	h := newTestServer(st)
	broken := newTestServer(brokenStore{})

	// POST /v1/notifications
	webhook := `{"channel":"webhook","recipient":"https://x.test/h","payload":{"a":1}}`
	email := `{"channel":"email","recipient":"user@example.com","payload":{"subject":"s","body":"b"}}`
	created := decode(t, c.call(h, newRequest(http.MethodPost, "/v1/notifications", webhook, authed("k1")), true))
	c.call(h, newRequest(http.MethodPost, "/v1/notifications", email, authed("k2")), true)
	if rec := c.call(h, newRequest(http.MethodPost, "/v1/notifications", webhook, authed("k1")), true); rec.Code != http.StatusOK {
		t.Errorf("replay: status = %d, want 200", rec.Code)
	}
	c.call(h, newRequest(http.MethodPost, "/v1/notifications", email, authed("k1")), true) // 422
	c.call(h, newRequest(http.MethodPost, "/v1/notifications", webhook, authed("")), false)
	c.call(h, newRequest(http.MethodPost, "/v1/notifications", `{"channel":"sms"}`, authed("k3")), false)
	c.call(h, newRequest(http.MethodPost, "/v1/notifications", webhook, map[string]string{"Idempotency-Key": "k4"}), false)
	big := `{"channel":"webhook","recipient":"https://x.test/h","payload":{"a":"` + strings.Repeat("x", maxBodyBytes) + `"}}`
	c.call(h, newRequest(http.MethodPost, "/v1/notifications", big, authed("k5")), false)
	c.call(broken, newRequest(http.MethodPost, "/v1/notifications", webhook, authed("k6")), true)

	// GET /v1/notifications/{id}, with one attempt of each shape: an HTTP
	// answer, and none at all (null http_status).
	id := uuid.MustParse(created["id"].(string))
	status, msg := 500, "HTTP 500"
	timeout := "context deadline exceeded"
	st.attempts[id] = []store.Attempt{
		{Attempt: 1, Result: "retryable_error", HTTPStatus: &status, Error: &msg, DurationMS: 3, CreatedAt: time.Now()},
		{Attempt: 2, Result: "retryable_error", Error: &timeout, DurationMS: 5000, CreatedAt: time.Now()},
	}
	c.call(h, newRequest(http.MethodGet, "/v1/notifications/"+id.String(), "", authed("")), true)
	c.call(h, newRequest(http.MethodGet, "/v1/notifications/not-a-uuid", "", authed("")), false)
	c.call(h, newRequest(http.MethodGet, "/v1/notifications/"+id.String(), "", nil), false)
	c.call(h, newRequest(http.MethodGet, "/v1/notifications/"+uuid.NewString(), "", authed("")), true)
	c.call(broken, newRequest(http.MethodGet, "/v1/notifications/"+id.String(), "", authed("")), true)

	// Operations.
	c.call(h, newRequest(http.MethodGet, "/healthz", "", nil), true)
	c.call(h, newRequest(http.MethodGet, "/readyz", "", nil), true)
	c.call(broken, newRequest(http.MethodGet, "/readyz", "", nil), true)
	c.call(h, newRequest(http.MethodGet, "/metrics", "", nil), true)

	for _, want := range c.documented() {
		if !c.seen[want] {
			t.Errorf("documented response %q was never produced: add a case or remove it from openapi.yaml", want)
		}
	}
}

func TestDocs_ServeSpecAndSwaggerUI(t *testing.T) {
	h := newTestServer(newFakeStore())

	spec := do(t, h, http.MethodGet, "/openapi.yaml", "", nil)
	if spec.Code != http.StatusOK || spec.Header().Get("Content-Type") != "application/yaml" {
		t.Fatalf("/openapi.yaml: status %d, Content-Type %q", spec.Code, spec.Header().Get("Content-Type"))
	}
	if !bytes.Equal(spec.Body.Bytes(), openapi.Spec) {
		t.Fatal("/openapi.yaml does not serve the embedded spec")
	}

	for _, path := range []string{"/docs", "/docs/"} {
		page := do(t, h, http.MethodGet, path, "", nil)
		if page.Code != http.StatusOK || !strings.Contains(page.Body.String(), "/openapi.yaml") {
			t.Fatalf("%s: status %d, page does not load /openapi.yaml:\n%s", path, page.Code, page.Body.String())
		}
	}

	// Every script and stylesheet the page loads is served from the binary,
	// so the docs work without internet access.
	page := do(t, h, http.MethodGet, "/docs/", "", nil).Body.String()
	assets := regexp.MustCompile(`(?:src|href)="(/docs/[^"]+\.(?:js|css))"`).FindAllStringSubmatch(page, -1)
	if len(assets) == 0 {
		t.Fatalf("no /docs/ assets referenced:\n%s", page)
	}
	for _, a := range assets {
		if rec := do(t, h, http.MethodGet, a[1], "", nil); rec.Code != http.StatusOK || rec.Body.Len() == 0 {
			t.Errorf("%s: status %d, %d bytes", a[1], rec.Code, rec.Body.Len())
		}
	}
}
