package api

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// requireAPIKey rejects requests without "Authorization: Bearer <apiKey>".
// v1 has a single static key from the environment; per-tenant keys are a v2 item.
func requireAPIKey(apiKey string) func(http.Handler) http.Handler {
	want := []byte(apiKey)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			// ConstantTimeCompare avoids leaking how many leading bytes matched.
			if !ok || subtle.ConstantTimeCompare([]byte(token), want) != 1 {
				w.Header().Set("WWW-Authenticate", `Bearer realm="notification-service"`)
				writeError(w, http.StatusUnauthorized, "", "missing or invalid API key")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
