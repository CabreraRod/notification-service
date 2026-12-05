package main

import (
	"strings"
	"testing"
)

func validAPIEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://notif:notif@postgres:5432/notif")
	t.Setenv("API_KEY", "dev-api-key")
}

func TestLoadConfig_Defaults(t *testing.T) {
	validAPIEnv(t)
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8080" || cfg.APIKey != "dev-api-key" {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestLoadConfig_RejectsBadValues(t *testing.T) {
	cases := []struct{ key, value string }{
		{"DATABASE_URL", "not a url"},
		{"API_KEY", ""},
		{"HTTP_ADDR", "8080"},
	}
	for _, c := range cases {
		t.Run(c.key+"="+c.value, func(t *testing.T) {
			validAPIEnv(t)
			t.Setenv(c.key, c.value)
			if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), c.key) {
				t.Fatalf("want an error naming %s, got %v", c.key, err)
			}
		})
	}
}
