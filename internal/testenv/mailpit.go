//go:build integration

package testenv

import (
	"context"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// MailpitImage is pinned so test runs are reproducible.
const MailpitImage = "axllent/mailpit:v1.34.1"

// Mailpit starts a Mailpit SMTP server and returns its SMTP address
// ("host:port") and the base URL of its HTTP API.
func Mailpit(t testing.TB) (smtpAddr, apiURL string) {
	t.Helper()
	ctx := context.Background()
	ctr, err := testcontainers.Run(ctx, MailpitImage,
		testcontainers.WithExposedPorts("1025/tcp", "8025/tcp"),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/livez").WithPort("8025/tcp")),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("start mailpit: %v", err)
	}
	smtpAddr, err = ctr.PortEndpoint(ctx, "1025/tcp", "")
	if err != nil {
		t.Fatal(err)
	}
	apiURL, err = ctr.PortEndpoint(ctx, "8025/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}
	return smtpAddr, apiURL
}
