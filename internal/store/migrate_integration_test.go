//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"notification-service/internal/store"
	"notification-service/internal/testenv"
)

func TestMigrate_UpIsIdempotent(t *testing.T) {
	dsn := testenv.Postgres(t) // already migrated once

	if err := store.Migrate(dsn); err != nil {
		t.Fatalf("second migrate: %v", err)
	}

	conn, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())

	for _, table := range []string{"notifications", "outbox", "delivery_attempts"} {
		var exists bool
		err := conn.QueryRow(context.Background(),
			`select exists (select 1 from information_schema.tables where table_name = $1)`, table).Scan(&exists)
		if err != nil {
			t.Fatal(err)
		}
		if !exists {
			t.Errorf("table %q missing after migrate", table)
		}
	}
}
