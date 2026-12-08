// Package pgtest creates throwaway PostgreSQL databases for integration tests.
//
// Tests run against the server in PGCONVEYOR_TEST_DATABASE_URL (a postgres://
// URL for a role that may create databases and roles). Without it the tests
// are skipped, unless PGCONVEYOR_REQUIRE_DB=1, which turns the skip into a
// failure so that CI cannot pass by skipping.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	envURL     = "PGCONVEYOR_TEST_DATABASE_URL"
	envRequire = "PGCONVEYOR_REQUIRE_DB"
)

// NewDatabase creates an empty database that is dropped when the test ends,
// and returns its connection URL.
func NewDatabase(t testing.TB) string {
	t.Helper()

	adminURL := os.Getenv(envURL)
	if adminURL == "" {
		if os.Getenv(envRequire) == "1" {
			t.Fatalf("%s is not set and %s=1", envURL, envRequire)
		}
		t.Skipf("%s is not set", envURL)
	}

	u, err := url.Parse(adminURL)
	if err != nil {
		t.Fatalf("parse %s: %v", envURL, err)
	}

	name := "conveyor_test_" + RandomSuffix(t)
	if err := adminExec(adminURL, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatalf("create database: %v", err)
	}
	// The drop opens its own connection, so that it works after a test
	// that restarted the server.
	t.Cleanup(func() {
		if err := adminExec(adminURL, "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
	})

	u.Path = "/" + name
	return u.String()
}

func adminExec(adminURL, sql string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	_, err = conn.Exec(ctx, sql)
	return err
}

// Connect opens a connection that is closed when the test ends.
func Connect(t testing.TB, connString string) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, connString)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// WorkerRole creates a role that is a member of conveyor_worker, as an
// application's database user would be, and returns its quoted name for use
// with SET ROLE. The role is dropped when the test ends.
func WorkerRole(t testing.TB, conn *pgx.Conn) string {
	t.Helper()
	name := pgx.Identifier{"conveyor_probe_" + RandomSuffix(t)}.Sanitize()
	if _, err := conn.Exec(context.Background(), "CREATE ROLE "+name+" IN ROLE conveyor_worker"); err != nil {
		t.Fatalf("create worker role: %v", err)
	}
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), "RESET ROLE")
		if _, err := conn.Exec(context.Background(), "DROP ROLE "+name); err != nil {
			t.Errorf("drop role %s: %v", name, err)
		}
	})
	return name
}

// RandomSuffix returns a short random lowercase hex string for unique names.
func RandomSuffix(t testing.TB) string {
	t.Helper()
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}
