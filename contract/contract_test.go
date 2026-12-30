package contract_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
	"github.com/wilmer-FP/pgconveyor/migrate"
)

type vector struct {
	Description string `json:"description"`
	Steps       []step `json:"steps"`
}

type step struct {
	Call        string          `json:"call"`
	Args        map[string]any  `json:"args"`
	Bind        string          `json:"bind"`
	Expect      json.RawMessage `json:"expect"`
	ExpectError string          `json:"expect_error"`
	ExpireLease string          `json:"expire_lease"`
	MakeDue     string          `json:"make_due"`
	AssertJob   *jobAssertion   `json:"assert_job"`
}

type jobAssertion struct {
	Job         string    `json:"job"`
	State       *string   `json:"state"`
	Attempt     *int      `json:"attempt"`
	MaxAttempts *int      `json:"max_attempts"`
	Priority    *int      `json:"priority"`
	Args        any       `json:"args"`
	Errors      *[]string `json:"errors"`
}

// param describes how a vector argument becomes a named SQL argument.
type param struct {
	name string // SQL parameter name
	expr string // SQL expression around the placeholder %s
}

var functions = map[string]map[string]param{
	"enqueue": {
		"queue":           {"queue", "%s::text"},
		"kind":            {"kind", "%s::text"},
		"args":            {"args", "%s::jsonb"},
		"run_in_seconds":  {"run_at", "now() + make_interval(secs => %s::double precision)"},
		"priority":        {"priority", "%s::smallint"},
		"max_attempts":    {"max_attempts", "%s::integer"},
		"idempotency_key": {"idempotency_key", "%s::text"},
	},
	"claim": {
		"queue":         {"queue", "%s::text"},
		"worker_id":     {"worker_id", "%s::text"},
		"batch_size":    {"batch_size", "%s::integer"},
		"lease_seconds": {"lease", "make_interval(secs => %s::double precision)"},
	},
	"heartbeat": {
		"job_id":        {"job_id", "%s::bigint"},
		"attempt":       {"attempt", "%s::integer"},
		"lease_seconds": {"lease", "make_interval(secs => %s::double precision)"},
	},
	"complete": {
		"job_id":  {"job_id", "%s::bigint"},
		"attempt": {"attempt", "%s::integer"},
	},
	"fail": {
		"job_id":           {"job_id", "%s::bigint"},
		"attempt":          {"attempt", "%s::integer"},
		"message":          {"message", "%s::text"},
		"retry_in_seconds": {"retry_in", "make_interval(secs => %s::double precision)"},
		"discard":          {"discard", "%s::boolean"},
	},
	"cancel": {
		"job_id": {"job_id", "%s::bigint"},
	},
	"retry": {
		"job_id":   {"job_id", "%s::bigint"},
		"attempts": {"attempts", "%s::integer"},
	},
}

func TestContractVectors(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("vectors", "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatal("no vector files found")
	}

	for _, path := range paths {
		for i, v := range loadVectors(t, path) {
			name := fmt.Sprintf("%s/%02d %s", strings.TrimSuffix(filepath.Base(path), ".json"), i+1, v.Description)
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				run(t, v)
			})
		}
	}
}

// Every protocol function in the schema must be exercised by some vector.
func TestVectorsCallEveryProtocolFunction(t *testing.T) {
	ctx := context.Background()
	conn := pgtest.Connect(t, pgtest.NewDatabase(t))
	if _, err := migrate.Up(ctx, conn); err != nil {
		t.Fatal(err)
	}

	rows, err := conn.Query(ctx, `
		SELECT p.proname FROM pg_proc AS p
		JOIN pg_namespace AS n ON n.oid = p.pronamespace
		WHERE n.nspname = 'conveyor' ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	inSchema, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}

	called := map[string]bool{}
	paths, _ := filepath.Glob(filepath.Join("vectors", "*.json"))
	for _, path := range paths {
		for _, v := range loadVectors(t, path) {
			for _, s := range v.Steps {
				called[s.Call] = true
			}
		}
	}

	for _, fn := range inSchema {
		if _, known := functions[fn]; !known {
			t.Errorf("conveyor.%s has no argument mapping in the vector runner", fn)
		}
		if !called[fn] {
			t.Errorf("conveyor.%s is not called by any vector", fn)
		}
	}
}

func loadVectors(t *testing.T, path string) []vector {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Vectors []vector `json:"vectors"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&file); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return file.Vectors
}

func run(t *testing.T, v vector) {
	ctx := context.Background()
	conn := pgtest.Connect(t, pgtest.NewDatabase(t))
	if _, err := migrate.Up(ctx, conn); err != nil {
		t.Fatal(err)
	}
	bound := map[string]int64{}

	for i, s := range v.Steps {
		where := fmt.Sprintf("step %d", i+1)
		switch {
		case s.Call != "":
			result, err := call(ctx, conn, s, bound)
			if s.ExpectError != "" {
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || pgErr.Code != s.ExpectError {
					t.Fatalf("%s %s: err = %v, want SQLSTATE %s", where, s.Call, err, s.ExpectError)
				}
				continue
			}
			if err != nil {
				t.Fatalf("%s %s: %v", where, s.Call, err)
			}
			if s.Expect != nil {
				var want any
				if err := json.Unmarshal(s.Expect, &want); err != nil {
					t.Fatalf("%s: expect: %v", where, err)
				}
				if msg := match(want, result, bound); msg != "" {
					t.Fatalf("%s %s: %s\n got: %v", where, s.Call, msg, result)
				}
			}
			if s.Bind != "" {
				id, ok := result.(int64)
				if !ok {
					t.Fatalf("%s: bind needs a job id result, got %T", where, result)
				}
				bound[s.Bind] = id
			}
		case s.ExpireLease != "":
			execOne(t, conn, where,
				"UPDATE conveyor.jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1 AND state = 'running'",
				ref(t, s.ExpireLease, bound))
		case s.MakeDue != "":
			execOne(t, conn, where,
				"UPDATE conveyor.jobs SET run_at = now() - interval '1 second' WHERE id = $1",
				ref(t, s.MakeDue, bound))
		case s.AssertJob != nil:
			assertJob(t, conn, where, *s.AssertJob, bound)
		default:
			t.Fatalf("%s: empty step", where)
		}
	}
}

func call(ctx context.Context, conn *pgx.Conn, s step, bound map[string]int64) (any, error) {
	params, ok := functions[s.Call]
	if !ok {
		return nil, fmt.Errorf("unknown function %q", s.Call)
	}

	keys := make([]string, 0, len(s.Args))
	for k := range s.Args {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var (
		named []string
		args  []any
	)
	for _, k := range keys {
		p, ok := params[k]
		if !ok {
			return nil, fmt.Errorf("%s has no argument %q", s.Call, k)
		}
		value, err := sqlText(s.Args[k], bound)
		if err != nil {
			return nil, fmt.Errorf("argument %s: %w", k, err)
		}
		args = append(args, value)
		named = append(named, p.name+" => "+fmt.Sprintf(p.expr, "$"+strconv.Itoa(len(args))))
	}
	callExpr := "conveyor." + s.Call + "(" + strings.Join(named, ", ") + ")"

	if s.Call == "claim" {
		rows, err := conn.Query(ctx,
			"SELECT id, kind, args, priority, attempt, max_attempts FROM "+callExpr, args...)
		if err != nil {
			return nil, err
		}
		jobs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (any, error) {
			var (
				id                   int64
				kind                 string
				jobArgs              map[string]any
				priority             int16
				attempt, maxAttempts int32
			)
			err := row.Scan(&id, &kind, &jobArgs, &priority, &attempt, &maxAttempts)
			return map[string]any{
				"id": id, "kind": kind, "args": jobArgs, "priority": int64(priority),
				"attempt": int64(attempt), "max_attempts": int64(maxAttempts),
			}, err
		})
		if jobs == nil {
			jobs = []any{}
		}
		return jobs, err
	}

	var result any
	if err := conn.QueryRow(ctx, "SELECT "+callExpr+"::text", args...).Scan(&result); err != nil {
		return nil, err
	}
	switch s.Call {
	case "enqueue":
		return strconv.ParseInt(result.(string), 10, 64)
	case "heartbeat", "complete", "cancel", "retry":
		return result == "true", nil
	default: // fail: new state or NULL
		return result, nil
	}
}

// sqlText renders a vector value as the text form of a SQL parameter.
func sqlText(v any, bound map[string]int64) (any, error) {
	switch x := v.(type) {
	case nil:
		return nil, nil
	case string:
		if name, ok := strings.CutPrefix(x, "$"); ok {
			id, found := bound[name]
			if !found {
				return nil, fmt.Errorf("unbound reference %s", x)
			}
			return strconv.FormatInt(id, 10), nil
		}
		return x, nil
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), nil
	case bool:
		return strconv.FormatBool(x), nil
	default:
		b, err := json.Marshal(x)
		return string(b), err
	}
}

// match compares an expected vector value with an actual result. Strings of
// the form $name stand for bound job ids; expected objects match on the keys
// they list.
func match(want, got any, bound map[string]int64) string {
	switch w := want.(type) {
	case string:
		if name, ok := strings.CutPrefix(w, "$"); ok {
			if id, ok := got.(int64); !ok || id != bound[name] {
				return fmt.Sprintf("want job %s (%d), got %v", w, bound[name], got)
			}
			return ""
		}
	case float64:
		if g, ok := got.(int64); ok && float64(g) == w {
			return ""
		}
		return fmt.Sprintf("want %v, got %v", w, got)
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			return fmt.Sprintf("want %d items, got %v", len(w), got)
		}
		for i := range w {
			if msg := match(w[i], g[i], bound); msg != "" {
				return fmt.Sprintf("item %d: %s", i, msg)
			}
		}
		return ""
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			return fmt.Sprintf("want an object, got %v", got)
		}
		for k, wv := range w {
			if k == "args" {
				if !reflect.DeepEqual(wv, g[k]) {
					return fmt.Sprintf("args: want %v, got %v", wv, g[k])
				}
				continue
			}
			if msg := match(wv, g[k], bound); msg != "" {
				return k + ": " + msg
			}
		}
		return ""
	}
	if !reflect.DeepEqual(want, got) {
		return fmt.Sprintf("want %v, got %v", want, got)
	}
	return ""
}

func ref(t *testing.T, name string, bound map[string]int64) int64 {
	t.Helper()
	id, ok := bound[strings.TrimPrefix(name, "$")]
	if !ok {
		t.Fatalf("unbound reference %s", name)
	}
	return id
}

func execOne(t *testing.T, conn *pgx.Conn, where, sql string, id int64) {
	t.Helper()
	tag, err := conn.Exec(context.Background(), sql, id)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("%s: %v (rows %d)", where, err, tag.RowsAffected())
	}
}

func assertJob(t *testing.T, conn *pgx.Conn, where string, a jobAssertion, bound map[string]int64) {
	t.Helper()
	var (
		state                string
		attempt, maxAttempts int
		priority             int
		jobArgs              map[string]any
		errs                 []struct{ Message string }
		finished, leased     bool
	)
	err := conn.QueryRow(context.Background(), `
		SELECT state::text, attempt, max_attempts, priority, args, errors,
		       finished_at IS NOT NULL, lease_expires_at IS NOT NULL
		FROM conveyor.jobs WHERE id = $1`, ref(t, a.Job, bound),
	).Scan(&state, &attempt, &maxAttempts, &priority, &jobArgs, &errs, &finished, &leased)
	if err != nil {
		t.Fatalf("%s: assert_job %s: %v", where, a.Job, err)
	}

	check := func(field string, want, got any) {
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("%s: job %s %s = %v, want %v", where, a.Job, field, got, want)
		}
	}
	if a.State != nil {
		check("state", *a.State, state)
		terminal := slices.Contains([]string{"succeeded", "cancelled", "discarded"}, state)
		check("finished_at set", terminal, finished)
		check("lease set", state == "running", leased)
	}
	if a.Attempt != nil {
		check("attempt", *a.Attempt, attempt)
	}
	if a.MaxAttempts != nil {
		check("max_attempts", *a.MaxAttempts, maxAttempts)
	}
	if a.Priority != nil {
		check("priority", *a.Priority, priority)
	}
	if a.Args != nil {
		check("args", a.Args, any(jobArgs))
	}
	if a.Errors != nil {
		messages := make([]string, 0, len(errs))
		for _, e := range errs {
			messages = append(messages, e.Message)
		}
		check("errors", *a.Errors, messages)
	}
}
