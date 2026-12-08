package pgconveyor

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

type testArgs struct {
	ImageID string `json:"image_id"`
}

func (testArgs) Kind() string { return "test.args" }

type kindArgs struct{ kind string }

func (a kindArgs) Kind() string { return a.kind }

type listArgs []int

func (listArgs) Kind() string { return "test.list" }

type badArgs struct {
	C chan int `json:"c"`
}

func (badArgs) Kind() string { return "test.bad" }

func TestBuildEnqueueParamsDefaults(t *testing.T) {
	p, err := buildEnqueueParams(testArgs{ImageID: "abc"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p.queue != DefaultQueue || p.kind != "test.args" || string(p.args) != `{"image_id":"abc"}` {
		t.Fatalf("unexpected params: %+v", p)
	}
	if p.runAt != nil || p.maxAttempts != nil || p.idempotencyKey != nil || p.priority != 0 {
		t.Fatalf("defaults must be left to the database: %+v", p)
	}
}

func TestBuildEnqueueParamsOptions(t *testing.T) {
	runAt := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	p, err := buildEnqueueParams(testArgs{}, &EnqueueOpts{
		Queue: "analysis", Priority: -3, RunAt: runAt, MaxAttempts: 2, IdempotencyKey: "image-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.queue != "analysis" || p.priority != -3 || !p.runAt.Equal(runAt) || *p.maxAttempts != 2 || *p.idempotencyKey != "image-1" {
		t.Fatalf("unexpected params: %+v", p)
	}
}

func TestBuildEnqueueParamsRejectsInvalidJobs(t *testing.T) {
	tests := []struct {
		name string
		args JobArgs
		opts *EnqueueOpts
		want string
	}{
		{"nil args", nil, nil, "args are nil"},
		{"uppercase queue", testArgs{}, &EnqueueOpts{Queue: "Analysis"}, "queue"},
		{"queue with dash", testArgs{}, &EnqueueOpts{Queue: "a-b"}, "queue"},
		{"queue starting with digit", testArgs{}, &EnqueueOpts{Queue: "1a"}, "queue"},
		{"queue of 49 characters", testArgs{}, &EnqueueOpts{Queue: strings.Repeat("a", 49)}, "queue"},
		{"empty kind", kindArgs{""}, nil, "kind"},
		{"kind of 256 characters", kindArgs{strings.Repeat("é", 256)}, nil, "kind"},
		{"args encode to an array", listArgs{1, 2}, nil, "JSON object"},
		{"args cannot be encoded", badArgs{C: make(chan int)}, nil, "encode args"},
		{"negative max attempts", testArgs{}, &EnqueueOpts{MaxAttempts: -1}, "max attempts"},
		{"max attempts beyond 32 bits", testArgs{}, &EnqueueOpts{MaxAttempts: math.MaxInt32 + 1}, "max attempts"},
		{"idempotency key of 256 characters", testArgs{}, &EnqueueOpts{IdempotencyKey: strings.Repeat("k", 256)}, "idempotency key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := buildEnqueueParams(tt.args, tt.opts)
			if !errors.Is(err, ErrInvalidJob) || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want ErrInvalidJob mentioning %q", err, tt.want)
			}
		})
	}
}

func TestBuildEnqueueParamsCountsCharactersNotBytes(t *testing.T) {
	if _, err := buildEnqueueParams(kindArgs{strings.Repeat("é", 255)}, nil); err != nil {
		t.Fatalf("255 two-byte characters rejected: %v", err)
	}
}
