package metrics_test

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/wilmer-FP/pgconveyor"
	"github.com/wilmer-FP/pgconveyor/metrics"
)

// The Python tests check that their metrics are the same, with the same files.
func TestScrapeMatchesTheContract(t *testing.T) {
	encoded, err := os.ReadFile("../contract/metrics/attempts.json")
	if err != nil {
		t.Fatal(err)
	}
	var attempts []struct {
		Queue, Kind, Outcome string
		DurationSeconds      float64 `json:"duration_seconds"`
		NoHandler            bool    `json:"no_handler"`
	}
	if err := json.Unmarshal(encoded, &attempts); err != nil {
		t.Fatal(err)
	}

	registry := prometheus.NewRegistry()
	observe := metrics.NewObserver(registry)
	for _, a := range attempts {
		attempt := pgconveyor.Attempt{
			Queue: a.Queue, Kind: a.Kind, Outcome: pgconveyor.Outcome(a.Outcome),
			Duration: time.Duration(a.DurationSeconds * float64(time.Second)),
		}
		if a.NoHandler {
			attempt.Err = pgconveyor.ErrNoHandler
		}
		observe(attempt)
	}

	scrape, err := os.Open("../contract/metrics/scrape.prom")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = scrape.Close() }()
	if err := testutil.GatherAndCompare(registry, scrape); err != nil {
		t.Fatal(err)
	}
}

func TestObserversOfOneProcessMustBeShared(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics.NewObserver(registry)
	defer func() {
		if recover() == nil {
			t.Fatal("a second observer in the same registry did not panic")
		}
	}()
	metrics.NewObserver(registry)
}
