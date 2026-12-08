package pgconveyor_test

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wilmer-FP/pgconveyor"
	"github.com/wilmer-FP/pgconveyor/migrate"
)

type AnalyzeImage struct {
	ImageID string `json:"image_id"`
}

func (AnalyzeImage) Kind() string { return "dermai.analyze_image" }

// The job exists only if the transaction that inserts the analysis commits.
func ExampleClient_EnqueueTx() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://localhost/app")
	if err != nil {
		panic(err)
	}
	defer pool.Close()

	if _, err := migrate.Up(ctx, pool); err != nil { // once, at deploy time
		panic(err)
	}
	client := pgconveyor.NewClient(pool)

	tx, err := pool.Begin(ctx)
	if err != nil {
		panic(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	const imageID = "9f2c"
	// ... insert the analysis row with tx ...
	if _, err := client.EnqueueTx(ctx, tx, AnalyzeImage{ImageID: imageID}, &pgconveyor.EnqueueOpts{
		Queue:          "analysis",
		IdempotencyKey: "analysis-" + imageID,
	}); err != nil {
		panic(err)
	}
	if err := tx.Commit(ctx); err != nil {
		panic(err)
	}
}
