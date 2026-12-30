package pgconveyor

import "time"

// Outcome says how an attempt at a job ended.
type Outcome string

const (
	// OutcomeSucceeded means that the job is done.
	OutcomeSucceeded Outcome = "succeeded"
	// OutcomeRetried means that the attempt failed and the job will run again.
	OutcomeRetried Outcome = "retried"
	// OutcomeDiscarded means that the attempt failed and was the last one.
	OutcomeDiscarded Outcome = "discarded"
	// OutcomeLost means that the result was not recorded: the job was
	// cancelled, another worker took it after its lease expired, or the
	// database could not be reached.
	OutcomeLost Outcome = "lost"
	// OutcomeInterrupted means that the worker stopped before the handler
	// finished. The job runs again after its lease expires.
	OutcomeInterrupted Outcome = "interrupted"
)

// Attempt describes an attempt that has ended. See WorkerConfig.OnAttempt.
type Attempt struct {
	JobID int64
	Queue string
	Kind  string
	// Number is 1 for the first attempt at the job.
	Number  int
	Outcome Outcome
	// Duration is the time spent in the handler.
	Duration time.Duration
	// Err is what the handler returned. It wraps ErrNoHandler if there was no
	// handler for Kind.
	Err error
}
