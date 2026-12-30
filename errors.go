package pgconveyor

import (
	"errors"
	"math/rand/v2"
	"time"
)

// ErrJobLost is the cause of a handler's context when the worker no longer
// owns the job: another worker reclaimed it after the lease expired, the job
// was cancelled, or the lease could not be renewed in time. Read it with
// context.Cause. The handler's result is ignored in that case.
var ErrJobLost = errors.New("pgconveyor: job lost")

// ErrWorkerStopped is the cause of a handler's context when the worker is
// shutting down. The job is left running and is reclaimed after its lease
// expires.
var ErrWorkerStopped = errors.New("pgconveyor: worker stopped")

// ErrNoHandler is wrapped by the failure of a job whose kind has no handler in
// the worker that claimed it.
var ErrNoHandler = errors.New("no handler registered")

type cancelError struct{ err error }

func (e *cancelError) Error() string {
	if e.err == nil {
		return "cancelled by handler"
	}
	return e.err.Error()
}

func (e *cancelError) Unwrap() error { return e.err }

// Cancel tells the worker to discard the job without retrying, recording
// err. Use it for failures that no retry can fix, such as invalid input.
func Cancel(err error) error {
	return &cancelError{err: err}
}

type retryInError struct {
	delay time.Duration
	err   error
}

func (e *retryInError) Error() string {
	if e.err == nil {
		return "retry requested by handler"
	}
	return e.err.Error()
}

func (e *retryInError) Unwrap() error { return e.err }

// RetryIn tells the worker to retry the job after delay instead of the
// default backoff, recording err. The job is still discarded once it runs
// out of attempts.
func RetryIn(delay time.Duration, err error) error {
	return &retryInError{delay: max(delay, 0), err: err}
}

const (
	backoffBase = 5 * time.Second
	backoffMax  = time.Hour
)

// backoff returns the delay before retrying after the given attempt failed:
// min(1h, 5s * 2^(attempt-1)) scaled by a uniform factor in [0.5, 1), so
// that jobs failing together do not retry together.
func backoff(attempt int, random func() float64) time.Duration {
	delay := backoffMax
	if shift := attempt - 1; shift < 10 { // 5s * 2^10 already exceeds 1h
		delay = min(backoffMax, backoffBase<<max(shift, 0))
	}
	return time.Duration(float64(delay) * (0.5 + 0.5*random()))
}

func defaultBackoff(attempt int) time.Duration {
	return backoff(attempt, rand.Float64)
}
