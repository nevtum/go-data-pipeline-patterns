package pipeline

import (
	"context"
	"testing"
	"time"
)

// TestPipeBatchedCancels verifies that PipeBatched closes both output channels
// after its context is cancelled, even while a batch's sub-goroutines are
// in flight. A leaked goroutine (e.g. a sub-worker stuck in bwg.Wait() after
// the outer worker has already returned) would prevent the channels from
// closing, and the test's deadline would fail it.
func TestPipeBatchedCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	slow := func(in int) (int, error) {
		time.Sleep(50 * time.Millisecond)
		return in, nil
	}

	in := make(chan int)
	go func() {
		for i := range 1000 {
			in <- i
		}
	}()

	outCh, errCh := PipeBatched(ctx, in, slow, 5)

	time.Sleep(20 * time.Millisecond)
	cancel()

	deadline := time.After(2 * time.Second)
	for outCh != nil || errCh != nil {
		select {
		case _, ok := <-outCh:
			if !ok {
				outCh = nil
			}
		case _, ok := <-errCh:
			if !ok {
				errCh = nil
			}
		case <-deadline:
			t.Fatal("PipeBatched did not close both channels after cancel")
		}
	}
}

// TestPipeBatchedCancelsBeforeFirstBatch verifies that PipeBatched exits
// cleanly when the context is cancelled before any input item is received.
func TestPipeBatchedCancelsBeforeFirstBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	in := make(chan int)
	outCh, errCh := PipeBatched(ctx, in, DeterministicDouble, 8)

	cancel()
	close(in)

	deadline := time.After(2 * time.Second)
	for outCh != nil || errCh != nil {
		select {
		case _, ok := <-outCh:
			if !ok {
				outCh = nil
			}
		case _, ok := <-errCh:
			if !ok {
				errCh = nil
			}
		case <-deadline:
			t.Fatal("PipeBatched did not close both channels after cancel with empty input")
		}
	}
}

// TestPipeBatchedPropagatesErrors verifies that errors from the transform
// function are sent to the error channel and values are sent to the output
// channel, and that the channels close once all items are processed.
func TestPipeBatchedPropagatesErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	failOnOdd := func(in int) (int, error) {
		if in%2 != 0 {
			return 0, errOdd{val: in}
		}
		return in, nil
	}

	in := make(chan int)
	go func() {
		defer close(in)
		for i := range 10 {
			in <- i
		}
	}()

	outCh, errCh := PipeBatched(ctx, in, failOnOdd, 10)

	var gotValues []int
	var gotErrs []error
	deadline := time.After(2 * time.Second)
	for outCh != nil || errCh != nil {
		select {
		case v, ok := <-outCh:
			if !ok {
				outCh = nil
				continue
			}
			gotValues = append(gotValues, v)
		case e, ok := <-errCh:
			if !ok {
				errCh = nil
				continue
			}
			gotErrs = append(gotErrs, e)
		case <-deadline:
			t.Fatal("PipeBatched did not close both channels after input exhausted")
		}
	}

	if len(gotValues) != 5 {
		t.Errorf("expected 5 values, got %d: %v", len(gotValues), gotValues)
	}
	if len(gotErrs) != 5 {
		t.Errorf("expected 5 errors, got %d: %v", len(gotErrs), gotErrs)
	}
}

type errOdd struct{ val int }

func (e errOdd) Error() string { return "odd" }
