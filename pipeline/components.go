package pipeline

import (
	"context"
	"sync"
)

func Recieve[T any](in <-chan T) (T, bool) {
	val, ok := <-in
	return val, ok
}

func CancelOrRecieve[T any](ctx context.Context, in <-chan T) (val T, ok bool) {
	select {
	case <-ctx.Done():
		return val, ok
	case val, ok := <-in:
		return val, ok
	}
}

func CancelOrSend[T any](ctx context.Context, ch chan<- T, val T) bool {
	select {
	case <-ctx.Done():
		return false
	case ch <- val:
		return true
	}
}

func Pipe[X, Y any](ctx context.Context, inCh <-chan X, fn func(in X) (Y, error), numWorkers int) (<-chan Y, <-chan error) {
	outCh := make(chan Y)
	errCh := make(chan error)

	wg := sync.WaitGroup{}

	for _ = range numWorkers {
		wg.Go(func() {
			for {
				x, ok := CancelOrRecieve(ctx, inCh)
				if !ok {
					return
				}
				y, err := fn(x)

				if err != nil {
					if !CancelOrSend(ctx, errCh, err) {
						return
					}
				}
				if !CancelOrSend(ctx, outCh, y) {
					return
				}
			}
		})
	}

	go func() {
		wg.Wait()
		defer close(outCh)
		defer close(errCh)
	}()

	return outCh, errCh
}

func Fork[T any](in <-chan T, nrForks int) []<-chan T {
	chans := make([]chan T, nrForks)
	for i := range chans {
		chans[i] = make(chan T)
	}

	go func() {
		defer func() {
			for _, ch := range chans {
				close(ch)
			}
		}()

		for val := range in {
			for _, ch := range chans {
				ch <- val
			}
		}
	}()

	outs := make([]<-chan T, nrForks)
	for i, ch := range chans {
		outs[i] = ch
	}

	return outs
}

func Join[T any](in ...<-chan T) chan T {
	out := make(chan T)

	wg := sync.WaitGroup{}

	for _, ch := range in {
		wg.Go(func() {
			for {
				val, ok := Recieve(ch)
				if !ok {
					return
				}
				out <- val
			}
		})
	}

	go func() {
		wg.Wait()
		close(out)
	}()

	return out
}
