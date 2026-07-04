package pipeline

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
)

// DeterministicDouble is a test helper that doubles without sleep or random errors
func DeterministicDouble(in int) (int, error) {
	return 2 * in, nil
}

// DeterministicHalve is a test helper that halves without random errors
func DeterministicHalve(in int) (int, error) {
	return in / 2, nil
}

// CountingSource generates a limited number of integers for benchmarking
func CountingSource(ctx context.Context, count int) <-chan int {
	ch := make(chan int)
	go func() {
		defer close(ch)
		for i := range count {
			if !CancelOrSend(ctx, ch, i) {
				return
			}
		}
	}()
	return ch
}

// BenchmarkPipeline benchmarks the complete pipeline: Source -> Fork -> Pipe -> Join
func BenchmarkPipeline(b *testing.B) {
	numItems := b.N
	b.Run(fmt.Sprintf("items=%d", numItems), func(b *testing.B) {
		for b.Loop() {
			ctx, cancel := context.WithCancel(context.Background())

			ch := CountingSource(ctx, numItems)
			chans := Fork(ch, 2)
			ch1, errCh1 := Pipe(ctx, chans[0], DeterministicDouble, 10)
			ch2, errCh2 := Pipe(ctx, chans[1], DeterministicHalve, 1)
			outCh := Join(ch1, ch2)
			errCh := Join(errCh1, errCh2)

			// var count atomic.Int64
			done := make(chan struct{})
			go func() {
				defer close(done)
				for {
					select {
					case _, ok := <-outCh:
						if !ok {
							return
						}
						// count.Add(1)
					case _, ok := <-errCh:
						if !ok {
							return
						}
					}
				}
			}()

			<-done
			cancel()
		}
	})
}

// BenchmarkPipeWorkers benchmarks Pipe with different worker configurations
func BenchmarkPipeWorkers(b *testing.B) {
	numItems := 1000
	for _, workers := range []int{1, 5, 10, 50} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			for b.Loop() {
				ctx, cancel := context.WithCancel(context.Background())

				ch := CountingSource(ctx, numItems)
				outCh, errCh := Pipe(ctx, ch, DeterministicDouble, workers)

				done := make(chan struct{})
				go func() {
					defer close(done)
					for {
						select {
						case _, ok := <-outCh:
							if !ok {
								return
							}
						case _, ok := <-errCh:
							if !ok {
								return
							}
						}
					}
				}()

				<-done
				cancel()
			}
		})
	}
}

// BenchmarkFork benchmarks the Fork component with different fan-out factors
func BenchmarkFork(b *testing.B) {
	numItems := 1000
	for _, forks := range []int{2, 4, 8} {
		b.Run(fmt.Sprintf("forks=%d", forks), func(b *testing.B) {
			for b.Loop() {
				ctx, cancel := context.WithCancel(context.Background())

				ch := CountingSource(ctx, numItems)
				chans := Fork(ch, forks)

				// Consume from all forks
				done := make(chan struct{}, forks)
				for i := range forks {
					go func(idx int) {
						defer func() { done <- struct{}{} }()
						for range chans[idx] {
						}
					}(i)
				}

				// Wait for all consumers
				for range forks {
					<-done
				}
				cancel()
			}
		})
	}
}

// BenchmarkJoin benchmarks the Join component with different fan-in factors
func BenchmarkJoin(b *testing.B) {
	numItems := 1000
	for _, joins := range []int{2, 4, 8} {
		b.Run(fmt.Sprintf("joins=%d", joins), func(b *testing.B) {
			for b.Loop() {
				ctx, cancel := context.WithCancel(context.Background())

				// Create multiple source channels
				chans := make([]<-chan int, joins)
				for i := range joins {
					chans[i] = CountingSource(ctx, numItems/joins)
				}

				outCh := Join(chans...)

				var count atomic.Int64
				for range outCh {
					count.Add(1)
				}
				cancel()
			}
		})
	}
}

// BenchmarkCancelOrReceive benchmarks the context-aware receive helper
func BenchmarkCancelOrReceive(b *testing.B) {
	ch := make(chan int, b.N)
	for i := range b.N {
		ch <- i
	}
	close(ch)

	ctx := context.Background()
	b.ResetTimer()

	for b.Loop() {
		_, _ = CancelOrRecieve(ctx, ch)
	}
}

// BenchmarkCancelOrSend benchmarks the context-aware send helper
func BenchmarkCancelOrSend(b *testing.B) {
	ch := make(chan int, b.N)
	ctx := context.Background()
	b.ResetTimer()

	for i := range b.N {
		CancelOrSend(ctx, ch, i)
	}
}

// BenchmarkPipeBatched benchmarks PipeBatched across batchSize values and
// includes a Pipe baseline at equivalent total in-flight counts. The number of
// outer workers in PipeBatched is fixed internally; only batchSize is tunable.
func BenchmarkPipeBatched(b *testing.B) {
	numItems := 1000
	batchSizes := []int{1, 2, 5, 10, 20, 50, 100}

	consume := func(outCh <-chan int, errCh <-chan error) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case _, ok := <-outCh:
					if !ok {
						return
					}
				case _, ok := <-errCh:
					if !ok {
						return
					}
				}
			}
		}()
		<-done
	}

	for _, batchSize := range batchSizes {
		b.Run(fmt.Sprintf("PipeBatched/batch=%d", batchSize), func(b *testing.B) {
			for b.Loop() {
				ctx, cancel := context.WithCancel(context.Background())
				ch := CountingSource(ctx, numItems)
				outCh, errCh := PipeBatched(ctx, ch, DeterministicDouble, batchSize)
				consume(outCh, errCh)
				cancel()
			}
		})

		b.Run(fmt.Sprintf("Pipe/workers=%d", batchSize), func(b *testing.B) {
			for b.Loop() {
				ctx, cancel := context.WithCancel(context.Background())
				ch := CountingSource(ctx, numItems)
				outCh, errCh := Pipe(ctx, ch, DeterministicDouble, batchSize)
				consume(outCh, errCh)
				cancel()
			}
		})
	}
}
