package main

import (
	"context"
	"fmt"
	"pipelines/pipeline"
	"time"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	_ = cancel

	ch := Source(ctx)
	chans := pipeline.Fork(ch, 2)
	ch1, errCh1 := pipeline.PipeBatched(ctx, chans[0], Double, 10)
	ch2, errCh2 := pipeline.Pipe(ctx, chans[1], Halve, 5)
	outCh := pipeline.Join(ch1, ch2)
	errCh := pipeline.Join(errCh1, errCh2)

	go func() {
		for {
			select {
			case val := <-outCh:
				fmt.Printf("outCh value is %v\n", val)
			case err := <-errCh:
				fmt.Printf("an error occurred: %v\n", err)
			}
		}
	}()

	<-ctx.Done()
	fmt.Println("Done!")
}
