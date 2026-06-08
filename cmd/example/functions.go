package main

import (
	"context"
	"errors"
	"math/rand"
	"pipelines/pipeline"
	"time"
)

func Double(in int) (int, error) {
	time.Sleep(200 * time.Millisecond)
	if rand.Float64() <= 0.1 {
		return 0, errors.New("a random error in Double function")
	}
	return 2 * in, nil
}

func Halve(in int) (int, error) {
	if rand.Float64() <= 0.05 {
		return 0, errors.New("a random error in Halve function")
	}
	return in / 2, nil
}

func Source(ctx context.Context) <-chan int {
	ch := make(chan int)
	i := 0

	go func() {
		defer close(ch)
		for {
			if !pipeline.CancelOrSend(ctx, ch, i) {
				return
			}
			i += 2
		}
	}()

	return ch
}
