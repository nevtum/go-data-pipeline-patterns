# Agent Guidelines for Pipelines

> Quick reference for AI agents using this Go pipeline library.

## What This Project Is

A small Go library for building concurrent data processing pipelines. It exposes composable building blocks for the **fan-out → process → fan-in** pattern, all backed by channels and goroutines with full `context.Context` cancellation.

- **Language:** Go 1.26.4
- **Pattern:** Fan-out (Fork) → Process (Pipe) → Fan-in (Join)

## Core Components

| Component | What it does |
|-----------|--------------|
| `Pipe[X, Y]` | Transforms values concurrently using a configurable worker pool; returns separate value and error channels. |
| `PipeBatched[X, Y]` | Like `Pipe`, but workers accumulate batches of `batchSize` items and process them in parallel via sub-goroutines. Higher peak throughput at the cost of per-item latency up to one batch. The number of outer workers is fixed internally; tune `batchSize` to control total in-flight parallelism. |
| `Fork[T]` | Broadcasts each value from one input channel to N output channels (fan-out). |
| `Join[T]` | Merges N input channels into a single output channel (fan-in). |
| `CancelOrRecieve` | Receives from a channel, returning early if the context is cancelled. |
| `CancelOrSend` | Sends to a channel, returning early if the context is cancelled. |
| `Recieve` | Plain (non-cancellable) channel receive with explicit closed-channel detection. |

All operations respect `context.Context`; cancelling the context propagates cleanly through every stage.

## Example Pipeline

```
Source → Fork (2x) → PipeBatched (Double, batch=10) ─┐
              ↘ Pipe (Halve, 5 workers) ───────────────→ Join → Output
```

`Pipe` is also available for non-batched parallel transforms (e.g. `Pipe (Double, 20 workers)`), and is benchmarked side-by-side with `PipeBatched` in `pipeline/benchmark_test.go`.

A complete working example lives in `cmd/example/`. It demonstrates source generation, fan-out, parallel processing with different worker counts, fan-in, and joined error handling.

## Run the Tests

```bash
go test ./pipeline/
go test -bench=. ./pipeline/
```

## Where to Look Next

- **`PROJECT.md`** — detailed design notes and component behavior.
- **`cmd/example/`** — runnable demonstration of the library.
- **`CONTRIBUTING.md`** — only if you are modifying the library itself.
