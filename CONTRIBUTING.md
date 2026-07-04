# Contributing to Pipelines

> Guide for AI agents and humans modifying the library. If you are only **using** the library, read `AGENTS.md` instead.

## Project Structure

```
pipelines/
├── pipeline/
│   ├── components.go      # Core pipeline primitives
│   └── benchmark_test.go  # Performance benchmarks
├── cmd/example/
│   ├── main.go            # Example pipeline orchestration
│   └── functions.go       # Example transform functions
├── pkg/                   # Reserved for future packages
├── AGENTS.md              # Public-facing agent guide
├── CONTRIBUTING.md        # This file
├── go.mod                 # Go 1.26.4
└── .zed/
    ├── PROJECT.md         # Design notes
    └── IDEAS.md           # Planned improvements
```

## Core Components (signatures)

All public functions live in `pipeline/components.go`.

| Component | Signature |
|-----------|-----------|
| `Recieve` | `func Recieve[T any](in <-chan T) (T, bool)` |
| `CancelOrRecieve` | `func CancelOrRecieve[T any](ctx context.Context, in <-chan T) (val T, ok bool)` |
| `CancelOrSend` | `func CancelOrSend[T any](ctx context.Context, ch chan<- T, val T) bool` |
| `Pipe` | `func Pipe[X, Y any](ctx context.Context, inCh <-chan X, fn func(in X) (Y, error), numWorkers int) (<-chan Y, <-chan error)` |
| `Fork` | `func Fork[T any](in <-chan T, nrForks int) []<-chan T` |
| `Join` | `func Join[T any](in ...<-chan T) chan T` |

Note: `Recieve` and `CancelOrRecieve` are exported as-spelled (legacy names). Renaming is tracked in `IDEAS.md`.

## Implementation Details

### Context Cancellation

- **All long-running operations must respect `context.Context`.**
- Channel operations inside workers should use `CancelOrRecieve` / `CancelOrSend` instead of bare `<-ch` / `ch<-`, so cancellation is observed promptly.
- Workers must check `ctx.Done()` before any blocking call that does not use the cancellable helpers.

### Channel Lifecycle

- Channels are currently **unbuffered** — see `IDEAS.md` for the buffering work.
- Producers are responsible for closing their output channels once they are done producing.
- Consumers detect closure with the comma-ok idiom: `val, ok := <-ch`.

### Worker Pools (Pipe)

- `Pipe` spawns exactly `numWorkers` goroutines, coordinated via `sync.WaitGroup`.
- Each worker loops: receive from `inCh`, apply `fn`, send value or error to the appropriate output channel.
- The value and error output channels are closed once **all** workers have exited.

### Fan-out / Fan-in

- `Fork` uses one broadcasting goroutine per output channel so that a slow consumer does not block fast ones.
- `Join` uses one consumer goroutine per input channel; values are interleaved into the single output channel with no ordering guarantees.

## Adding or Modifying Components

### Add a New Pipeline Component

1. Define the function in `pipeline/components.go`.
2. Use generics where it improves clarity: `func Name[T any](...) ...`
3. Take `context.Context` as the first parameter for any long-running or blocking function.
4. Return receive-only channels (`<-chan T`) to callers when the channel is produced internally.
5. Add a benchmark to `pipeline/benchmark_test.go` mirroring the existing `Benchmark*` style.
6. If the component changes the public surface, update `AGENTS.md` (consumer view) and `PROJECT.md` (design notes).

### Modify Existing Components

- Preserve backward compatibility for any exported function signature. Add a new function rather than changing an existing one.
- Re-verify context cancellation paths after any change to worker loops or channel operations.
- Re-run benchmarks; update `benchmark_test.go` if performance characteristics shift.

## Code Style

- **Go 1.26+ features are encouraged** — e.g. `for range numWorkers` instead of `for i := 0; i < n; i++`.
- Prefer `sync.WaitGroup.Go(...)` over the manual `wg.Add(1)` / `go func() { defer wg.Done(); ... }()` pattern.
- Errors from transform functions must be propagated to the error channel; never swallow them.
- Use generic type parameters for type safety in any component that is type-agnostic.

## Testing

```bash
go test ./pipeline/
go test -bench=. ./pipeline/
```

Every new component should have at least one benchmark and (where practical) a unit test exercising the cancellation path.

## Planned Improvements

See `.zed/IDEAS.md` for the current backlog, including:
- Researching ring buffers vs. Go channel buffers
- Adding buffer parameters to channels
- Parametrizing benchmarks by buffer size
