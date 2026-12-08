package worker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"osint-engine/internal/queue"
)

func TestPoolModuleRegisterUnregisterAndExecute(t *testing.T) {
	pool := NewPool(4, 2*time.Second, nil)

	var count atomic.Int32
	mod := NewModuleFunc("inc", func(ctx context.Context, payload json.RawMessage) error {
		count.Add(1)
		return nil
	})

	if err := pool.RegisterModule(mod); err != nil {
		t.Fatalf("RegisterModule() error = %v", err)
	}
	if err := pool.RegisterModule(mod); !errors.Is(err, ErrModuleExists) {
		t.Fatalf("duplicate RegisterModule() error = %v, want ErrModuleExists", err)
	}
	if !pool.HasModule("inc") {
		t.Fatalf("HasModule(inc) = false, want true")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		err := pool.Submit(ctx, Task{
			Job: queue.Job{ID: "job", Type: "inc"},
			OnDone: func(_ context.Context, _ Task, err error) {
				defer wg.Done()
				if err != nil {
					t.Errorf("unexpected task error: %v", err)
				}
			},
		})
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}
	}
	wg.Wait()

	if count.Load() != 10 {
		t.Fatalf("count = %d, want 10", count.Load())
	}

	if !pool.UnregisterModule("inc") {
		t.Fatalf("UnregisterModule(inc) = false, want true")
	}
	if pool.HasModule("inc") {
		t.Fatalf("HasModule(inc) = true after unregister")
	}

	var doneErr error
	var errWg sync.WaitGroup
	errWg.Add(1)
	if err := pool.Submit(ctx, Task{
		Job: queue.Job{ID: "missing", Type: "inc"},
		OnDone: func(_ context.Context, _ Task, err error) {
			defer errWg.Done()
			doneErr = err
		},
	}); err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	errWg.Wait()

	if !errors.Is(doneErr, ErrUnknownModule) {
		t.Fatalf("doneErr = %v, want ErrUnknownModule", doneErr)
	}

	pool.Shutdown()
	if err := pool.Submit(ctx, Task{}); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Submit after Shutdown() = %v, want ErrPoolClosed", err)
	}
}

func TestPoolPanicRecoveryAndTimeout(t *testing.T) {
	pool := NewPool(2, 50*time.Millisecond, nil)

	_ = pool.RegisterModule(NewModuleFunc("panic", func(ctx context.Context, _ json.RawMessage) error {
		panic("boom")
	}))
	_ = pool.RegisterModule(NewModuleFunc("slow", func(ctx context.Context, _ json.RawMessage) error {
		<-ctx.Done()
		return ctx.Err()
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)

	var wg sync.WaitGroup
	wg.Add(2)

	var panicErr, slowErr error
	_ = pool.Submit(ctx, Task{
		Job: queue.Job{ID: "p", Type: "panic"},
		OnDone: func(_ context.Context, _ Task, err error) {
			defer wg.Done()
			panicErr = err
		},
	})
	_ = pool.Submit(ctx, Task{
		Job: queue.Job{ID: "s", Type: "slow"},
		OnDone: func(_ context.Context, _ Task, err error) {
			defer wg.Done()
			slowErr = err
		},
	})

	wg.Wait()
	pool.Shutdown()

	if panicErr == nil {
		t.Errorf("expected panicErr != nil")
	}
	if !errors.Is(slowErr, context.DeadlineExceeded) {
		t.Errorf("slowErr = %v, want context.DeadlineExceeded", slowErr)
	}
}
