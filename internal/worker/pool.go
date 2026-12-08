package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"osint-engine/internal/queue"
)

var ErrPoolClosed = errors.New("worker pool is closed")

// Task binds a parsed Job with its raw Redis representation and completion callback.
type Task struct {
	Raw    string
	Job    queue.Job
	OnDone func(ctx context.Context, task Task, err error)
}

// Pool executes Tasks concurrently using a fixed number of worker goroutines.
type Pool struct {
	workerCount int
	jobTimeout  time.Duration
	dispatcher  *Dispatcher
	logger      *slog.Logger

	jobs      chan Task
	stopCh    chan struct{}
	stopOnce  sync.Once
	startOnce sync.Once
	wg        sync.WaitGroup
}

func NewPool(workerCount int, jobTimeout time.Duration, logger *slog.Logger) *Pool {
	if workerCount < 1 {
		workerCount = 1
	}
	if jobTimeout <= 0 {
		jobTimeout = 30 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Pool{
		workerCount: workerCount,
		jobTimeout:  jobTimeout,
		dispatcher:  NewDispatcher(),
		logger:      logger,
		jobs:        make(chan Task, workerCount*2),
		stopCh:      make(chan struct{}),
	}
}

func (p *Pool) RegisterModule(m Module) error {
	return p.dispatcher.Register(m)
}

func (p *Pool) ReplaceModule(m Module) error {
	return p.dispatcher.Replace(m)
}

func (p *Pool) UnregisterModule(name string) bool {
	return p.dispatcher.Unregister(name)
}

func (p *Pool) HasModule(name string) bool {
	return p.dispatcher.Has(name)
}

func (p *Pool) ListModules() []string {
	return p.dispatcher.List()
}

// Start launches the fixed worker goroutines.
func (p *Pool) Start(ctx context.Context) {
	p.startOnce.Do(func() {
		for i := 0; i < p.workerCount; i++ {
			p.wg.Add(1)
			go p.runWorker(ctx, i+1)
		}
		p.logger.Info("worker pool started", "workers", p.workerCount, "modules", p.ListModules())
	})
}

// Submit enqueues a task for execution by the worker pool.
func (p *Pool) Submit(ctx context.Context, task Task) error {
	select {
	case <-p.stopCh:
		return ErrPoolClosed
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	select {
	case <-p.stopCh:
		return ErrPoolClosed
	case <-ctx.Done():
		return ctx.Err()
	case p.jobs <- task:
		return nil
	}
}

// Shutdown stops accepting new tasks and waits for all workers to drain buffered tasks.
func (p *Pool) Shutdown() {
	p.stopOnce.Do(func() {
		close(p.stopCh)
	})
	p.wg.Wait()
	p.logger.Info("worker pool stopped")
}

func (p *Pool) runWorker(ctx context.Context, workerID int) {
	defer p.wg.Done()

	for {
		select {
		case <-p.stopCh:
			for {
				select {
				case task := <-p.jobs:
					p.executeTask(ctx, workerID, task)
				default:
					return
				}
			}
		case task := <-p.jobs:
			p.executeTask(ctx, workerID, task)
		}
	}
}

func (p *Pool) executeTask(parentCtx context.Context, workerID int, task Task) {
	jobCtx, cancel := context.WithTimeout(parentCtx, p.jobTimeout)
	defer cancel()

	var execErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				execErr = fmt.Errorf("panic recovered in worker %d: %v", workerID, r)
			}
		}()
		execErr = p.dispatcher.Dispatch(jobCtx, task.Job)
	}()

	if execErr != nil {
		p.logger.Error("job execution failed",
			"worker_id", workerID,
			"job_id", task.Job.ID,
			"job_type", task.Job.Type,
			"attempt", task.Job.Attempt,
			"error", execErr,
		)
	}

	if task.OnDone != nil {
		doneCtx, doneCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer doneCancel()
		task.OnDone(doneCtx, task, execErr)
	}
}
