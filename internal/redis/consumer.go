package redis

import (
	"context"
	"errors"
	"log/slog"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"osint-engine/internal/queue"
	"osint-engine/internal/worker"
)

var ErrQueueEmpty = errors.New("queue empty")

// QueueClient abstracts Redis list and Pub/Sub operations for testability.
type QueueClient interface {
	LMove(ctx context.Context, source, destination, srcpos, destpos string) (string, error)
	LRem(ctx context.Context, key string, count int64, value any) error
	RPush(ctx context.Context, key string, values ...any) error
	SubscribeWakeup(ctx context.Context, channel string) (<-chan struct{}, func() error, error)
}

// ClientAdapter adapts *goredis.Client to QueueClient.
type ClientAdapter struct {
	client *goredis.Client
}

func NewClientAdapter(client *goredis.Client) *ClientAdapter {
	return &ClientAdapter{client: client}
}

func (a *ClientAdapter) LMove(ctx context.Context, source, destination, srcpos, destpos string) (string, error) {
	val, err := a.client.LMove(ctx, source, destination, srcpos, destpos).Result()
	if errors.Is(err, goredis.Nil) {
		return "", ErrQueueEmpty
	}
	return val, err
}

func (a *ClientAdapter) LRem(ctx context.Context, key string, count int64, value any) error {
	return a.client.LRem(ctx, key, count, value).Err()
}

func (a *ClientAdapter) RPush(ctx context.Context, key string, values ...any) error {
	return a.client.RPush(ctx, key, values...).Err()
}

func (a *ClientAdapter) SubscribeWakeup(ctx context.Context, channel string) (<-chan struct{}, func() error, error) {
	pubsub := a.client.Subscribe(ctx, channel)
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return nil, nil, err
	}

	ch := make(chan struct{}, 1)
	go func() {
		defer close(ch)
		msgCh := pubsub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-msgCh:
				if !ok {
					return
				}
				select {
				case ch <- struct{}{}:
				default:
				}
			}
		}
	}()

	return ch, pubsub.Close, nil
}

// ConsumerOptions configures keys and retry behavior for Consumer.
type ConsumerOptions struct {
	PubSubChannel     string
	QueueKey          string
	ProcessingKey     string
	DLQKey            string
	DrainPollInterval time.Duration
	ReconnectBackoff  time.Duration
}

// Consumer listens for Pub/Sub wake-up signals and sequentially drains the Redis job queue into a WorkerPool.
type Consumer struct {
	client QueueClient
	pool   *worker.Pool
	opts   ConsumerOptions
	logger *slog.Logger

	triggerCh chan struct{}
}

func NewConsumer(client QueueClient, pool *worker.Pool, opts ConsumerOptions, logger *slog.Logger) *Consumer {
	if opts.ReconnectBackoff <= 0 {
		opts.ReconnectBackoff = 2 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Consumer{
		client:    client,
		pool:      pool,
		opts:      opts,
		logger:    logger,
		triggerCh: make(chan struct{}, 1),
	}
}

// Run starts the Pub/Sub subscriber and queue drain loop until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) error {
	go c.subscribeLoop(ctx)

	// Drain immediately on startup so jobs queued while offline are not missed.
	c.signalWakeup()

	var ticker *time.Ticker
	var tickCh <-chan time.Time
	if c.opts.DrainPollInterval > 0 {
		ticker = time.NewTicker(c.opts.DrainPollInterval)
		defer ticker.Stop()
		tickCh = ticker.C
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.triggerCh:
			c.drainQueue(ctx)
		case <-tickCh:
			c.drainQueue(ctx)
		}
	}
}

func (c *Consumer) signalWakeup() {
	select {
	case c.triggerCh <- struct{}{}:
	default:
	}
}

func (c *Consumer) subscribeLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}

		ch, closeSub, err := c.client.SubscribeWakeup(ctx, c.opts.PubSubChannel)
		if err != nil {
			c.logger.Error("pubsub subscribe failed, retrying", "channel", c.opts.PubSubChannel, "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(c.opts.ReconnectBackoff):
				continue
			}
		}

		c.logger.Info("pubsub subscribed", "channel", c.opts.PubSubChannel)
		// Drain on (re)connect in case signals arrived while disconnected.
		c.signalWakeup()

	readLoop:
		for {
			select {
			case <-ctx.Done():
				_ = closeSub()
				return
			case _, ok := <-ch:
				if !ok {
					_ = closeSub()
					c.logger.Warn("pubsub channel closed, reconnecting", "channel", c.opts.PubSubChannel)
					break readLoop
				}
				c.signalWakeup()
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(c.opts.ReconnectBackoff):
		}
	}
}

func (c *Consumer) drainQueue(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}

		raw, err := c.client.LMove(ctx, c.opts.QueueKey, c.opts.ProcessingKey, "LEFT", "RIGHT")
		if errors.Is(err, ErrQueueEmpty) {
			return
		}
		if err != nil {
			c.logger.Error("failed to pop job from queue", "queue", c.opts.QueueKey, "error", err)
			return
		}

		job, parseErr := queue.ParseJob(raw)
		if parseErr != nil {
			c.logger.Error("invalid job payload, moving to dlq", "error", parseErr)
			_ = c.moveToDLQ(ctx, raw)
			continue
		}

		task := worker.Task{
			Raw:    raw,
			Job:    job,
			OnDone: c.handleTaskDone,
		}

		if err := c.pool.Submit(ctx, task); err != nil {
			// Restore job back to queue head if shutting down or submit failed.
			_ = c.client.RPush(context.Background(), c.opts.QueueKey, raw)
			_ = c.client.LRem(context.Background(), c.opts.ProcessingKey, 1, raw)
			return
		}
	}
}

func (c *Consumer) handleTaskDone(ctx context.Context, task worker.Task, execErr error) {
	if err := c.client.LRem(ctx, c.opts.ProcessingKey, 1, task.Raw); err != nil {
		c.logger.Error("failed to remove job from processing list", "job_id", task.Job.ID, "error", err)
	}

	if execErr == nil {
		return
	}

	if task.Job.Attempt < task.Job.MaxRetries {
		nextJob := task.Job
		nextJob.Attempt++
		encoded, err := nextJob.Marshal()
		if err == nil {
			if pushErr := c.client.RPush(ctx, c.opts.QueueKey, encoded); pushErr == nil {
				c.signalWakeup()
				return
			}
		}
	}

	if c.opts.DLQKey != "" {
		_ = c.client.RPush(ctx, c.opts.DLQKey, task.Raw)
	}
}

func (c *Consumer) moveToDLQ(ctx context.Context, raw string) error {
	_ = c.client.LRem(ctx, c.opts.ProcessingKey, 1, raw)
	if c.opts.DLQKey == "" {
		return nil
	}
	return c.client.RPush(ctx, c.opts.DLQKey, raw)
}
