package redis

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"osint-engine/internal/worker"
)

type mockQueueClient struct {
	mu    sync.Mutex
	lists map[string][]string
	wake  chan struct{}
}

func newMockQueueClient() *mockQueueClient {
	return &mockQueueClient{
		lists: make(map[string][]string),
		wake:  make(chan struct{}, 4),
	}
}

func (m *mockQueueClient) LMove(_ context.Context, source, destination, _, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	src := m.lists[source]
	if len(src) == 0 {
		return "", ErrQueueEmpty
	}
	val := src[0]
	m.lists[source] = src[1:]
	m.lists[destination] = append(m.lists[destination], val)
	return val, nil
}

func (m *mockQueueClient) LRem(_ context.Context, key string, _ int64, value any) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	target, _ := value.(string)
	src := m.lists[key]
	for i, item := range src {
		if item == target {
			m.lists[key] = append(src[:i], src[i+1:]...)
			break
		}
	}
	return nil
}

func (m *mockQueueClient) RPush(_ context.Context, key string, values ...any) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, v := range values {
		m.lists[key] = append(m.lists[key], v.(string))
	}
	return nil
}

func (m *mockQueueClient) SubscribeWakeup(_ context.Context, _ string) (<-chan struct{}, func() error, error) {
	return m.wake, func() error { return nil }, nil
}

func (m *mockQueueClient) len(key string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.lists[key])
}

func TestConsumerDrainsOnWakeupAndMovesFailedToDLQ(t *testing.T) {
	client := newMockQueueClient()
	_ = client.RPush(context.Background(), "q",
		`{"id":"1","type":"ok","payload":{}}`,
		`{"id":"2","type":"fail","payload":{},"max_retries":0}`,
		`{"id":"3","type":"ok","payload":{}}`,
	)

	pool := worker.NewPool(2, 2*time.Second, nil)
	var okCount atomic.Int32
	_ = pool.RegisterModule(worker.NewModuleFunc("ok", func(_ context.Context, _ json.RawMessage) error {
		okCount.Add(1)
		return nil
	}))
	_ = pool.RegisterModule(worker.NewModuleFunc("fail", func(_ context.Context, _ json.RawMessage) error {
		return errors.New("boom")
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)

	consumer := NewConsumer(client, pool, ConsumerOptions{
		PubSubChannel: "ch",
		QueueKey:      "q",
		ProcessingKey: "proc",
		DLQKey:        "dlq",
	}, nil)

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- consumer.Run(ctx)
	}()

	// Wait until all 3 jobs are processed
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if okCount.Load() == 2 && client.len("dlq") == 1 && client.len("proc") == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	<-doneCh
	pool.Shutdown()

	if okCount.Load() != 2 {
		t.Fatalf("okCount = %d, want 2", okCount.Load())
	}
	if client.len("q") != 0 {
		t.Fatalf("queue len = %d, want 0", client.len("q"))
	}
	if client.len("proc") != 0 {
		t.Fatalf("processing len = %d, want 0", client.len("proc"))
	}
	if client.len("dlq") != 1 {
		t.Fatalf("dlq len = %d, want 1", client.len("dlq"))
	}
}
