package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"osint-engine/internal/queue"
	"osint-engine/internal/worker"
)

type memoryStore struct {
	mu   sync.Mutex
	data map[string]Manifest
}

func newMemoryStore() *memoryStore {
	return &memoryStore{data: make(map[string]Manifest)}
}

func (s *memoryStore) Save(_ context.Context, m Manifest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[m.Name] = m
	return nil
}

func (s *memoryStore) Delete(_ context.Context, name string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.data[name]
	delete(s.data, name)
	return ok, nil
}

func (s *memoryStore) ListAll(_ context.Context) ([]Manifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Manifest, 0, len(s.data))
	for _, v := range s.data {
		out = append(out, v)
	}
	return out, nil
}

func TestManagerInstallReplaceAndUninstallZeroDowntime(t *testing.T) {
	var v1Hits, v2Hits atomic.Int32
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v1Hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v2Hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv2.Close()

	pool := worker.NewPool(2, 2*time.Second, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)
	defer pool.Shutdown()

	store := newMemoryStore()
	mgr := NewManager(pool, store, 2*time.Second, nil)

	// 1. Install v1 while pool is running
	replaced, err := mgr.Install(ctx, Manifest{
		Name:     "whois_lookup",
		Kind:     KindHTTP,
		Version:  "1.0.0",
		Endpoint: srv1.URL,
	})
	if err != nil || replaced {
		t.Fatalf("Install v1 = (%v, %v), want (false, nil)", replaced, err)
	}

	runJob := func(jobID string) error {
		var wg sync.WaitGroup
		var gotErr error
		wg.Add(1)
		if err := pool.Submit(ctx, worker.Task{
			Job: queue.Job{ID: jobID, Type: "whois_lookup", Payload: json.RawMessage(`{"domain":"example.com"}`)},
			OnDone: func(_ context.Context, _ worker.Task, err error) {
				defer wg.Done()
				gotErr = err
			},
		}); err != nil {
			return err
		}
		wg.Wait()
		return gotErr
	}

	if err := runJob("j1"); err != nil {
		t.Fatalf("runJob j1 error = %v", err)
	}
	if v1Hits.Load() != 1 {
		t.Fatalf("v1Hits = %d, want 1", v1Hits.Load())
	}

	// 2. Zero-downtime upgrade to v2
	replaced, err = mgr.Install(ctx, Manifest{
		Name:     "whois_lookup",
		Kind:     KindHTTP,
		Version:  "2.0.0",
		Endpoint: srv2.URL,
	})
	if err != nil || !replaced {
		t.Fatalf("Install v2 = (%v, %v), want (true, nil)", replaced, err)
	}

	if err := runJob("j2"); err != nil {
		t.Fatalf("runJob j2 error = %v", err)
	}
	if v2Hits.Load() != 1 {
		t.Fatalf("v2Hits = %d, want 1", v2Hits.Load())
	}

	// 3. Uninstall while pool is running
	removed, err := mgr.Uninstall(ctx, "whois_lookup")
	if err != nil || !removed {
		t.Fatalf("Uninstall = (%v, %v), want (true, nil)", removed, err)
	}

	if err := runJob("j3"); !errors.Is(err, worker.ErrUnknownModule) {
		t.Fatalf("runJob j3 after uninstall = %v, want ErrUnknownModule", err)
	}
}
