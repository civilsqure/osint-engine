package modules

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

type httpFetchPayload struct {
	URL     string            `json:"url"`
	Method  string            `json:"method"`
	Headers map[string]string `json:"headers"`
}

// HTTPFetchModule performs HTTP API / crawling requests using a shared connection pool.
type HTTPFetchModule struct {
	client *http.Client
	logger *slog.Logger
}

func NewHTTPFetchModule(timeout time.Duration, logger *slog.Logger) *HTTPFetchModule {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}

	transport := &http.Transport{
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 50,
		IdleConnTimeout:     90 * time.Second,
	}

	return &HTTPFetchModule{
		client: &http.Client{
			Timeout:   timeout,
			Transport: transport,
		},
		logger: logger,
	}
}

func (m *HTTPFetchModule) Name() string {
	return "http_fetch"
}

func (m *HTTPFetchModule) Execute(ctx context.Context, raw json.RawMessage) error {
	var p httpFetchPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("decode http_fetch payload: %w", err)
	}
	if strings.TrimSpace(p.URL) == "" {
		return fmt.Errorf("http_fetch payload missing url")
	}
	method := strings.ToUpper(strings.TrimSpace(p.Method))
	if method == "" {
		method = http.MethodGet
	}

	req, err := http.NewRequestWithContext(ctx, method, p.URL, nil)
	if err != nil {
		return fmt.Errorf("create http request: %w", err)
	}
	for k, v := range p.Headers {
		req.Header.Set(k, v)
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return fmt.Errorf("execute http request: %w", err)
	}
	defer resp.Body.Close()

	// Drain up to 64KB to allow keep-alive connection reuse without unbounded memory growth.
	n, _ := io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
	if resp.StatusCode >= 400 {
		return fmt.Errorf("http_fetch %s returned status %d", p.URL, resp.StatusCode)
	}

	m.logger.Info("http_fetch completed", "url", p.URL, "status", resp.StatusCode, "bytes_read", n)
	return nil
}
