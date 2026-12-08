package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
)

type executeRequest struct {
	Plugin  string          `json:"plugin"`
	Version string          `json:"version"`
	Payload json.RawMessage `json:"payload"`
}

// HTTPModule forwards jobs to an external third-party HTTP plugin endpoint.
type HTTPModule struct {
	manifest Manifest
	client   *http.Client
	logger   *slog.Logger
}

func NewHTTPModule(manifest Manifest, defaultTimeout time.Duration, logger *slog.Logger) *HTTPModule {
	timeout := defaultTimeout
	if manifest.TimeoutSec > 0 {
		timeout = time.Duration(manifest.TimeoutSec) * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}

	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 25,
		IdleConnTimeout:     90 * time.Second,
	}

	return &HTTPModule{
		manifest: manifest,
		client: &http.Client{
			Timeout:   timeout,
			Transport: transport,
		},
		logger: logger,
	}
}

func (m *HTTPModule) Name() string {
	return m.manifest.Name
}

func (m *HTTPModule) Execute(ctx context.Context, payload json.RawMessage) error {
	bodyBytes, err := json.Marshal(executeRequest{
		Plugin:  m.manifest.Name,
		Version: m.manifest.Version,
		Payload: payload,
	})
	if err != nil {
		return fmt.Errorf("marshal plugin request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.manifest.Endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return fmt.Errorf("create plugin request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range m.manifest.Headers {
		req.Header.Set(k, v)
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return fmt.Errorf("call plugin %q (%s): %w", m.manifest.Name, m.manifest.Endpoint, err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("plugin %q returned status %d: %s", m.manifest.Name, resp.StatusCode, string(respBody))
	}

	m.logger.Info("remote plugin executed",
		"plugin", m.manifest.Name,
		"version", m.manifest.Version,
		"status", resp.StatusCode,
	)
	return nil
}

// Close releases idle HTTP connections when the plugin is unregistered or replaced.
func (m *HTTPModule) Close() error {
	m.client.CloseIdleConnections()
	return nil
}
