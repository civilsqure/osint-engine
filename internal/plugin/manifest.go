package plugin

import (
	"fmt"
	"net/url"
	"strings"
	"time"
)

type Kind string

const (
	KindHTTP Kind = "http"
)

// Manifest describes a third-party plugin registered at runtime.
type Manifest struct {
	Name       string            `json:"name"`
	Kind       Kind              `json:"kind"`
	Version    string            `json:"version"`
	Endpoint   string            `json:"endpoint"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	CreatedAt  time.Time         `json:"created_at"`
}

// Validate checks that the manifest contains valid, safe registration fields.
func (m Manifest) Validate() error {
	if strings.TrimSpace(m.Name) == "" {
		return fmt.Errorf("plugin name must not be empty")
	}
	if m.Kind != KindHTTP {
		return fmt.Errorf("unsupported plugin kind %q (supported: %q)", m.Kind, KindHTTP)
	}
	u, err := url.Parse(strings.TrimSpace(m.Endpoint))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid plugin endpoint URL %q", m.Endpoint)
	}
	if m.TimeoutSec < 0 {
		return fmt.Errorf("timeout_sec must be >= 0")
	}
	return nil
}
