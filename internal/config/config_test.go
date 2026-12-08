package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadFromEnvFileAndOverride(t *testing.T) {
	tmpDir := t.TempDir()
	envPath := filepath.Join(tmpDir, ".env")
	content := `
# comment line
APP_ENV=production
REDIS_ADDR="10.0.0.5:6379"
REDIS_PASSWORD=
REDIS_DB=2
REDIS_TLS=true
PUBSUB_CHANNEL=osint:batch:wakeup
QUEUE_KEY=osint:batch:queue
PROCESSING_KEY=osint:batch:processing
DLQ_KEY=osint:batch:dlq
PLUGINS_KEY=osint:batch:plugins
CONTROL_ADDR=:8080
ADMIN_TOKEN=test-admin-token
WORKER_COUNT=120
JOB_TIMEOUT=45s
HTTP_TIMEOUT=15s
DRAIN_POLL_INTERVAL=0s
`
	if err := os.WriteFile(envPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp env: %v", err)
	}

	t.Setenv("ENV_FILE", envPath)
	t.Setenv("WORKER_COUNT", "80") // OS env must override .env file

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.AppEnv != "production" {
		t.Errorf("AppEnv = %q, want %q", cfg.AppEnv, "production")
	}
	if cfg.RedisAddr != "10.0.0.5:6379" {
		t.Errorf("RedisAddr = %q, want %q", cfg.RedisAddr, "10.0.0.5:6379")
	}
	if cfg.RedisDB != 2 {
		t.Errorf("RedisDB = %d, want 2", cfg.RedisDB)
	}
	if !cfg.RedisTLS {
		t.Errorf("RedisTLS = false, want true")
	}
	if cfg.WorkerCount != 80 {
		t.Errorf("WorkerCount = %d, want 80 (OS override)", cfg.WorkerCount)
	}
	if cfg.JobTimeout != 45*time.Second {
		t.Errorf("JobTimeout = %v, want 45s", cfg.JobTimeout)
	}
	if cfg.PluginsKey != "osint:batch:plugins" {
		t.Errorf("PluginsKey = %q, want osint:batch:plugins", cfg.PluginsKey)
	}
	if cfg.ControlAddr != ":8080" {
		t.Errorf("ControlAddr = %q, want :8080", cfg.ControlAddr)
	}
	if cfg.AdminToken != "test-admin-token" {
		t.Errorf("AdminToken = %q, want test-admin-token", cfg.AdminToken)
	}
}

func TestLoadFailsWhenRequiredConfigMissing(t *testing.T) {
	t.Setenv("ENV_FILE", filepath.Join(t.TempDir(), "nonexistent.env"))

	_, err := Load()
	if err == nil {
		t.Fatalf("expected error when required config keys are missing, got nil")
	}
	if !strings.Contains(err.Error(), "missing required configuration key") {
		t.Fatalf("unexpected error: %v", err)
	}
}
